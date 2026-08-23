package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"signalforge/domain"
)

// events.go implements the event journal repository.

// AppendEvents appends one or more events to the journal within a single
// transaction. It assigns each event a monotonically increasing Sequence and
// returns the events with their sequences filled in. The caller is responsible
// for having set OrderID, Type, OccurredAt and Payload on each event.
//
// AppendEvents does NOT update the order projection or enqueue notifications;
// the workflow layer composes those steps into one transaction via the
// Store.InTransaction helper so that the journal, projection, and queue stay
// consistent. AppendEvents is the low-level journal writer used by that
// composition.
func (s *Store) AppendEvents(ctx context.Context, events []domain.Event) ([]domain.Event, error) {
	if len(events) == 0 {
		return events, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin append tx: %w", err)
	}
	out := make([]domain.Event, 0, len(events))
	const q = `INSERT INTO events (order_id, type, occurred_at, payload) VALUES (?, ?, ?, ?)`
	for i := range events {
		e := events[i]
		res, err := tx.ExecContext(ctx, q, e.OrderID, string(e.Type), formatTime(e.OccurredAt), e.Payload)
		if err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("store: append event %s: %w", e.Type, err)
		}
		seq, err := res.LastInsertId()
		if err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("store: last insert id: %w", err)
		}
		e.Sequence = seq
		out = append(out, e)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit append: %w", err)
	}
	return out, nil
}

// ReadEvents returns all journal events in sequence order. It is the source
// used by the recovery projector to rebuild the in-memory projection.
func (s *Store) ReadEvents(ctx context.Context) ([]domain.Event, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT sequence, order_id, type, occurred_at, payload FROM events ORDER BY sequence`)
	if err != nil {
		return nil, fmt.Errorf("store: read events: %w", err)
	}
	defer rows.Close()
	var events []domain.Event
	for rows.Next() {
		var e domain.Event
		var ts, typ string
		var payload []byte
		if err := rows.Scan(&e.Sequence, &e.OrderID, &typ, &ts, &payload); err != nil {
			return nil, fmt.Errorf("store: scan event: %w", err)
		}
		e.Type = domain.EventType(typ)
		e.Payload = payload
		t, err := parseTime(ts)
		if err != nil {
			return nil, fmt.Errorf("store: parse event time %q: %w", ts, err)
		}
		e.OccurredAt = t
		events = append(events, e)
	}
	return events, rows.Err()
}

// ReadEventsByOrder returns the journal for a single order.
func (s *Store) ReadEventsByOrder(ctx context.Context, orderID string) ([]domain.Event, error) {
	if orderID == "" {
		return nil, errors.New("store: empty order id")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence, order_id, type, occurred_at, payload FROM events WHERE order_id = ? ORDER BY sequence`, orderID)
	if err != nil {
		return nil, fmt.Errorf("store: read events for %s: %w", orderID, err)
	}
	defer rows.Close()
	var events []domain.Event
	for rows.Next() {
		var e domain.Event
		var ts, typ string
		var payload []byte
		if err := rows.Scan(&e.Sequence, &e.OrderID, &typ, &ts, &payload); err != nil {
			return nil, fmt.Errorf("store: scan event: %w", err)
		}
		e.Type = domain.EventType(typ)
		e.Payload = payload
		t, err := parseTime(ts)
		if err != nil {
			return nil, err
		}
		e.OccurredAt = t
		events = append(events, e)
	}
	return events, rows.Err()
}

// LatestSequence returns the highest journal sequence number, or 0 if the
// journal is empty. Used by recovery to log the replayed event count.
func (s *Store) LatestSequence(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT MAX(sequence) FROM events`).Scan(&seq)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("store: latest sequence: %w", err)
	}
	if !seq.Valid {
		return 0, nil
	}
	return seq.Int64, nil
}

// formatTime serializes a time as RFC3339 UTC, the canonical storage form.
func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// parseTime is the inverse of formatTime.
func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		// Tolerate plain RFC3339 (no sub-second) for forward compat.
		t, err = time.Parse(time.RFC3339, s)
		if err != nil {
			return time.Time{}, err
		}
	}
	return t.UTC(), nil
}

// mustJSON is a small helper used when encoding payload bytes that should never
// fail (built from already-valid domain structs).
func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		// Programming error; panicking here surfaces it immediately rather
		// than silently dropping payload.
		panic(fmt.Sprintf("store: marshal %T: %v", v, err))
	}
	return b
}
