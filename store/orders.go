package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"signalforge/domain"
)

// orders.go implements the current-order projection repository. The orders
// table is the read model served by the HTTP API; it is updated in the same
// transaction that appends the originating event so the projection is always
// consistent with the journal.

// UpsertOrder writes or replaces the current-order projection row.
func (s *Store) UpsertOrder(ctx context.Context, o domain.Order) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO orders (id, title, device_id, alert, priority, status, assigned_crew, updated_at, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	title=excluded.title,
	device_id=excluded.device_id,
	alert=excluded.alert,
	priority=excluded.priority,
	status=excluded.status,
	assigned_crew=excluded.assigned_crew,
	updated_at=excluded.updated_at`,
		o.ID, o.Title, o.DeviceID, o.Alert, string(o.Priority), string(o.Status),
		o.AssignedCrew, formatTime(o.UpdatedAt), formatTime(o.CreatedAt),
	)
	if err != nil {
		return fmt.Errorf("store: upsert order %s: %w", o.ID, err)
	}
	return nil
}

// GetOrder returns the current projection of a single order.
func (s *Store) GetOrder(ctx context.Context, id string) (domain.Order, error) {
	var o domain.Order
	var priority, status, updated, created string
	err := s.db.QueryRowContext(ctx, `
SELECT id, title, device_id, alert, priority, status, assigned_crew, updated_at, created_at
FROM orders WHERE id = ?`, id).Scan(
		&o.ID, &o.Title, &o.DeviceID, &o.Alert, &priority, &status, &o.AssignedCrew, &updated, &created,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Order{}, ErrNotFound
		}
		return domain.Order{}, fmt.Errorf("store: get order %s: %w", id, err)
	}
	o.Priority = domain.Priority(priority)
	o.Status = domain.Status(status)
	o.UpdatedAt, err = parseTime(updated)
	if err != nil {
		return domain.Order{}, err
	}
	o.CreatedAt, err = parseTime(created)
	if err != nil {
		return domain.Order{}, err
	}
	return o, nil
}

// ListOrders returns the current projection of all orders, optionally filtered
// by status. Orders are returned ordered by created_at ascending (oldest first)
// which matches the audit narrative.
func (s *Store) ListOrders(ctx context.Context, status domain.Status) ([]domain.Order, error) {
	q := `SELECT id, title, device_id, alert, priority, status, assigned_crew, updated_at, created_at FROM orders`
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" {
		q += ` WHERE status = ? ORDER BY created_at ASC`
		rows, err = s.db.QueryContext(ctx, q, string(status))
	} else {
		q += ` ORDER BY created_at ASC`
		rows, err = s.db.QueryContext(ctx, q)
	}
	if err != nil {
		return nil, fmt.Errorf("store: list orders: %w", err)
	}
	defer rows.Close()

	var orders []domain.Order
	for rows.Next() {
		var o domain.Order
		var priority, statusVal, updated, created string
		if err := rows.Scan(&o.ID, &o.Title, &o.DeviceID, &o.Alert, &priority, &statusVal, &o.AssignedCrew, &updated, &created); err != nil {
			return nil, fmt.Errorf("store: scan order: %w", err)
		}
		o.Priority = domain.Priority(priority)
		o.Status = domain.Status(statusVal)
		o.UpdatedAt, err = parseTime(updated)
		if err != nil {
			return nil, err
		}
		o.CreatedAt, err = parseTime(created)
		if err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

// DeleteOrder removes an order row. It is exposed for completeness and tests
// but is not called by the production workflow (orders are never hard-deleted;
// cancellation is the lifecycle-correct way to retire one).
func (s *Store) DeleteOrder(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM orders WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("store: delete order %s: %w", id, err)
	}
	return nil
}

// OrderExists is a cheap existence check used by command handlers to fail fast
// on unknown order ids.
func (s *Store) OrderExists(ctx context.Context, id string) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM orders WHERE id = ?`, id).Scan(&exists)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("store: exists order %s: %w", id, err)
	}
	return true, nil
}
