package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"signalforge/domain"
)

// notifications.go implements the durable outbound notification queue.

// EnqueueNotification persists a notification with status "pending". It is the
// only writer; the dispatcher updates rows in place via MarkDelivered /
// MarkRetry.
func (s *Store) EnqueueNotification(ctx context.Context, n domain.Notification) error {
	if n.ID == "" {
		return errors.New("store: notification id required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO notifications (id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		n.ID, n.OrderID, string(n.Kind), n.Subject, n.Body, string(n.Status),
		n.Attempts, formatTime(n.NextRetryAt), formatTime(n.CreatedAt),
		nullableTime(n.DeliveredAt),
	)
	if err != nil {
		return fmt.Errorf("store: enqueue notification %s: %w", n.ID, err)
	}
	return nil
}

// MarkDelivered records that a notification was delivered and clears its retry
// schedule.
func (s *Store) MarkDelivered(ctx context.Context, id string, at domainTime) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The status predicate makes the transition idempotent: a second drain
	// cannot advance an already delivered or dead-lettered row again.
	res, err := s.db.ExecContext(ctx, `UPDATE notifications SET status = ?, delivered_at = ?, next_retry_at = ? WHERE id = ? AND status = ?`,
		string(domain.DeliveryDelivered), formatTime(at), formatTime(at), id, string(domain.DeliveryPending))
	if err != nil {
		return fmt.Errorf("store: mark delivered %s: %w", id, err)
	}
	return checkSingle(res, id)
}

// MarkRetry records a failed delivery attempt and schedules the next retry.
// attempts is the new attempt count (post-increment). next is the scheduled
// retry time. If attempts >= max, the notification is dead-lettered instead.
func (s *Store) MarkRetry(ctx context.Context, id string, attempts int, next domainTime, max int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := domain.DeliveryPending
	if attempts >= max {
		status = domain.DeliveryDead
		next = zeroTime
	}
	res, err := s.db.ExecContext(ctx, `UPDATE notifications SET status = ?, attempts = ?, next_retry_at = ? WHERE id = ?`,
		string(status), attempts, formatTime(next), id)
	if err != nil {
		return fmt.Errorf("store: mark retry %s: %w", id, err)
	}
	return checkSingle(res, id)
}

// PendingNotifications returns up to limit notifications whose status is
// pending and whose next_retry_at has arrived (<= now), ordered by next_retry_at
// ascending (oldest scheduled first). The dispatcher polls with this.
func (s *Store) PendingNotifications(ctx context.Context, now domainTime, limit int) ([]domain.Notification, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at
FROM notifications
WHERE status = ? AND next_retry_at <= ?
ORDER BY next_retry_at ASC
LIMIT ?`, string(domain.DeliveryPending), formatTime(now), limit)
	if err != nil {
		return nil, fmt.Errorf("store: pending notifications: %w", err)
	}
	defer rows.Close()
	return scanNotifications(rows)
}

// Notification returns a single notification by id.
func (s *Store) Notification(ctx context.Context, id string) (domain.Notification, error) {
	var n domain.Notification
	var kind, status, next, created string
	var delivered sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at
FROM notifications WHERE id = ?`, id).Scan(
		&n.ID, &n.OrderID, &kind, &n.Subject, &n.Body, &status, &n.Attempts, &next, &created, &delivered,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Notification{}, ErrNotFound
		}
		return domain.Notification{}, fmt.Errorf("store: get notification %s: %w", id, err)
	}
	n.Kind = domain.NotificationKind(kind)
	n.Status = domain.DeliveryStatus(status)
	n.NextRetryAt, err = parseTime(next)
	if err != nil {
		return domain.Notification{}, err
	}
	n.CreatedAt, err = parseTime(created)
	if err != nil {
		return domain.Notification{}, err
	}
	if delivered.Valid {
		n.DeliveredAt, err = parseTime(delivered.String)
		if err != nil {
			return domain.Notification{}, err
		}
	}
	return n, nil
}

// NotificationsByOrder returns the notifications derived from an order's events.
func (s *Store) NotificationsByOrder(ctx context.Context, orderID string) ([]domain.Notification, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at
FROM notifications WHERE order_id = ? ORDER BY created_at ASC`, orderID)
	if err != nil {
		return nil, fmt.Errorf("store: notifications for %s: %w", orderID, err)
	}
	defer rows.Close()
	return scanNotifications(rows)
}

// PendingCount returns the count of notifications not yet delivered or
// dead-lettered. Used by recovery as a reconciliation metric.
func (s *Store) PendingCount(ctx context.Context) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM notifications WHERE status = ?`, string(domain.DeliveryPending)).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("store: pending count: %w", err)
	}
	return count, nil
}

func scanNotifications(rows *sql.Rows) ([]domain.Notification, error) {
	var out []domain.Notification
	for rows.Next() {
		var n domain.Notification
		var kind, status, next, created string
		var delivered sql.NullString
		if err := rows.Scan(&n.ID, &n.OrderID, &kind, &n.Subject, &n.Body, &status, &n.Attempts, &next, &created, &delivered); err != nil {
			return nil, fmt.Errorf("store: scan notification: %w", err)
		}
		n.Kind = domain.NotificationKind(kind)
		n.Status = domain.DeliveryStatus(status)
		t, err := parseTime(next)
		if err != nil {
			return nil, err
		}
		n.NextRetryAt = t
		t, err = parseTime(created)
		if err != nil {
			return nil, err
		}
		n.CreatedAt = t
		if delivered.Valid {
			t, err = parseTime(delivered.String)
			if err != nil {
				return nil, err
			}
			n.DeliveredAt = t
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func checkSingle(res sql.Result, id string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: rows affected: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("store: notification %s: %w", id, ErrNotFound)
	}
	return nil
}

// nullableTime returns NULL for the zero time, else the formatted string.
func nullableTime(t domainTime) any {
	if t.IsZero() {
		return nil
	}
	return formatTime(t)
}

// domainTime is an alias to time.Time kept here so the notification methods
// share a single import point; it makes the signatures read clearly.
type domainTime = stdTime
