package store

import (
	"context"

	"signalforge/domain"
)

// adapter.go exposes the methods the workflow.Repos and notification.Queue
// interfaces need that are not already defined elsewhere in the package.
// Keeping them in one place makes the adaptation boundary explicit.

// EventsByOrder returns the journal for an order (Repos method). It delegates
// to ReadEventsByOrder.
func (s *Store) EventsByOrder(ctx context.Context, orderID string) ([]domain.Event, error) {
	return s.ReadEventsByOrder(ctx, orderID)
}

// AllNotifications returns every notification, ordered by creation time. Used
// by the HTTP admin endpoint for a full queue dump.
func (s *Store) AllNotifications(ctx context.Context) ([]domain.Notification, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at
FROM notifications ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanNotifications(rows)
}

// NotificationStats returns the count of notifications in each delivery state
// for the health/admin endpoint.
func (s *Store) NotificationStats(ctx context.Context) (pending, delivered, dead int, err error) {
	row := s.db.QueryRowContext(ctx, `
SELECT
  COALESCE(SUM(CASE WHEN status=? THEN 1 ELSE 0 END),0),
  COALESCE(SUM(CASE WHEN status=? THEN 1 ELSE 0 END),0),
  COALESCE(SUM(CASE WHEN status=? THEN 1 ELSE 0 END),0)
FROM notifications`,
		string(domain.DeliveryPending), string(domain.DeliveryDelivered), string(domain.DeliveryDead))
	err = row.Scan(&pending, &delivered, &dead)
	return
}
