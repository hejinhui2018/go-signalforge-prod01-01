package store

import (
	"context"
	"fmt"

	"signalforge/domain"
)

// tx.go implements AppendAndProject, the single transaction that keeps the
// journal, the order projection, and the notification queue consistent. The
// workflow layer is the only caller; it has already validated the transition
// and prepared the post-event order projection.

// AppendAndProject appends one event, upserts the current-order projection,
// and—when the event implies a notification—enqueues that notification, all
// within a single transaction. If the event carries no notification (kind is
// empty), no notification is enqueued and the returned notification is the
// zero value with hasN=false.
//
// The returned order is the caller's projection (unchanged by the store) and
// is returned for ergonomic chaining. The event is assigned its Sequence
// during append; callers that need it should read the event via AuditTrail.
func (s *Store) AppendAndProject(ctx context.Context, o domain.Order, e domain.Event) (domain.Order, domain.Notification, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: begin tx: %w", err)
	}
	// Rollback is a no-op once committed; deferring it is safe.
	defer tx.Rollback()

	// 1. Upsert the order projection FIRST. The events and notifications
	// tables both carry a FOREIGN KEY to orders(id); appending an event
	// before the order row exists (notably for the order.opened event)
	// would violate that constraint. The caller has already prepared the
	// post-event projection, so writing it now is correct.
	if _, err := tx.ExecContext(ctx, `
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
	); err != nil {
		return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: upsert order %s: %w", o.ID, err)
	}

	// 2. Append the event and capture its sequence.
	res, err := tx.ExecContext(ctx,
		`INSERT INTO events (order_id, type, occurred_at, payload) VALUES (?, ?, ?, ?)`,
		e.OrderID, string(e.Type), formatTime(e.OccurredAt), e.Payload,
	)
	if err != nil {
		return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: append event %s: %w", e.Type, err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: last insert id: %w", err)
	}
	e.Sequence = seq

	// 3. Derive the notification, if any. The order projection `o` is already
	// the post-event state (the caller prepared it), so we must NOT call
	// domain.Apply here (that would re-apply the event to an already-advanced
	// projection and fail). Instead map event type -> notification kind
	// directly; NotificationSubject/Body read the ready projection.
	kind := NotificationKindFor(e.Type)
	var notif domain.Notification
	hasN := false
	if kind != "" {
		notif = buildNotification(o, e, kind)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO notifications (id, order_id, kind, subject, body, status, attempts, next_retry_at, created_at, delivered_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			notif.ID, notif.OrderID, string(notif.Kind), notif.Subject, notif.Body,
			string(notif.Status), notif.Attempts, formatTime(notif.NextRetryAt),
			formatTime(notif.CreatedAt), nullableTime(notif.DeliveredAt),
		); err != nil {
			return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: enqueue notification: %w", err)
		}
		hasN = true
	}

	if err := tx.Commit(); err != nil {
		return domain.Order{}, domain.Notification{}, false, fmt.Errorf("store: commit append+project: %w", err)
	}
	return o, notif, hasN, nil
}

// buildNotification constructs a pending notification from an event + the
// (post-event) order projection. The notification id is derived from the
// event sequence to be deterministic and unique.
func buildNotification(o domain.Order, e domain.Event, kind domain.NotificationKind) domain.Notification {
	id := fmt.Sprintf("n-%d", e.Sequence)
	return domain.Notification{
		ID:          id,
		OrderID:     o.ID,
		Kind:        kind,
		Subject:     domain.NotificationSubject(o, kind),
		Body:        domain.NotificationBody(o, e, kind),
		Status:      domain.DeliveryPending,
		Attempts:    0,
		NextRetryAt: e.OccurredAt, // eligible for dispatch immediately
		CreatedAt:   e.OccurredAt,
	}
}

// NotificationKindFor maps an event type to the notification it produces, or
// "" when the event produces no notification. This direct map replaces calling
// domain.Apply during AppendAndProject (where the order projection is already
// post-event) and keeps notification derivation decoupled from projection.
func NotificationKindFor(t domain.EventType) domain.NotificationKind {
	switch t {
	case domain.EventOrderAssigned:
		return domain.NotifyAssigned
	case domain.EventOrderPaused:
		return domain.NotifyPaused
	case domain.EventOrderResumed:
		return domain.NotifyResumed
	case domain.EventEvidenceRecorded:
		return domain.NotifyEvidence
	case domain.EventOrderCompleted:
		return domain.NotifyCompleted
	case domain.EventOrderCancelled:
		return domain.NotifyCancelled
	default:
		return ""
	}
}
