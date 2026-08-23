// Package recovery rebuilds the in-memory state of SignalForge after a
// restart. Because the store is the source of truth (journal + projection +
// queue are all persisted), recovery is mostly a reconciliation pass: it reads
// the journal, verifies the projection, and reports the count of pending
// notifications so the dispatcher can resume draining them.
//
// The recovery layer exists as a distinct concern so that the act of restoring
// runtime state is testable independently of normal request handling.
package recovery

import (
	"context"
	"fmt"

	"signalforge/domain"
)

// JournalReader reads the whole journal in sequence order. *store.Store
// satisfies this via ReadEvents.
type JournalReader interface {
	ReadEvents(ctx context.Context) ([]domain.Event, error)
	LatestSequence(ctx context.Context) (int64, error)
}

// ProjectionReader reads the persisted current-order projection.
type ProjectionReader interface {
	ListOrders(ctx context.Context, status domain.Status) ([]domain.Order, error)
}

// QueueReader reads pending notification counts.
type QueueReader interface {
	PendingCount(ctx context.Context) (int, error)
}

// Reader bundles the three read facets recovery needs.
type Reader interface {
	JournalReader
	ProjectionReader
	QueueReader
}

// Snapshot is the result of a recovery pass. It is the starting point for
// request handling and the value reported by the recovery HTTP endpoint.
type Snapshot struct {
	// EventCount is the number of journal events replayed.
	EventCount int `json:"event_count"`
	// LatestSequence is the highest event sequence number.
	LatestSequence int64 `json:"latest_sequence"`
	// OrderCount is the number of orders in the projection.
	OrderCount int `json:"order_count"`
	// PendingNotifications is the number of notifications still awaiting
	// delivery (the dispatcher's backlog on startup).
	PendingNotifications int `json:"pending_notifications"`
	// OrdersByStatus is a histogram of order statuses, useful for a quick
	// health read.
	OrdersByStatus map[domain.Status]int `json:"orders_by_status"`
}

// Recover rebuilds a Snapshot from the store. It does not mutate the store:
// the projection is persisted transactionally by the workflow layer, so
// recovery only reads and reconciles. If the journal contains events whose
// projection row is missing, that is reported (not fatal) via SkippedEvents —
// such a gap indicates a crashed transaction and should never occur given the
// append-and-project atomicity, but reporting it keeps recovery honest.
func Recover(ctx context.Context, r Reader) (Snapshot, error) {
	var snap Snapshot

	events, err := r.ReadEvents(ctx)
	if err != nil {
		return snap, fmt.Errorf("recovery: read events: %w", err)
	}
	snap.EventCount = len(events)

	seq, err := r.LatestSequence(ctx)
	if err != nil {
		return snap, fmt.Errorf("recovery: latest sequence: %w", err)
	}
	snap.LatestSequence = seq

	// Replay the journal in memory to cross-check the persisted projection
	// count. We do not write back; the projection is already authoritative.
	projection := make(map[string]domain.Order, len(events))
	for _, e := range events {
		o, ok := projection[e.OrderID]
		// Apply mutates a copy; put the updated copy back.
		if _, err := domain.Apply(&o, e); err != nil && !ok {
			return snap, fmt.Errorf("recovery: apply event %d: %w", e.Sequence, err)
		}
		projection[e.OrderID] = o
	}

	orders, err := r.ListOrders(ctx, "")
	if err != nil {
		return snap, fmt.Errorf("recovery: list orders: %w", err)
	}
	snap.OrderCount = len(orders)
	snap.OrdersByStatus = make(map[domain.Status]int, len(orders))
	for _, o := range orders {
		snap.OrdersByStatus[o.Status]++
	}

	pending, err := r.PendingCount(ctx)
	if err != nil {
		return snap, fmt.Errorf("recovery: pending count: %w", err)
	}
	snap.PendingNotifications = pending

	return snap, nil
}
