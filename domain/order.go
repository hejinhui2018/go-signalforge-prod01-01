package domain

import (
	"fmt"
	"time"
)

// This file holds query helpers over the in-memory order projection. The
// workflow service builds an index of orders; these helpers compute the
// derived read-models served by the HTTP API (e.g. open orders by priority,
// audit-ready history).

// OrderQuery filters a set of orders. Zero fields mean "no filter".
type OrderQuery struct {
	Status     Status
	Priority   Priority
	DeviceID   string
	AssignedTo string
	// Limit caps the number of returned orders; <=0 means no cap.
	Limit int
}

// Matches reports whether an order satisfies the query.
func (q OrderQuery) Matches(o Order) bool {
	if q.Status != "" && o.Status != q.Status {
		return false
	}
	if q.Priority != "" && o.Priority != q.Priority {
		return false
	}
	if q.DeviceID != "" && o.DeviceID != q.DeviceID {
		return false
	}
	if q.AssignedTo != "" && o.AssignedCrew != q.AssignedTo {
		return false
	}
	return true
}

// Filter returns the subset of orders matching the query, preserving input
// order. If Limit > 0, at most Limit orders are returned.
func (q OrderQuery) Filter(orders []Order) []Order {
	out := make([]Order, 0, len(orders))
	for _, o := range orders {
		if q.Matches(o) {
			out = append(out, o)
			if q.Limit > 0 && len(out) >= q.Limit {
				break
			}
		}
	}
	return out
}

// PriorityRank orders priorities for sorting / queue selection. Higher rank
// means more urgent.
func PriorityRank(p Priority) int {
	switch p {
	case PriorityUrgent:
		return 4
	case PriorityHigh:
		return 3
	case PriorityNormal:
		return 2
	case PriorityLow:
		return 1
	default:
		return 0
	}
}

// LessByPriority is a sort predicate: urgent before low, breaking ties by
// creation time (older first).
func LessByPriority(a, b Order) bool {
	if ra, rb := PriorityRank(a.Priority), PriorityRank(b.Priority); ra != rb {
		return ra > rb
	}
	return a.CreatedAt.Before(b.CreatedAt)
}

// ValidateNewOrder checks the inputs to an open-order command before any event
// is written. Centralizing this here keeps the workflow layer thin.
func ValidateNewOrder(title, deviceID, alert string, priority Priority) error {
	if title == "" {
		return fmt.Errorf("domain: title is required")
	}
	if deviceID == "" {
		return fmt.Errorf("domain: device_id is required")
	}
	if alert == "" {
		return fmt.Errorf("domain: alert is required")
	}
	if !ValidPriority(priority) {
		return fmt.Errorf("domain: unknown priority %q", priority)
	}
	return nil
}

// ValidateEvidence checks evidence input.
func ValidateEvidence(crew, kind, summary string) error {
	if crew == "" {
		return fmt.Errorf("domain: evidence crew is required")
	}
	if kind == "" {
		return fmt.Errorf("domain: evidence kind is required")
	}
	if summary == "" {
		return fmt.Errorf("domain: evidence summary is required")
	}
	return nil
}

// NextRetryTime computes the backoff schedule for a notification's next attempt.
// It uses exponential backoff with a cap so a flaky consumer does not hammer
// the sink indefinitely. attempt is 1-based (the attempt that just failed).
func NextRetryTime(now time.Time, attempt int, base, max time.Duration) time.Time {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	if max <= 0 {
		max = 5 * time.Minute
	}
	d := base
	for i := 1; i < attempt; i++ {
		d *= 2
		if d > max {
			d = max
			break
		}
	}
	return now.Add(d)
}

// MaxNotificationAttempts is the default ceiling before a notification is
// dead-lettered. The notification package may override via config.
const MaxNotificationAttempts = 5
