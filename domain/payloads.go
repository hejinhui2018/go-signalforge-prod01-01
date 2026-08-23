package domain

import (
	"encoding/json"
	"fmt"
	"time"
)

// This file holds the typed payloads carried by journal events and the pure
// projection logic that applies an event to an Order. Keeping payload (de)serial-
// ization and projection in the domain package means the store stays a dumb
// byte-bucket and the recovery package can rebuild state without duplicating
// business rules.

// Payload types. Each corresponds to an EventType. They are deliberately
// separate structs (rather than one bag) so that field names are explicit and
// the projector cannot accidentally read the wrong shape.

// OpenedPayload is carried by EventOrderOpened. It captures the immutable
// identity of the order at creation.
type OpenedPayload struct {
	Title    string   `json:"title"`
	DeviceID string   `json:"device_id"`
	Alert    string   `json:"alert"`
	Priority Priority `json:"priority"`
}

// AssignedPayload records the crew that took the order.
type AssignedPayload struct {
	Crew string `json:"crew"`
}

// EvidencePayload records field evidence attached to an in-progress order.
type EvidencePayload struct {
	Crew    string `json:"crew"`
	Kind    string `json:"kind"` // e.g. "photo", "reading", "note"
	Summary string `json:"summary"`
	Detail  string `json:"detail,omitempty"`
}

// CompletedPayload records who closed the order out.
type CompletedPayload struct {
	Crew string `json:"crew"`
}

// CancelledPayload records who cancelled the order and why.
type CancelledPayload struct {
	Reason string `json:"reason"`
}

// EncodePayload marshals a typed payload to the opaque bytes stored on an Event.
func EncodePayload(v any) ([]byte, error) {
	return json.Marshal(v)
}

// DecodePayload unmarshals event Payload bytes into a typed struct. A nil/empty
// payload decodes into the zero value of v without error so that events with no
// payload (start, pause, resume) project cleanly.
func DecodePayload(p []byte, v any) error {
	if len(p) == 0 {
		return nil
	}
	return json.Unmarshal(p, v)
}

// Apply applies a single event to an order projection. The order must already
// exist (have been created by an EventOrderOpened); applying an opened event to
// a non-zero order is an error, as is applying any other event to a zero order.
// Apply is pure: it does not perform validation of the *transition* (the
// workflow layer does that); it assumes the event is already legal and updates
// the projection to reflect it.
//
// Applying events out of order produces a corrupt projection, so callers must
// feed events in Sequence order. Apply returns the (possibly new) notification
// kind that the event implies, or NotifyNone when the event does not produce a
// notification.
func Apply(o *Order, e Event) (NotificationKind, error) {
	switch e.Type {
	case EventOrderOpened:
		if o.ID != "" {
			return "", fmt.Errorf("domain: order %s already exists", o.ID)
		}
		var p OpenedPayload
		if err := DecodePayload(e.Payload, &p); err != nil {
			return "", fmt.Errorf("domain: decode opened payload: %w", err)
		}
		o.ID = e.OrderID
		o.Title = p.Title
		o.DeviceID = p.DeviceID
		o.Alert = p.Alert
		o.Priority = p.Priority
		o.Status = StatusQueued
		o.CreatedAt = e.OccurredAt
		o.UpdatedAt = e.OccurredAt
		return "", nil

	case EventOrderAssigned:
		if o.ID == "" {
			return "", fmt.Errorf("domain: assign to unknown order %s", e.OrderID)
		}
		var p AssignedPayload
		if err := DecodePayload(e.Payload, &p); err != nil {
			return "", fmt.Errorf("domain: decode assigned payload: %w", err)
		}
		o.AssignedCrew = p.Crew
		o.Status = StatusAssigned
		o.UpdatedAt = e.OccurredAt
		return NotifyAssigned, nil

	case EventOrderStarted:
		if o.ID == "" {
			return "", fmt.Errorf("domain: start unknown order %s", e.OrderID)
		}
		o.Status = StatusInProgress
		o.UpdatedAt = e.OccurredAt
		return "", nil

	case EventOrderPaused:
		if o.ID == "" {
			return "", fmt.Errorf("domain: pause unknown order %s", e.OrderID)
		}
		o.Status = StatusPaused
		o.UpdatedAt = e.OccurredAt
		return NotifyPaused, nil

	case EventOrderResumed:
		if o.ID == "" {
			return "", fmt.Errorf("domain: resume unknown order %s", e.OrderID)
		}
		o.Status = StatusInProgress
		o.UpdatedAt = e.OccurredAt
		return NotifyResumed, nil

	case EventOrderCompleted:
		if o.ID == "" {
			return "", fmt.Errorf("domain: complete unknown order %s", e.OrderID)
		}
		o.Status = StatusCompleted
		o.UpdatedAt = e.OccurredAt
		return NotifyCompleted, nil

	case EventOrderCancelled:
		if o.ID == "" {
			return "", fmt.Errorf("domain: cancel unknown order %s", e.OrderID)
		}
		var p CancelledPayload
		if err := DecodePayload(e.Payload, &p); err != nil {
			return "", fmt.Errorf("domain: decode cancelled payload: %w", err)
		}
		o.Status = StatusCancelled
		o.UpdatedAt = e.OccurredAt
		// CancelledPayload.Reason is informational; it is not carried on the
		// projection but is available via the event journal for audit.
		_ = p
		return NotifyCancelled, nil

	case EventEvidenceRecorded:
		if o.ID == "" {
			return "", fmt.Errorf("domain: evidence for unknown order %s", e.OrderID)
		}
		// Evidence does not change order status; it is recorded only in the
		// event journal. It does produce an evidence notification.
		o.UpdatedAt = e.OccurredAt
		return NotifyEvidence, nil

	default:
		return "", fmt.Errorf("domain: unknown event type %s", e.Type)
	}
}

// NotificationSubject renders a human-readable subject line for a notification
// derived from the given order + kind. Centralizing this keeps the notification
// bodies consistent between the enqueue path and tests.
func NotificationSubject(o Order, kind NotificationKind) string {
	switch kind {
	case NotifyAssigned:
		return fmt.Sprintf("Work order %s assigned to %s", o.ID, o.AssignedCrew)
	case NotifyPaused:
		return fmt.Sprintf("Work order %s paused", o.ID)
	case NotifyResumed:
		return fmt.Sprintf("Work order %s resumed", o.ID)
	case NotifyEvidence:
		return fmt.Sprintf("Evidence recorded for work order %s", o.ID)
	case NotifyCompleted:
		return fmt.Sprintf("Work order %s completed", o.ID)
	case NotifyCancelled:
		return fmt.Sprintf("Work order %s cancelled", o.ID)
	default:
		return fmt.Sprintf("Work order %s update", o.ID)
	}
}

// NotificationBody renders the notification body from the originating event's
// payload. It tolerates unknown payloads by falling back to the order summary.
func NotificationBody(o Order, e Event, kind NotificationKind) string {
	ts := e.OccurredAt.UTC().Format(time.RFC3339)
	base := fmt.Sprintf("order=%s device=%s status=%s at=%s", o.ID, o.DeviceID, o.Status, ts)
	switch kind {
	case NotifyAssigned:
		var p AssignedPayload
		if err := DecodePayload(e.Payload, &p); err == nil {
			return fmt.Sprintf("%s crew=%s", base, p.Crew)
		}
	case NotifyEvidence:
		var p EvidencePayload
		if err := DecodePayload(e.Payload, &p); err == nil {
			return fmt.Sprintf("%s crew=%s kind=%s summary=%s", base, p.Crew, p.Kind, p.Summary)
		}
	case NotifyCompleted:
		var p CompletedPayload
		if err := DecodePayload(e.Payload, &p); err == nil {
			return fmt.Sprintf("%s crew=%s", base, p.Crew)
		}
	case NotifyCancelled:
		var p CancelledPayload
		if err := DecodePayload(e.Payload, &p); err == nil && p.Reason != "" {
			return fmt.Sprintf("%s reason=%s", base, p.Reason)
		}
	}
	return base
}

// EventSummary is a read-friendly view of a journal entry used by the audit
// HTTP endpoint. It mirrors Event but with the payload rendered as a string
// for human consumption.
type EventSummary struct {
	Sequence   int64     `json:"sequence"`
	OrderID    string    `json:"order_id"`
	Type       EventType `json:"type"`
	OccurredAt time.Time `json:"occurred_at"`
	Payload    string    `json:"payload,omitempty"`
}

// Summarize renders an Event as an EventSummary, decoding its payload to a
// compact string. Decode failures are non-fatal: the raw payload is shown.
func Summarize(e Event) EventSummary {
	s := EventSummary{
		Sequence:   e.Sequence,
		OrderID:    e.OrderID,
		Type:       e.Type,
		OccurredAt: e.OccurredAt,
		Payload:    string(e.Payload),
	}
	return s
}

// IsTerminal reports whether a status is a terminal lifecycle state.
func IsTerminal(s Status) bool {
	return s == StatusCompleted || s == StatusCancelled
}
