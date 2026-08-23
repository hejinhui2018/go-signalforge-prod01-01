// Package domain contains the core business primitives of the SignalForge
// Maintenance Dispatch service. It models the work-order lifecycle, the
// append-only domain event journal, and the deterministic primitives (IDs and
// time) on which the rest of the system depends. Domain types are pure: they
// avoid any I/O so they can be exercised by unit tests without a database.
package domain

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

// Status is the lifecycle stage of a work order.
//
// The legal progression is:
//
//	queued -> assigned -> in_progress <-> paused -> completed
//	                          |   ^      |
//	                          v   |      +--> cancelled
//	                       (cancel)        (from queued/assigned/in_progress/paused)
//
// The canonical happy path is queued -> assigned -> in_progress -> completed.
// in_progress and paused may alternate any number of times (pause/resume
// cycles) before the order is completed or cancelled.
type Status string

// Order statuses. The ordering of the constants mirrors the canonical
// progression but is not exhaustive: see ValidateTransition for the full
// rule set.
const (
	StatusQueued     Status = "queued"
	StatusAssigned   Status = "assigned"
	StatusInProgress Status = "in_progress"
	StatusPaused     Status = "paused"
	StatusCompleted  Status = "completed"
	StatusCancelled  Status = "cancelled"
)

// Priority ranks how urgently a work order must be dispatched.
type Priority string

const (
	PriorityLow    Priority = "low"
	PriorityNormal Priority = "normal"
	PriorityHigh   Priority = "high"
	PriorityUrgent Priority = "urgent"
)

// ValidPriority reports whether p is a recognized priority value.
func ValidPriority(p Priority) bool {
	switch p {
	case PriorityLow, PriorityNormal, PriorityHigh, PriorityUrgent:
		return true
	}
	return false
}

// ValidateTransition reports whether moving from -> to is a legal lifecycle
// step. The rules encode the diagram in the Status doc comment:
//
//   - queued  -> assigned
//   - queued  -> cancelled
//   - assigned -> in_progress | cancelled
//   - in_progress -> paused | completed | cancelled
//   - paused  -> in_progress | cancelled
//   - completed and cancelled are terminal: no outgoing transitions.
//
// The identity transition (from == to) is rejected because a transition
// that changes nothing is never the result of a real command.
func ValidateTransition(from, to Status) error {
	if from == to {
		return fmt.Errorf("domain: no-op transition %s -> %s", from, to)
	}
	allowed := map[Status]map[Status]bool{
		StatusQueued: {
			StatusAssigned:  true,
			StatusCancelled: true,
		},
		StatusAssigned: {
			StatusInProgress: true,
			StatusCancelled:  true,
		},
		StatusInProgress: {
			StatusPaused:    true,
			StatusCompleted: true,
			StatusCancelled: true,
		},
		StatusPaused: {
			StatusInProgress: true,
			StatusCancelled:  true,
		},
		StatusCompleted: {},
		StatusCancelled: {},
	}
	if !allowed[from][to] {
		return fmt.Errorf("domain: illegal transition %s -> %s", from, to)
	}
	return nil
}

// Order is the current (mutable) projection of a work order, reconstructed by
// replaying the event journal. It is the read model served by the HTTP API.
type Order struct {
	ID           string
	Title        string
	DeviceID     string
	Alert        string
	Priority     Priority
	Status       Status
	AssignedCrew string
	UpdatedAt    time.Time
	CreatedAt    time.Time
}

// EventType enumerates the kinds of events that may be appended to the journal.
// Every lifecycle command produces exactly one event; the event is the unit
// of persistence and the unit of recovery.
type EventType string

const (
	EventOrderOpened      EventType = "order.opened"
	EventOrderAssigned    EventType = "order.assigned"
	EventOrderStarted     EventType = "order.started"
	EventOrderPaused      EventType = "order.paused"
	EventOrderResumed     EventType = "order.resumed"
	EventOrderCompleted   EventType = "order.completed"
	EventOrderCancelled   EventType = "order.cancelled"
	EventEvidenceRecorded EventType = "evidence.recorded"
)

// Event is an immutable, append-only journal entry. Once written, an event is
// never modified; the store assigns a monotonically increasing Sequence that
// gives the journal a total order used by the recovery projector.
type Event struct {
	Sequence   int64
	OrderID    string
	Type       EventType
	OccurredAt time.Time
	// Payload carries typed event details. Stored as opaque JSON by the
	// store; the projector decodes it by Type.
	Payload []byte
}

// NotificationKind categorizes an outbound notification by the event that
// produced it. Consumers route on this value.
type NotificationKind string

const (
	NotifyAssigned  NotificationKind = "assigned"
	NotifyPaused    NotificationKind = "paused"
	NotifyResumed   NotificationKind = "resumed"
	NotifyEvidence  NotificationKind = "evidence"
	NotifyCompleted NotificationKind = "completed"
	NotifyCancelled NotificationKind = "cancelled"
)

// DeliveryStatus tracks a notification through the dispatch pipeline.
type DeliveryStatus string

const (
	DeliveryPending   DeliveryStatus = "pending"
	DeliveryDelivered DeliveryStatus = "delivered"
	DeliveryDead      DeliveryStatus = "dead"
)

// Notification is a durable outbound message derived from an event. It is
// queued at the moment the originating event is applied and retried by the
// notification dispatcher until it either succeeds or exhausts its attempts.
type Notification struct {
	ID          string
	OrderID     string
	Kind        NotificationKind
	Subject     string
	Body        string
	Status      DeliveryStatus
	Attempts    int
	NextRetryAt time.Time
	CreatedAt   time.Time
	DeliveredAt time.Time
}

// IDGenerator produces unique, sortable identifiers. The default
// implementation is a monotonic ULID-ish construction from a clock + random
// tail, but the interface lets tests inject deterministic values.
type IDGenerator interface {
	NewID() string
}

// Clock abstracts time so tests can control ordering and retry scheduling.
type Clock interface {
	Now() time.Time
}

// SystemClock is the production Clock, returning wall time.
type SystemClock struct{}

// Now returns the current wall time in UTC.
func (SystemClock) Now() time.Time { return time.Now().UTC() }

// MonotonicID is the default IDGenerator. IDs are 26 chars:
//
//	<13 char base36 millisecond timestamp><12 hex random tail>
//
// The leading timestamp makes IDs lexicographically sortable by creation time,
// which is convenient for audit listings. The random tail disambiguates IDs
// minted within the same millisecond. It is safe for concurrent use.
type MonotonicID struct {
	Counter uint64
	Epoch   time.Time
}

// NewMonotonicID returns an IDGenerator whose timestamp component is measured
// from epoch (typically the process start time). A zero epoch defaults to the
// Unix epoch.
func NewMonotonicID(epoch time.Time) *MonotonicID {
	if epoch.IsZero() {
		epoch = time.Unix(0, 0)
	}
	return &MonotonicID{Epoch: epoch}
}

// NewID returns a new unique identifier.
func (m *MonotonicID) NewID() string {
	n := atomic.AddUint64(&m.Counter, 1)
	ms := m.ms(n)
	return fmt.Sprintf("%013s%012s", encodeBase36(ms), randHex(12))
}

func (m *MonotonicID) ms(n uint64) uint64 {
	// Timestamp ticks from the generator's epoch plus a per-call increment to
	// guarantee monotonic increase even when the clock has low resolution.
	return uint64(time.Now().UTC().Sub(m.Epoch).Milliseconds()) + n
}

const base36alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"

func encodeBase36(n uint64) string {
	if n == 0 {
		return "0"
	}
	buf := make([]byte, 0, 16)
	for n > 0 {
		buf = append([]byte{base36alphabet[n%36]}, buf...)
		n /= 36
	}
	return string(buf)
}

func randHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		// rand.Read only errors when the system RNG is unavailable, which
		// would make the whole process unreliable. Fall back to a fixed
		// tail so the ID is still well-formed.
		return "000000000000"
	}
	return hex.EncodeToString(b)[:n]
}

// DeterministicID is a test IDGenerator that yields IDs from a fixed list in
// order and then synthesizes further values. It is not safe for production.
type DeterministicID struct {
	Seed    []string
	Counter int
}

// NewID returns the next seeded ID, or a synthesised "det-<n>" once the seed
// is exhausted.
func (d *DeterministicID) NewID() string {
	if d.Counter < len(d.Seed) {
		v := d.Seed[d.Counter]
		d.Counter++
		return v
	}
	v := fmt.Sprintf("det-%d", d.Counter)
	d.Counter++
	return v
}
