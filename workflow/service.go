// Package workflow is the application/command layer of SignalForge. It turns
// external commands (open, assign, start, pause, resume, complete, cancel,
// record-evidence) into validated journal appends, projection updates, and
// notification enqueues. Each command is applied as a single atomic unit so
// that the journal, the current-order projection, and the outbound queue are
// never out of sync.
//
// The Service depends only on domain types and a small set of repository
// interfaces, which makes it trivially testable with an in-memory store.
package workflow

import (
	"context"
	"errors"
	"fmt"

	"signalforge/domain"
)

// Repos is the set of repositories the workflow service needs. It is an
// interface so the real *store.Store and an in-memory fake both satisfy it.
type Repos interface {
	// AppendAndProject appends the event, updates the order projection, and
	// enqueues the derived notification (if any) in a single transaction.
	// Implementations must set the event Sequence and return the updated
	// order projection plus the notification (zero value if none).
	AppendAndProject(ctx context.Context, o domain.Order, e domain.Event) (domain.Order, domain.Notification, bool, error)

	GetOrder(ctx context.Context, id string) (domain.Order, error)
	ListOrders(ctx context.Context, status domain.Status) ([]domain.Order, error)
	OrderExists(ctx context.Context, id string) (bool, error)
	EventsByOrder(ctx context.Context, orderID string) ([]domain.Event, error)
	NotificationsByOrder(ctx context.Context, orderID string) ([]domain.Notification, error)
}

// Service is the application layer. Construct with NewService.
type Service struct {
	repos Repos
	ids   domain.IDGenerator
	clock domain.Clock
	log   Logger
}

// Logger is the minimal logging surface the workflow layer needs. The concrete
// implementation lives in the command/http packages.
type Logger interface {
	Info(msg string, fields ...Field)
	Error(msg string, fields ...Field)
}

// Field is a structured-log key/value. A nil Logger discards.
type Field struct {
	Key string
	Val any
}

// F is a convenience Field constructor.
func F(k string, v any) Field { return Field{Key: k, Val: v} }

// noopLogger discards all output. It is the default when none is supplied.
type noopLogger struct{}

func (noopLogger) Info(string, ...Field)  {}
func (noopLogger) Error(string, ...Field) {}

// NewService constructs a Service. ids and clock may be nil to use the
// production defaults; log may be nil to discard.
func NewService(repos Repos, ids domain.IDGenerator, clock domain.Clock, log Logger) *Service {
	if ids == nil {
		ids = domain.NewMonotonicID(domain.SystemClock{}.Now())
	}
	if clock == nil {
		clock = domain.SystemClock{}
	}
	if log == nil {
		log = noopLogger{}
	}
	return &Service{repos: repos, ids: ids, clock: clock, log: log}
}

// Open creates a new work order in the queued state.
func (s *Service) Open(ctx context.Context, title, deviceID, alert string, priority domain.Priority) (domain.Order, error) {
	if err := domain.ValidateNewOrder(title, deviceID, alert, priority); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	id := s.ids.NewID()
	payload, err := domain.EncodePayload(domain.OpenedPayload{
		Title: title, DeviceID: deviceID, Alert: alert, Priority: priority,
	})
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: encode opened: %w", err)
	}
	order := domain.Order{
		ID: id, Title: title, DeviceID: deviceID, Alert: alert,
		Priority: priority, Status: domain.StatusQueued,
		CreatedAt: now, UpdatedAt: now,
	}
	e := domain.Event{OrderID: id, Type: domain.EventOrderOpened, OccurredAt: now, Payload: payload}
	order, _, _, err = s.repos.AppendAndProject(ctx, order, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order opened", F("order_id", id), F("device", deviceID), F("priority", priority))
	return order, nil
}

// Assign moves an order queued -> assigned to a crew.
func (s *Service) Assign(ctx context.Context, orderID, crew string) (domain.Order, error) {
	if crew == "" {
		return domain.Order{}, errors.New("workflow: crew is required")
	}
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: assign: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusAssigned); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	payload, err := domain.EncodePayload(domain.AssignedPayload{Crew: crew})
	if err != nil {
		return domain.Order{}, err
	}
	o.AssignedCrew = crew
	o.Status = domain.StatusAssigned
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderAssigned, OccurredAt: now, Payload: payload}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order assigned", F("order_id", orderID), F("crew", crew))
	return o, nil
}

// Start moves an assigned order into in_progress.
func (s *Service) Start(ctx context.Context, orderID string) (domain.Order, error) {
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: start: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusInProgress); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	o.Status = domain.StatusInProgress
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderStarted, OccurredAt: now}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order started", F("order_id", orderID))
	return o, nil
}

// Pause moves an in_progress order into paused.
func (s *Service) Pause(ctx context.Context, orderID string) (domain.Order, error) {
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: pause: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusPaused); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	o.Status = domain.StatusPaused
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderPaused, OccurredAt: now}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order paused", F("order_id", orderID))
	return o, nil
}

// Resume moves a paused order back into in_progress.
func (s *Service) Resume(ctx context.Context, orderID string) (domain.Order, error) {
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: resume: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusInProgress); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	o.Status = domain.StatusInProgress
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderResumed, OccurredAt: now}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order resumed", F("order_id", orderID))
	return o, nil
}

// Complete moves an in_progress order into the completed terminal state.
func (s *Service) Complete(ctx context.Context, orderID, crew string) (domain.Order, error) {
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: complete: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusCompleted); err != nil {
		return domain.Order{}, err
	}
	if crew == "" {
		crew = o.AssignedCrew
	}
	now := s.clock.Now()
	payload, err := domain.EncodePayload(domain.CompletedPayload{Crew: crew})
	if err != nil {
		return domain.Order{}, err
	}
	o.Status = domain.StatusCompleted
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderCompleted, OccurredAt: now, Payload: payload}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order completed", F("order_id", orderID))
	return o, nil
}

// Cancel moves an order into the cancelled terminal state. Cancellation is
// legal from any non-terminal state.
func (s *Service) Cancel(ctx context.Context, orderID, reason string) (domain.Order, error) {
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: cancel: %w", err)
	}
	if err := domain.ValidateTransition(o.Status, domain.StatusCancelled); err != nil {
		return domain.Order{}, err
	}
	now := s.clock.Now()
	payload, err := domain.EncodePayload(domain.CancelledPayload{Reason: reason})
	if err != nil {
		return domain.Order{}, err
	}
	o.Status = domain.StatusCancelled
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventOrderCancelled, OccurredAt: now, Payload: payload}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("order cancelled", F("order_id", orderID), F("reason", reason))
	return o, nil
}

// RecordEvidence attaches inspection evidence to an in_progress order. Evidence
// does not change the lifecycle status; it is recorded in the journal and
// emits an evidence notification.
func (s *Service) RecordEvidence(ctx context.Context, orderID, crew, kind, summary, detail string) (domain.Order, error) {
	if err := domain.ValidateEvidence(crew, kind, summary); err != nil {
		return domain.Order{}, err
	}
	o, err := s.repos.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("workflow: evidence: %w", err)
	}
	if o.Status != domain.StatusInProgress {
		return domain.Order{}, fmt.Errorf("workflow: evidence requires in_progress, got %s", o.Status)
	}
	now := s.clock.Now()
	payload, err := domain.EncodePayload(domain.EvidencePayload{Crew: crew, Kind: kind, Summary: summary, Detail: detail})
	if err != nil {
		return domain.Order{}, err
	}
	o.UpdatedAt = now
	e := domain.Event{OrderID: orderID, Type: domain.EventEvidenceRecorded, OccurredAt: now, Payload: payload}
	o, _, _, err = s.repos.AppendAndProject(ctx, o, e)
	if err != nil {
		return domain.Order{}, err
	}
	s.log.Info("evidence recorded", F("order_id", orderID), F("kind", kind))
	return o, nil
}

// Get returns the current projection of an order.
func (s *Service) Get(ctx context.Context, orderID string) (domain.Order, error) {
	return s.repos.GetOrder(ctx, orderID)
}

// List returns orders optionally filtered by status.
func (s *Service) List(ctx context.Context, status domain.Status) ([]domain.Order, error) {
	return s.repos.ListOrders(ctx, status)
}

// AuditTrail returns the journal for an order.
func (s *Service) AuditTrail(ctx context.Context, orderID string) ([]domain.Event, error) {
	if orderID == "" {
		return nil, errors.New("workflow: empty order id")
	}
	return s.repos.EventsByOrder(ctx, orderID)
}

// Notifications returns the notifications derived from an order's events.
func (s *Service) Notifications(ctx context.Context, orderID string) ([]domain.Notification, error) {
	if orderID == "" {
		return nil, errors.New("workflow: empty order id")
	}
	return s.repos.NotificationsByOrder(ctx, orderID)
}

// Clock exposes the service clock (used by notification dispatcher config).
func (s *Service) Clock() domain.Clock { return s.clock }

// IDs exposes the id generator (used by notification enqueue).
func (s *Service) IDs() domain.IDGenerator { return s.ids }
