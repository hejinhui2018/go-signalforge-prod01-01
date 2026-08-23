package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"signalforge/domain"
)

// newTestStore opens an in-memory store for the duration of the test.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	s, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestOpen_MigratesSchema(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	var version int
	if err := s.db.QueryRowContext(ctx, "SELECT version FROM schema_migrations").Scan(&version); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if version != SchemaVersion {
		t.Errorf("schema version = %d, want %d", version, SchemaVersion)
	}
	// Verify tables exist by inserting a no-op dependency check.
	for _, table := range []string{"orders", "events", "notifications"} {
		var n int
		if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil {
			t.Errorf("table %s missing: %v", table, err)
		}
	}
}

func TestAppendAndProject_OpenCreatesOrderAndNoNotification(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	o := domain.Order{
		ID: "o1", Title: "t", DeviceID: "GW-1", Alert: "a",
		Priority: domain.PriorityNormal, Status: domain.StatusQueued,
		CreatedAt: now, UpdatedAt: now,
	}
	e := domain.Event{OrderID: "o1", Type: domain.EventOrderOpened, OccurredAt: now,
		Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-1", Alert: "a", Priority: domain.PriorityNormal})}

	o, notif, hasN, err := s.AppendAndProject(ctx, o, e)
	if err != nil {
		t.Fatalf("append and project: %v", err)
	}
	if hasN {
		t.Error("opened should not produce notification")
	}
	_ = notif

	got, err := s.GetOrder(ctx, "o1")
	if err != nil {
		t.Fatalf("get order: %v", err)
	}
	if got.Status != domain.StatusQueued || got.Priority != domain.PriorityNormal {
		t.Errorf("projection wrong: %+v", got)
	}
	// The sequence is assigned by the store during append; read it back from
	// the journal (AppendAndProject takes e by value, so the caller's copy is
	// not mutated — callers needing the sequence use AuditTrail).
	events, err := s.ReadEvents(ctx)
	if err != nil || len(events) != 1 || events[0].Sequence == 0 {
		t.Errorf("event sequence not persisted: events=%+v err=%v", events, err)
	}
}

func TestAppendAndProject_AssignEnqueuesNotification(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	// seed an order
	o := domain.Order{ID: "o2", Title: "t", DeviceID: "GW-2", Alert: "a", Priority: domain.PriorityHigh, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	_, _, _, _ = s.AppendAndProject(ctx, o, domain.Event{OrderID: "o2", Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-2", Alert: "a", Priority: domain.PriorityHigh})})

	// assign
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "crew-1"
	o.UpdatedAt = now.Add(time.Minute)
	e := domain.Event{OrderID: "o2", Type: domain.EventOrderAssigned, OccurredAt: o.UpdatedAt, Payload: mustJSON(domain.AssignedPayload{Crew: "crew-1"})}
	_, notif, hasN, err := s.AppendAndProject(ctx, o, e)
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if !hasN || notif.Kind != domain.NotifyAssigned {
		t.Fatalf("assign notification wrong: has=%v %+v", hasN, notif)
	}
	if notif.Status != domain.DeliveryPending {
		t.Errorf("notification should be pending, got %s", notif.Status)
	}
	// notification persisted
	ns, _ := s.NotificationsByOrder(ctx, "o2")
	if len(ns) != 1 || ns[0].Kind != domain.NotifyAssigned {
		t.Errorf("notificationsByOrder wrong: %+v", ns)
	}
}

func TestGetOrder_NotFound(t *testing.T) {
	s := newTestStore(t)
	_, err := s.GetOrder(context.Background(), "nope")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("want ErrNotFound, got %v", err)
	}
}

func TestReadEvents_SequenceOrder(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	o := domain.Order{ID: "o3", Title: "t", DeviceID: "GW-3", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o3", Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-3", Alert: "a", Priority: domain.PriorityNormal})})
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "c"
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o3", Type: domain.EventOrderAssigned, OccurredAt: now.Add(time.Minute), Payload: mustJSON(domain.AssignedPayload{Crew: "c"})})

	events, err := s.ReadEvents(ctx)
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("want 2 events, got %d", len(events))
	}
	if events[0].Sequence >= events[1].Sequence {
		t.Error("events not in ascending sequence")
	}
	if events[0].Type != domain.EventOrderOpened || events[1].Type != domain.EventOrderAssigned {
		t.Errorf("event order wrong: %s %s", events[0].Type, events[1].Type)
	}
}

func TestNotification_RetryAndDeadLetter(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	o := domain.Order{ID: "o4", Title: "t", DeviceID: "GW-4", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	_, _, _, _ = s.AppendAndProject(ctx, o, domain.Event{OrderID: "o4", Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-4", Alert: "a", Priority: domain.PriorityNormal})})
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "c"
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o4", Type: domain.EventOrderAssigned, OccurredAt: now.Add(time.Minute), Payload: mustJSON(domain.AssignedPayload{Crew: "c"})})

	ns, _ := s.NotificationsByOrder(ctx, "o4")
	if len(ns) != 1 {
		t.Fatalf("want 1 notification, got %d", len(ns))
	}
	id := ns[0].ID

	// first failure -> retry
	if err := s.MarkRetry(ctx, id, 1, now.Add(2*time.Minute), 3); err != nil {
		t.Fatalf("mark retry: %v", err)
	}
	n, _ := s.Notification(ctx, id)
	if n.Attempts != 1 || n.Status != domain.DeliveryPending {
		t.Errorf("after 1st retry: %+v", n)
	}

	// second failure -> retry
	s.MarkRetry(ctx, id, 2, now.Add(4*time.Minute), 3)
	n, _ = s.Notification(ctx, id)
	if n.Attempts != 2 || n.Status != domain.DeliveryPending {
		t.Errorf("after 2nd retry: %+v", n)
	}

	// third failure hits max -> dead
	s.MarkRetry(ctx, id, 3, now.Add(8*time.Minute), 3)
	n, _ = s.Notification(ctx, id)
	if n.Status != domain.DeliveryDead {
		t.Errorf("want dead, got %s", n.Status)
	}

	// pending count excludes dead
	pending, _ := s.PendingCount(ctx)
	if pending != 0 {
		t.Errorf("want 0 pending, got %d", pending)
	}
}

func TestPendingNotifications_DueOrdering(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	// two notifications: one due now, one in the future
	for i, id := range []string{"due", "later"} {
		oid := "order-" + id
		o := domain.Order{ID: oid, Title: "t", DeviceID: "GW-" + id, Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
		s.AppendAndProject(ctx, o, domain.Event{OrderID: oid, Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-" + id, Alert: "a", Priority: domain.PriorityNormal})})
		o.Status = domain.StatusAssigned
		s.AppendAndProject(ctx, o, domain.Event{OrderID: oid, Type: domain.EventOrderAssigned, OccurredAt: now, Payload: mustJSON(domain.AssignedPayload{Crew: "c"})})
		nid := ""
		ns, _ := s.NotificationsByOrder(ctx, oid)
		if len(ns) > 0 {
			nid = ns[0].ID
		}
		// "later" scheduled far in the future
		nxt := now
		if i == 1 {
			nxt = now.Add(time.Hour)
		}
		s.MarkRetry(ctx, nid, 1, nxt, 5)
	}

	due, err := s.PendingNotifications(ctx, now, 10)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("want 1 due, got %d", len(due))
	}
}

func TestNotificationStats(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	o := domain.Order{ID: "o5", Title: "t", DeviceID: "GW-5", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o5", Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW-5", Alert: "a", Priority: domain.PriorityNormal})})
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "c"
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o5", Type: domain.EventOrderAssigned, OccurredAt: now, Payload: mustJSON(domain.AssignedPayload{Crew: "c"})})
	o.Status = domain.StatusInProgress
	s.AppendAndProject(ctx, o, domain.Event{OrderID: "o5", Type: domain.EventOrderStarted, OccurredAt: now.Add(time.Minute)})

	pending, delivered, dead, err := s.NotificationStats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if pending != 1 || delivered != 0 || dead != 0 {
		t.Errorf("stats = pending %d delivered %d dead %d", pending, delivered, dead)
	}
}

func TestPersistence_AcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "\\reopen.db"
	s1, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("open s1: %v", err)
	}
	now := time.Now().UTC()
	o := domain.Order{ID: "persist", Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	s1.AppendAndProject(ctx, o, domain.Event{OrderID: "persist", Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSON(domain.OpenedPayload{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})})
	s1.Close()

	s2, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("open s2: %v", err)
	}
	defer s2.Close()
	got, err := s2.GetOrder(ctx, "persist")
	if err != nil {
		t.Fatalf("get after reopen: %v", err)
	}
	if got.Status != domain.StatusQueued || got.Title != "t" {
		t.Errorf("projection lost after reopen: %+v", got)
	}
	events, _ := s2.ReadEvents(ctx)
	if len(events) != 1 {
		t.Errorf("want 1 event after reopen, got %d", len(events))
	}
}
