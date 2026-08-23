package recovery

import (
	"context"
	"testing"
	"time"

	"signalforge/domain"
	"signalforge/store"
)

func TestRecover_EmptyStore(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()

	snap, err := Recover(ctx, st)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if snap.EventCount != 0 || snap.OrderCount != 0 || snap.PendingNotifications != 0 {
		t.Errorf("empty snapshot non-zero: %+v", snap)
	}
	if snap.LatestSequence != 0 {
		t.Errorf("empty latest sequence = %d, want 0", snap.LatestSequence)
	}
}

func TestRecover_ReplaysJournalAndCounts(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()
	now := time.Now().UTC()

	// open + assign + start for one order
	o1 := domain.Order{ID: "r1", Title: "t", DeviceID: "GW-1", Alert: "a", Priority: domain.PriorityHigh, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	st.AppendAndProject(ctx, o1, event(domain.EventOrderOpened, o1.ID, now, domain.OpenedPayload{Title: "t", DeviceID: "GW-1", Alert: "a", Priority: domain.PriorityHigh}))
	o1.Status = domain.StatusAssigned
	o1.AssignedCrew = "c"
	o1.UpdatedAt = now.Add(time.Minute)
	st.AppendAndProject(ctx, o1, event(domain.EventOrderAssigned, o1.ID, o1.UpdatedAt, domain.AssignedPayload{Crew: "c"}))
	o1.Status = domain.StatusInProgress
	st.AppendAndProject(ctx, o1, event(domain.EventOrderStarted, o1.ID, now.Add(2*time.Minute), nil))

	// a second order that gets cancelled
	o2 := domain.Order{ID: "r2", Title: "t2", DeviceID: "GW-2", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	st.AppendAndProject(ctx, o2, event(domain.EventOrderOpened, o2.ID, now, domain.OpenedPayload{Title: "t2", DeviceID: "GW-2", Alert: "a", Priority: domain.PriorityNormal}))
	o2.Status = domain.StatusCancelled
	o2.UpdatedAt = now.Add(time.Minute)
	st.AppendAndProject(ctx, o2, event(domain.EventOrderCancelled, o2.ID, o2.UpdatedAt, domain.CancelledPayload{Reason: "dup"}))

	snap, err := Recover(ctx, st)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if snap.OrderCount != 2 {
		t.Errorf("order count = %d, want 2", snap.OrderCount)
	}
	// 5 events total
	if snap.EventCount != 5 {
		t.Errorf("event count = %d, want 5", snap.EventCount)
	}
	if snap.LatestSequence != 5 {
		t.Errorf("latest sequence = %d, want 5", snap.LatestSequence)
	}
	// status histogram
	if snap.OrdersByStatus[domain.StatusInProgress] != 1 {
		t.Errorf("in_progress count = %d, want 1", snap.OrdersByStatus[domain.StatusInProgress])
	}
	if snap.OrdersByStatus[domain.StatusCancelled] != 1 {
		t.Errorf("cancelled count = %d, want 1", snap.OrdersByStatus[domain.StatusCancelled])
	}
	// assign + cancel each produced a notification -> 2 pending
	if snap.PendingNotifications != 2 {
		t.Errorf("pending notifications = %d, want 2", snap.PendingNotifications)
	}
}

func TestRecover_PersistenceAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "\\recover.db"
	s1, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	o := domain.Order{ID: "rp", Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	s1.AppendAndProject(ctx, o, event(domain.EventOrderOpened, o.ID, now, domain.OpenedPayload{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal}))
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "c"
	s1.AppendAndProject(ctx, o, event(domain.EventOrderAssigned, o.ID, now.Add(time.Minute), domain.AssignedPayload{Crew: "c"}))
	s1.Close()

	s2, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	snap, err := Recover(ctx, s2)
	if err != nil {
		t.Fatalf("recover after restart: %v", err)
	}
	if snap.OrderCount != 1 || snap.EventCount != 2 {
		t.Errorf("post-restart snapshot wrong: %+v", snap)
	}
	if snap.PendingNotifications != 1 {
		t.Errorf("pending should survive restart, got %d", snap.PendingNotifications)
	}
	// open+assign -> assign produced 1 pending notification
	_ = snap
	// the persisted projection should reflect assigned
	got, _ := s2.GetOrder(ctx, "rp")
	if got.Status != domain.StatusAssigned || got.AssignedCrew != "c" {
		t.Errorf("projection not restored: %+v", got)
	}
}

// event is a small helper to build a domain.Event with encoded payload.
func event(typ domain.EventType, orderID string, at time.Time, payload any) domain.Event {
	var b []byte
	if payload != nil {
		b, _ = domain.EncodePayload(payload)
	}
	return domain.Event{OrderID: orderID, Type: typ, OccurredAt: at, Payload: b}
}
