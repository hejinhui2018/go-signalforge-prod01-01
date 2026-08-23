package notification

import (
	"context"
	"errors"
	"testing"
	"time"

	"signalforge/domain"
	"signalforge/store"
)

func newDispatcher(t *testing.T, st *store.Store, sink Sink, clock domain.Clock) *Dispatcher {
	t.Helper()
	return NewDispatcher(st, sink, clock, Config{RetryBase: time.Millisecond, RetryMax: 10 * time.Millisecond, BatchSize: 10}, nil)
}

func TestDispatcher_DeliversPending(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()
	clock := domain.SystemClock{}

	seedOrder(t, st, clock.Now(), "o1")

	rec := &RecordSink{}
	d := newDispatcher(t, st, rec, clock)

	processed, delivered, err := d.DrainOnce(ctx)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if processed != 1 || delivered != 1 {
		t.Errorf("want 1 processed/delivered, got %d/%d", processed, delivered)
	}
	if len(rec.Delivered()) != 1 {
		t.Errorf("want 1 recorded delivery, got %d", len(rec.Delivered()))
	}
}

func TestDispatcher_RetryAndEventualSuccess(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()

	// a controllable clock so retry scheduling is deterministic
	clock := &manualClock{t: time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)}
	seedOrder(t, st, clock.Now(), "o2")

	// Fail the first delivery, succeed thereafter.
	rec := &RecordSink{FailNext: 1}
	d := NewDispatcher(st, rec, clock, Config{RetryBase: time.Second, RetryMax: time.Minute, BatchSize: 10, MaxAttempts: 5}, nil)

	// First drain: delivery fails, retry scheduled.
	processed, delivered, err := d.DrainOnce(ctx)
	if err != nil {
		t.Fatalf("drain1: %v", err)
	}
	if processed != 1 || delivered != 0 {
		t.Fatalf("drain1: want 1 processed 0 delivered, got %d/%d", processed, delivered)
	}

	// Advance past the retry time and drain again -> succeeds.
	clock.t = clock.t.Add(2 * time.Second)
	processed, delivered, err = d.DrainOnce(ctx)
	if err != nil {
		t.Fatalf("drain2: %v", err)
	}
	if processed != 1 || delivered != 1 {
		t.Fatalf("drain2: want 1 processed 1 delivered, got %d/%d", processed, delivered)
	}
	if rec.Failures() != 1 {
		t.Errorf("want 1 failure recorded, got %d", rec.Failures())
	}

	// No more pending.
	pending, _ := d.PendingCount(ctx)
	if pending != 0 {
		t.Errorf("want 0 pending, got %d", pending)
	}
}

func TestDispatcher_DeadLettersAfterMaxAttempts(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()
	clock := &manualClock{t: time.Now().UTC()}
	seedOrder(t, st, clock.Now(), "o3")

	// Always-fail sink.
	rec := &RecordSink{Permanent: true}
	d := NewDispatcher(st, rec, clock, Config{RetryBase: time.Millisecond, RetryMax: 10 * time.Millisecond, BatchSize: 10, MaxAttempts: 1}, nil)

	processed, delivered, err := d.DrainOnce(ctx)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if processed != 1 || delivered != 0 {
		t.Fatalf("want 1 processed 0 delivered, got %d/%d", processed, delivered)
	}
	pending, _ := d.PendingCount(ctx)
	if pending != 0 {
		t.Errorf("dead-lettered should not be pending, got %d", pending)
	}
}

func TestDispatcher_TransientFailuresDeadLetterAtMax(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	defer st.Close()
	clock := &manualClock{t: time.Now().UTC()}
	seedOrder(t, st, clock.Now(), "o4")

	rec := &RecordSink{FailNext: 100} // always fail transiently
	d := NewDispatcher(st, rec, clock, Config{RetryBase: time.Millisecond, RetryMax: 5 * time.Millisecond, BatchSize: 10, MaxAttempts: 3}, nil)

	// drain with advancing clock until dead-lettered
	for i := 0; i < 10; i++ {
		d.DrainOnce(ctx)
		clock.t = clock.t.Add(time.Second)
		ns, _ := st.NotificationsByOrder(ctx, "o4")
		if len(ns) == 1 && ns[0].Status == domain.DeliveryDead {
			if ns[0].Attempts < 3 {
				t.Errorf("want >=3 attempts at dead, got %d", ns[0].Attempts)
			}
			return
		}
	}
	t.Fatal("notification never dead-lettered")
}

func TestSinkFunc(t *testing.T) {
	ctx := context.Background()
	called := false
	sink := SinkFunc(func(_ context.Context, _ domain.Notification) error {
		called = true
		return nil
	})
	if err := sink.Deliver(ctx, domain.Notification{}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if !called {
		t.Error("SinkFunc not called")
	}
	// ErrSinkDown is distinct from nil
	if errors.Is(nil, ErrSinkDown) {
		t.Error("nil should not be ErrSinkDown")
	}
}

// manualClock is a controllable Clock.
type manualClock struct{ t time.Time }

func (m *manualClock) Now() time.Time { return m.t }

// seedOrder opens+assigns an order so an assigned notification is pending and
// already due (next_retry_at == now, the order's assigned-At). The dispatcher's
// clock must report a time >= now for the notification to be picked up.
func seedOrder(t *testing.T, st *store.Store, now time.Time, orderID string) {
	t.Helper()
	ctx := context.Background()
	o := domain.Order{ID: orderID, Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal, Status: domain.StatusQueued, CreatedAt: now, UpdatedAt: now}
	st.AppendAndProject(ctx, o, domain.Event{OrderID: orderID, Type: domain.EventOrderOpened, OccurredAt: now, Payload: mustJSONPayload(domain.OpenedPayload{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})})
	o.Status = domain.StatusAssigned
	o.AssignedCrew = "c"
	o.UpdatedAt = now
	st.AppendAndProject(ctx, o, domain.Event{OrderID: orderID, Type: domain.EventOrderAssigned, OccurredAt: now, Payload: mustJSONPayload(domain.AssignedPayload{Crew: "c"})})
}

func mustJSONPayload(v any) []byte {
	b, _ := domain.EncodePayload(v)
	return b
}
