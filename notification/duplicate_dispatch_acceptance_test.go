package notification

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"signalforge/domain"
	"signalforge/store"
)

type gatedAcceptanceSink struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *gatedAcceptanceSink) Deliver(_ context.Context, _ domain.Notification) error {
	call := s.calls.Add(1)
	if call == 1 {
		close(s.started)
		<-s.release
	}
	return nil
}

func TestConcurrentDrainsDeliverOnePendingNotification(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	clock := &manualClock{t: time.Date(2026, 8, 24, 10, 0, 0, 0, time.UTC)}
	seedOrder(t, st, clock.Now(), "acceptance-order")
	sink := &gatedAcceptanceSink{started: make(chan struct{}), release: make(chan struct{})}
	d := NewDispatcher(st, sink, clock, Config{BatchSize: 10}, nil)

	type result struct {
		delivered int
		err       error
	}
	results := make(chan result, 2)
	go func() {
		_, delivered, err := d.DrainOnce(ctx)
		results <- result{delivered: delivered, err: err}
	}()
	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("first drain did not reach sink")
	}
	go func() {
		_, delivered, err := d.DrainOnce(ctx)
		results <- result{delivered: delivered, err: err}
	}()

	deadline := time.Now().Add(300 * time.Millisecond)
	for sink.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(sink.release)

	var totalDelivered int
	for i := 0; i < 2; i++ {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatalf("drain: %v", got.err)
			}
			totalDelivered += got.delivered
		case <-time.After(time.Second):
			t.Fatal("drain did not finish")
		}
	}
	if calls := sink.calls.Load(); calls != 1 {
		t.Fatalf("downstream delivery calls = %d, want 1", calls)
	}
	if totalDelivered != 1 {
		t.Fatalf("reported delivered = %d, want 1", totalDelivered)
	}
	pending, err := d.PendingCount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending notifications = %d, want 0", pending)
	}
}
