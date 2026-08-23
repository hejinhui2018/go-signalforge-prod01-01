package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"signalforge/domain"
	"signalforge/store"
)

func newTestService(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	clock := domain.SystemClock{}
	ids := domain.NewMonotonicID(clock.Now())
	return NewService(st, ids, clock, nil), st
}

func TestService_OpenAssignStartComplete(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)

	o, err := svc.Open(ctx, "Replace GW-1 battery", "GW-1", "battery_low", domain.PriorityHigh)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if o.Status != domain.StatusQueued {
		t.Fatalf("want queued, got %s", o.Status)
	}

	if _, err := svc.Assign(ctx, o.ID, "crew-alpha"); err != nil {
		t.Fatalf("assign: %v", err)
	}
	if _, err := svc.Start(ctx, o.ID); err != nil {
		t.Fatalf("start: %v", err)
	}
	o, err = svc.Complete(ctx, o.ID, "crew-alpha")
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if o.Status != domain.StatusCompleted {
		t.Errorf("want completed, got %s", o.Status)
	}

	// audit trail should have 4 events
	events, err := svc.AuditTrail(ctx, o.ID)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if len(events) != 4 {
		t.Errorf("want 4 events, got %d", len(events))
	}
}

func TestService_IllegalTransitionRejected(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o, _ := svc.Open(ctx, "t", "GW-1", "a", domain.PriorityNormal)

	// cannot start before assigning
	_, err := svc.Start(ctx, o.ID)
	if err == nil {
		t.Fatal("start without assign should fail")
	}
	if !errors.Is(err, nil) { // err is non-nil, good; verify it mentions illegal
		_ = err
	}
	if msg := err.Error(); msg == "" || !contains(msg, "illegal") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestService_PauseResumeCycle(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o, _ := svc.Open(ctx, "t", "GW-1", "a", domain.PriorityNormal)
	svc.Assign(ctx, o.ID, "c")
	svc.Start(ctx, o.ID)

	if _, err := svc.Pause(ctx, o.ID); err != nil {
		t.Fatalf("pause: %v", err)
	}
	got, _ := svc.Get(ctx, o.ID)
	if got.Status != domain.StatusPaused {
		t.Fatalf("want paused, got %s", got.Status)
	}
	if _, err := svc.Resume(ctx, o.ID); err != nil {
		t.Fatalf("resume: %v", err)
	}
	got, _ = svc.Get(ctx, o.ID)
	if got.Status != domain.StatusInProgress {
		t.Fatalf("want in_progress, got %s", got.Status)
	}
	// complete after resume
	if _, err := svc.Complete(ctx, o.ID, ""); err != nil {
		t.Fatalf("complete: %v", err)
	}
}

func TestService_CancelFromQueued(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o, _ := svc.Open(ctx, "t", "GW-1", "a", domain.PriorityNormal)
	o, err := svc.Cancel(ctx, o.ID, "duplicate")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if o.Status != domain.StatusCancelled {
		t.Fatalf("want cancelled, got %s", o.Status)
	}
	// terminal: cannot start
	if _, err := svc.Start(ctx, o.ID); err == nil {
		t.Fatal("start after cancel should fail")
	}
}

func TestService_RecordEvidenceRequiresInProgress(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o, _ := svc.Open(ctx, "t", "GW-1", "a", domain.PriorityNormal)
	// evidence before in_progress must fail
	if _, err := svc.RecordEvidence(ctx, o.ID, "c", "photo", "summary", ""); err == nil {
		t.Fatal("evidence before in_progress should fail")
	}
	svc.Assign(ctx, o.ID, "c")
	svc.Start(ctx, o.ID)
	if _, err := svc.RecordEvidence(ctx, o.ID, "c", "photo", "summary", "detail"); err != nil {
		t.Fatalf("evidence in progress: %v", err)
	}
	// audit should include the evidence event
	events, _ := svc.AuditTrail(ctx, o.ID)
	found := false
	for _, e := range events {
		if e.Type == domain.EventEvidenceRecorded {
			found = true
		}
	}
	if !found {
		t.Error("evidence event missing from audit trail")
	}
}

func TestService_ValidationErrors(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	cases := []struct {
		name string
		fn   func() error
	}{
		{"open missing title", func() error { _, err := svc.Open(ctx, "", "GW", "a", domain.PriorityNormal); return err }},
		{"open bad priority", func() error { _, err := svc.Open(ctx, "t", "GW", "a", domain.Priority("x")); return err }},
		{"assign missing crew", func() error { _, err := svc.Assign(ctx, "anything", ""); return err }},
		{"evidence missing crew", func() error { _, err := svc.RecordEvidence(ctx, "x", "", "k", "s", ""); return err }},
	}
	for _, c := range cases {
		if err := c.fn(); err == nil {
			t.Errorf("%s: want error, got nil", c.name)
		}
	}
}

func TestService_NotificationsProduced(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o, _ := svc.Open(ctx, "t", "GW-1", "a", domain.PriorityNormal)
	svc.Assign(ctx, o.ID, "c") // assigned notification
	svc.Start(ctx, o.ID)
	svc.Pause(ctx, o.ID)  // paused notification
	svc.Resume(ctx, o.ID) // resumed notification
	svc.Start(ctx, o.ID)  // illegal - should fail; not called
	_ = o
	// expect notifications: assigned, paused, resumed = 3
	ns, err := svc.Notifications(ctx, o.ID)
	if err != nil {
		t.Fatalf("notifications: %v", err)
	}
	if len(ns) != 3 {
		t.Errorf("want 3 notifications, got %d", len(ns))
	}
}

func TestService_ListAndFilter(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	o1, _ := svc.Open(ctx, "t1", "GW-1", "a", domain.PriorityNormal)
	o2, _ := svc.Open(ctx, "t2", "GW-2", "a", domain.PriorityHigh)
	svc.Cancel(ctx, o2.ID, "x")

	all, err := svc.List(ctx, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(all) != 2 {
		t.Errorf("want 2 orders, got %d", len(all))
	}

	cancelled, _ := svc.List(ctx, domain.StatusCancelled)
	if len(cancelled) != 1 || cancelled[0].ID != o2.ID {
		t.Errorf("cancelled filter wrong: %+v", cancelled)
	}
	queued, _ := svc.List(ctx, domain.StatusQueued)
	if len(queued) != 1 || queued[0].ID != o1.ID {
		t.Errorf("queued filter wrong: %+v", queued)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || (len(s) > 0 && containsStr(s, substr)))
}

func containsStr(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestService_DeterministicClock(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	fixed := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := fixedClock{t: fixed}
	ids := &domain.DeterministicID{Seed: []string{"order-A"}}
	svc := NewService(st, ids, clock, nil)

	o, err := svc.Open(ctx, "t", "GW", "a", domain.PriorityNormal)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if o.ID != "order-A" {
		t.Errorf("want order-A, got %s", o.ID)
	}
	if !o.CreatedAt.Equal(fixed) {
		t.Errorf("want fixed time, got %v", o.CreatedAt)
	}
}

type fixedClock struct{ t time.Time }

func (f fixedClock) Now() time.Time { return f.t }
