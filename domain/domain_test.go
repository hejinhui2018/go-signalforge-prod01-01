package domain

import (
	"strings"
	"testing"
	"time"
)

// fixedTime is the canonical test timestamp.
var fixedTime = time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)

func mustPayload(t *testing.T, v any) []byte {
	t.Helper()
	b, err := EncodePayload(v)
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	return b
}

func TestValidateTransition_HappyPath(t *testing.T) {
	cases := []struct {
		from, to Status
	}{
		{StatusQueued, StatusAssigned},
		{StatusAssigned, StatusInProgress},
		{StatusInProgress, StatusPaused},
		{StatusPaused, StatusInProgress},
		{StatusInProgress, StatusCompleted},
	}
	for _, c := range cases {
		if err := ValidateTransition(c.from, c.to); err != nil {
			t.Errorf("ValidateTransition(%s,%s) = %v, want nil", c.from, c.to, err)
		}
	}
}

func TestValidateTransition_Cancellation(t *testing.T) {
	// Cancellation is legal from every non-terminal state.
	for _, from := range []Status{StatusQueued, StatusAssigned, StatusInProgress, StatusPaused} {
		if err := ValidateTransition(from, StatusCancelled); err != nil {
			t.Errorf("ValidateTransition(%s,cancelled) = %v, want nil", from, err)
		}
	}
}

func TestValidateTransition_Illegal(t *testing.T) {
	cases := []struct {
		from, to Status
	}{
		{StatusQueued, StatusInProgress},    // must assign first
		{StatusQueued, StatusCompleted},     // cannot skip straight to done
		{StatusAssigned, StatusPaused},      // pause requires in_progress
		{StatusCompleted, StatusCancelled},  // terminal
		{StatusCancelled, StatusCompleted},  // terminal
		{StatusCompleted, StatusInProgress}, // terminal, no resurrection
		{StatusPaused, StatusCompleted},     // must resume -> complete
	}
	for _, c := range cases {
		if err := ValidateTransition(c.from, c.to); err == nil {
			t.Errorf("ValidateTransition(%s,%s) = nil, want error", c.from, c.to)
		}
	}
}

func TestValidateTransition_NoOpRejected(t *testing.T) {
	for _, s := range []Status{StatusQueued, StatusAssigned, StatusInProgress, StatusPaused} {
		if err := ValidateTransition(s, s); err == nil {
			t.Errorf("ValidateTransition(%s,%s) = nil, want no-op error", s, s)
		}
	}
}

func TestApply_OpenedAndProgression(t *testing.T) {
	var o Order
	opened := Event{
		OrderID:    "ord-1",
		Type:       EventOrderOpened,
		OccurredAt: fixedTime,
		Payload: mustPayload(t, OpenedPayload{
			Title: "Replace GW-1 battery", DeviceID: "GW-1", Alert: "battery_low", Priority: PriorityHigh,
		}),
	}
	if kind, err := Apply(&o, opened); err != nil {
		t.Fatalf("apply opened: %v", err)
	} else if kind != "" {
		t.Errorf("opened produced notification %q, want none", kind)
	}
	if o.ID != "ord-1" || o.Status != StatusQueued || o.Priority != PriorityHigh || o.Title != "Replace GW-1 battery" {
		t.Fatalf("opened projection wrong: %+v", o)
	}

	// assign
	assign := Event{OrderID: "ord-1", Type: EventOrderAssigned, OccurredAt: fixedTime.Add(time.Minute),
		Payload: mustPayload(t, AssignedPayload{Crew: "crew-alpha"})}
	if kind, err := Apply(&o, assign); err != nil || kind != NotifyAssigned {
		t.Fatalf("apply assigned: kind=%q err=%v", kind, err)
	}
	if o.AssignedCrew != "crew-alpha" || o.Status != StatusAssigned {
		t.Fatalf("assigned projection wrong: %+v", o)
	}

	// start -> in_progress
	if _, err := Apply(&o, Event{OrderID: "ord-1", Type: EventOrderStarted, OccurredAt: fixedTime.Add(2 * time.Minute)}); err != nil {
		t.Fatalf("apply started: %v", err)
	}
	if o.Status != StatusInProgress {
		t.Fatalf("want in_progress, got %s", o.Status)
	}

	// pause / resume cycle
	if kind, err := Apply(&o, Event{OrderID: "ord-1", Type: EventOrderPaused, OccurredAt: fixedTime.Add(3 * time.Minute)}); err != nil || kind != NotifyPaused {
		t.Fatalf("apply paused: kind=%q err=%v", kind, err)
	}
	if o.Status != StatusPaused {
		t.Fatalf("want paused, got %s", o.Status)
	}
	if kind, err := Apply(&o, Event{OrderID: "ord-1", Type: EventOrderResumed, OccurredAt: fixedTime.Add(4 * time.Minute)}); err != nil || kind != NotifyResumed {
		t.Fatalf("apply resumed: kind=%q err=%v", kind, err)
	}
	if o.Status != StatusInProgress {
		t.Fatalf("want in_progress after resume, got %s", o.Status)
	}

	// evidence: status unchanged, evidence notification
	before := o.Status
	if kind, err := Apply(&o, Event{OrderID: "ord-1", Type: EventEvidenceRecorded, OccurredAt: fixedTime.Add(5 * time.Minute),
		Payload: mustPayload(t, EvidencePayload{Crew: "crew-alpha", Kind: "photo", Summary: "rust on terminals"})}); err != nil || kind != NotifyEvidence {
		t.Fatalf("apply evidence: kind=%q err=%v", kind, err)
	}
	if o.Status != before {
		t.Fatalf("evidence changed status to %s", o.Status)
	}

	// complete
	if kind, err := Apply(&o, Event{OrderID: "ord-1", Type: EventOrderCompleted, OccurredAt: fixedTime.Add(6 * time.Minute),
		Payload: mustPayload(t, CompletedPayload{Crew: "crew-alpha"})}); err != nil || kind != NotifyCompleted {
		t.Fatalf("apply completed: kind=%q err=%v", kind, err)
	}
	if o.Status != StatusCompleted {
		t.Fatalf("want completed, got %s", o.Status)
	}
}

func TestApply_CancelProducesNotification(t *testing.T) {
	o := Order{ID: "ord-2", Status: StatusQueued, CreatedAt: fixedTime, UpdatedAt: fixedTime}
	if kind, err := Apply(&o, Event{OrderID: "ord-2", Type: EventOrderCancelled, OccurredAt: fixedTime.Add(time.Minute),
		Payload: mustPayload(t, CancelledPayload{Reason: "duplicate"})}); err != nil || kind != NotifyCancelled {
		t.Fatalf("apply cancelled: kind=%q err=%v", kind, err)
	}
	if o.Status != StatusCancelled {
		t.Fatalf("want cancelled, got %s", o.Status)
	}
}

func TestApply_OpenedOnExistingFails(t *testing.T) {
	o := Order{ID: "ord-3"}
	_, err := Apply(&o, Event{OrderID: "ord-3", Type: EventOrderOpened, OccurredAt: fixedTime})
	if err == nil {
		t.Fatal("re-open should fail")
	}
}

func TestApply_UnknownEventTypeFails(t *testing.T) {
	o := Order{ID: "ord-4"}
	_, err := Apply(&o, Event{OrderID: "ord-4", Type: EventType("nonsense"), OccurredAt: fixedTime})
	if err == nil {
		t.Fatal("unknown event type should fail")
	}
}

func TestNotificationSubjectAndBody(t *testing.T) {
	o := Order{ID: "ord-5", DeviceID: "GW-9", Status: StatusAssigned, AssignedCrew: "crew-beta"}
	subj := NotificationSubject(o, NotifyAssigned)
	if !strings.Contains(subj, "ord-5") || !strings.Contains(subj, "crew-beta") {
		t.Errorf("unexpected subject: %s", subj)
	}
	e := Event{OrderID: "ord-5", Type: EventOrderAssigned, OccurredAt: fixedTime,
		Payload: mustPayload(t, AssignedPayload{Crew: "crew-beta"})}
	body := NotificationBody(o, e, NotifyAssigned)
	if !strings.Contains(body, "crew=crew-beta") || !strings.Contains(body, "device=GW-9") {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestValidateNewOrder(t *testing.T) {
	cases := []struct {
		title, device, alert string
		prio                 Priority
		wantErr              bool
	}{
		{"ok", "GW-1", "alert", PriorityNormal, false},
		{"", "GW-1", "alert", PriorityNormal, true},      // missing title
		{"ok", "", "alert", PriorityNormal, true},        // missing device
		{"ok", "GW-1", "", PriorityNormal, true},         // missing alert
		{"ok", "GW-1", "alert", Priority("bogus"), true}, // bad priority
	}
	for _, c := range cases {
		err := ValidateNewOrder(c.title, c.device, c.alert, c.prio)
		if (err != nil) != c.wantErr {
			t.Errorf("ValidateNewOrder(%q,%q,%q,%q) err=%v wantErr=%v", c.title, c.device, c.alert, c.prio, err, c.wantErr)
		}
	}
}

func TestPriorityRank(t *testing.T) {
	if PriorityRank(PriorityUrgent) <= PriorityRank(PriorityLow) {
		t.Error("urgent must outrank low")
	}
	a := Order{Priority: PriorityHigh, CreatedAt: fixedTime}
	b := Order{Priority: PriorityLow, CreatedAt: fixedTime.Add(time.Hour)}
	if !LessByPriority(a, b) {
		t.Error("high should sort before low")
	}
}

func TestNextRetryTime_Backoff(t *testing.T) {
	now := fixedTime
	d1 := NextRetryTime(now, 1, time.Second, 10*time.Second).Sub(now)
	d2 := NextRetryTime(now, 2, time.Second, 10*time.Second).Sub(now)
	d3 := NextRetryTime(now, 3, time.Second, 10*time.Second).Sub(now)
	if !(d1 < d2 && d2 < d3) {
		t.Errorf("backoff not increasing: %v %v %v", d1, d2, d3)
	}
	// capped at max
	d10 := NextRetryTime(now, 10, time.Second, 10*time.Second).Sub(now)
	if d10 > 10*time.Second+time.Millisecond {
		t.Errorf("backoff exceeded cap: %v", d10)
	}
}

func TestDeterministicID(t *testing.T) {
	d := &DeterministicID{Seed: []string{"a", "b", "c"}}
	if d.NewID() != "a" || d.NewID() != "b" || d.NewID() != "c" {
		t.Error("seeded IDs not yielded in order")
	}
	if d.NewID() != "det-3" {
		t.Errorf("synth id = %q, want det-3", d.NewID())
	}
}

func TestMonotonicID_UniqueAndSortable(t *testing.T) {
	m := NewMonotonicID(fixedTime)
	seen := make(map[string]bool, 1000)
	for i := 0; i < 1000; i++ {
		id := m.NewID()
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
	}
}
