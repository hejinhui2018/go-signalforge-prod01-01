package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"signalforge/domain"
	"signalforge/notification"
	"signalforge/store"
	"signalforge/workflow"
)

func newTestServer(t *testing.T) (*Server, *store.Store, *workflow.Service, *notification.Dispatcher, *notification.RecordSink) {
	t.Helper()
	ctx := context.Background()
	st, _ := store.Open(ctx, ":memory:")
	t.Cleanup(func() { st.Close() })
	clock := domain.SystemClock{}
	svc := workflow.NewService(st, domain.NewMonotonicID(clock.Now()), clock, nil)
	sink := &notification.RecordSink{}
	d := notification.NewDispatcher(st, sink, clock, notification.Config{RetryBase: time.Millisecond, RetryMax: 10 * time.Millisecond}, nil)
	srv := New(svc, d, st, Config{Addr: ":0"})
	return srv, st, svc, d, sink
}

func do(t *testing.T, mux *http.ServeMux, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body != nil {
		buf, _ := json.Marshal(body)
		r = httptest.NewRequest(method, path, bytes.NewReader(buf))
		r.Header.Set("Content-Type", "application/json")
	} else {
		r = httptest.NewRequest(method, path, nil)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

func TestHTTP_OpenAssignStartCompleteFlow(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)

	// open
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{
		Title: "GW-1 battery", DeviceID: "GW-1", Alert: "battery_low", Priority: domain.PriorityHigh,
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("open: %d %s", w.Code, w.Body.String())
	}
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)
	if o.ID == "" || o.Status != domain.StatusQueued {
		t.Fatalf("open body wrong: %s", w.Body.String())
	}

	// assign
	w = do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/assign", assignRequest{Crew: "crew-alpha"})
	if w.Code != http.StatusOK {
		t.Fatalf("assign: %d %s", w.Code, w.Body.String())
	}
	// start
	w = do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/start", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	// complete
	w = do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/complete", completeRequest{Crew: "crew-alpha"})
	if w.Code != http.StatusOK {
		t.Fatalf("complete: %d %s", w.Code, w.Body.String())
	}
	var done domain.Order
	json.Unmarshal(w.Body.Bytes(), &done)
	if done.Status != domain.StatusCompleted {
		t.Errorf("want completed, got %s", done.Status)
	}
}

func TestHTTP_IllegalTransitionReturns400(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)

	// start without assign -> illegal transition -> 400
	w = do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/start", nil)
	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400 illegal transition, got %d %s", w.Code, w.Body.String())
	}
}

func TestHTTP_ValidationReturns400(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400 validation, got %d", w.Code)
	}
}

func TestHTTP_GetNotFoundReturns404(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	w := do(t, srv.mux, "GET", "/api/orders/nope", nil)
	if w.Code != http.StatusNotFound {
		t.Errorf("want 404, got %d", w.Code)
	}
}

func TestHTTP_ListAndFilter(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t1", DeviceID: "GW-1", Alert: "a", Priority: domain.PriorityNormal})
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t2", DeviceID: "GW-2", Alert: "a", Priority: domain.PriorityHigh})
	var o2 domain.Order
	json.Unmarshal(w.Body.Bytes(), &o2)
	do(t, srv.mux, "POST", "/api/orders/"+o2.ID+"/cancel", cancelRequest{Reason: "x"})

	// list all
	w = do(t, srv.mux, "GET", "/api/orders", nil)
	var all []domain.Order
	json.Unmarshal(w.Body.Bytes(), &all)
	if len(all) != 2 {
		t.Errorf("want 2, got %d", len(all))
	}
	// list cancelled only
	w = do(t, srv.mux, "GET", "/api/orders?status=cancelled", nil)
	var cancelled []domain.Order
	json.Unmarshal(w.Body.Bytes(), &cancelled)
	if len(cancelled) != 1 {
		t.Errorf("want 1 cancelled, got %d", len(cancelled))
	}
}

func TestHTTP_AuditTrail(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)
	do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/assign", assignRequest{Crew: "c"})

	w = do(t, srv.mux, "GET", "/api/orders/"+o.ID+"/audit", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("audit: %d", w.Code)
	}
	var events []domain.EventSummary
	json.Unmarshal(w.Body.Bytes(), &events)
	if len(events) != 2 {
		t.Errorf("want 2 events, got %d", len(events))
	}
	if events[0].Type != domain.EventOrderOpened {
		t.Errorf("first event = %s, want opened", events[0].Type)
	}
}

func TestHTTP_NotificationsEndpointAndDrain(t *testing.T) {
	srv, _, _, d, sink := newTestServer(t)
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)
	do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/assign", assignRequest{Crew: "c"})

	// notification should exist
	w = do(t, srv.mux, "GET", "/api/orders/"+o.ID+"/notifications", nil)
	var ns []domain.Notification
	json.Unmarshal(w.Body.Bytes(), &ns)
	if len(ns) != 1 || ns[0].Kind != domain.NotifyAssigned {
		t.Errorf("notifications wrong: %+v", ns)
	}

	// drain
	w = do(t, srv.mux, "POST", "/api/notifications/drain", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("drain: %d", w.Code)
	}
	var dr struct {
		Processed int `json:"processed"`
		Delivered int `json:"delivered"`
	}
	json.Unmarshal(w.Body.Bytes(), &dr)
	if dr.Delivered != 1 {
		t.Errorf("want 1 delivered, got %d", dr.Delivered)
	}
	if len(sink.Delivered()) != 1 {
		t.Errorf("sink recorded %d deliveries", len(sink.Delivered()))
	}
	_ = d
}

func TestHTTP_HealthAndRecovery(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	// seed one order so recovery reports non-zero counts
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)

	w = do(t, srv.mux, "GET", "/api/health", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("health: %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "ok") {
		t.Errorf("health body: %s", w.Body.String())
	}
	w = do(t, srv.mux, "GET", "/api/recovery", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("recovery: %d", w.Code)
	}
	var snap map[string]any
	json.Unmarshal(w.Body.Bytes(), &snap)
	if snap["order_count"] == nil || snap["order_count"].(float64) != 1 {
		t.Errorf("recovery body: %s", w.Body.String())
	}
}

func TestHTTP_EvidenceRequiresInProgress(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	w := do(t, srv.mux, "POST", "/api/orders", openRequest{Title: "t", DeviceID: "GW", Alert: "a", Priority: domain.PriorityNormal})
	var o domain.Order
	json.Unmarshal(w.Body.Bytes(), &o)
	// evidence before start -> 400
	w = do(t, srv.mux, "POST", "/api/orders/"+o.ID+"/evidence", evidenceRequest{Crew: "c", Kind: "photo", Summary: "s"})
	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}
