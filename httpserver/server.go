// Package httpserver exposes the SignalForge HTTP API. It maps REST routes to
// the workflow service and recovery layer, emits structured JSON responses,
// and wires graceful shutdown into the server lifecycle.
//
// Routes:
//
//	POST   /api/orders                      open an order
//	GET    /api/orders                      list orders (?status=...)
//	GET    /api/orders/{id}                 get one order
//	POST   /api/orders/{id}/assign          assign a crew
//	POST   /api/orders/{id}/start           start work
//	POST   /api/orders/{id}/pause           pause work
//	POST   /api/orders/{id}/resume          resume work
//	POST   /api/orders/{id}/complete        complete work
//	POST   /api/orders/{id}/cancel          cancel work
//	POST   /api/orders/{id}/evidence        record evidence
//	GET    /api/orders/{id}/audit           journal for an order
//	GET    /api/orders/{id}/notifications   notifications for an order
//	POST   /api/notifications/drain         drain the notification queue once
//	GET    /api/recovery                    recovery snapshot
//	GET    /api/health                     liveness
package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"signalforge/domain"
	"signalforge/notification"
	"signalforge/recovery"
	"signalforge/store"
	"signalforge/workflow"
)

// Server is the HTTP API surface. Construct with New.
type Server struct {
	svc        *workflow.Service
	dispatcher *notification.Dispatcher
	store      *store.Store
	mux        *http.ServeMux
	http       *http.Server
}

// Config tunes the HTTP server.
type Config struct {
	Addr            string // listen address, e.g. ":8080"
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

// New constructs a Server wired to the given service, dispatcher, and store.
func New(svc *workflow.Service, dispatcher *notification.Dispatcher, st *store.Store, cfg Config) *Server {
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 15 * time.Second
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	s := &Server{svc: svc, dispatcher: dispatcher, store: st}
	s.mux = s.routes()
	s.http = &http.Server{
		Addr:         cfg.Addr,
		Handler:      s.mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	return s
}

// ListenAndServe starts the HTTP server. It blocks until the server stops.
func (s *Server) ListenAndServe() error {
	return s.http.ListenAndServe()
}

// Shutdown gracefully stops the server, draining in-flight requests.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.http.Shutdown(ctx)
}

// Addr returns the actual listen address (useful when Addr was ":0").
func (s *Server) Addr() string {
	return s.http.Addr
}

// routes builds the mux. Split out so tests can mount the same handler on
// httptest.NewServer.
func (s *Server) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("GET /api/recovery", s.handleRecovery)
	mux.HandleFunc("POST /api/orders", s.handleOpen)
	mux.HandleFunc("GET /api/orders", s.handleList)
	mux.HandleFunc("GET /api/orders/{id}", s.handleGet)
	mux.HandleFunc("POST /api/orders/{id}/assign", s.handleAssign)
	mux.HandleFunc("POST /api/orders/{id}/start", s.handleStart)
	mux.HandleFunc("POST /api/orders/{id}/pause", s.handlePause)
	mux.HandleFunc("POST /api/orders/{id}/resume", s.handleResume)
	mux.HandleFunc("POST /api/orders/{id}/complete", s.handleComplete)
	mux.HandleFunc("POST /api/orders/{id}/cancel", s.handleCancel)
	mux.HandleFunc("POST /api/orders/{id}/evidence", s.handleEvidence)
	mux.HandleFunc("GET /api/orders/{id}/audit", s.handleAudit)
	mux.HandleFunc("GET /api/orders/{id}/notifications", s.handleOrderNotifications)
	mux.HandleFunc("POST /api/notifications/drain", s.handleDrain)
	return mux
}

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if v == nil {
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

// errResponse maps a service error to an HTTP status and writes it.
func errResponse(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, nil)
		return
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, errorBody{"not_found", err.Error()})
	case isValidation(err):
		writeJSON(w, http.StatusBadRequest, errorBody{"validation", err.Error()})
	case errors.Is(err, context.Canceled):
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"cancelled", err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, errorBody{"internal", err.Error()})
	}
}

// isValidation reports whether err is a domain/workflow validation error
// (prefixed "domain:" or "workflow:"). These map to 400.
func isValidation(err error) bool {
	msg := err.Error()
	return strings.HasPrefix(msg, "domain:") || strings.HasPrefix(msg, "workflow:")
}

type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// ---- handlers ----

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	pending, _ := s.store.PendingCount(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                "ok",
		"pending_notifications": pending,
		"time":                  s.svc.Clock().Now().Format(time.RFC3339Nano),
	})
}

func (s *Server) handleRecovery(w http.ResponseWriter, r *http.Request) {
	snap, err := recovery.Recover(r.Context(), s.store)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type openRequest struct {
	Title    string          `json:"title"`
	DeviceID string          `json:"device_id"`
	Alert    string          `json:"alert"`
	Priority domain.Priority `json:"priority"`
}

func (s *Server) handleOpen(w http.ResponseWriter, r *http.Request) {
	var req openRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{"bad_json", err.Error()})
		return
	}
	if req.Priority == "" {
		req.Priority = domain.PriorityNormal
	}
	o, err := s.svc.Open(r.Context(), req.Title, req.DeviceID, req.Alert, req.Priority)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, o)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	status := domain.Status(r.URL.Query().Get("status"))
	orders, err := s.svc.List(r.Context(), status)
	if err != nil {
		errResponse(w, err)
		return
	}
	if orders == nil {
		orders = []domain.Order{}
	}
	writeJSON(w, http.StatusOK, orders)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	o, err := s.svc.Get(r.Context(), id)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

type assignRequest struct {
	Crew string `json:"crew"`
}

func (s *Server) handleAssign(w http.ResponseWriter, r *http.Request) {
	var req assignRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{"bad_json", err.Error()})
		return
	}
	o, err := s.svc.Assign(r.Context(), r.PathValue("id"), req.Crew)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Start(r.Context(), r.PathValue("id"))
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Pause(r.Context(), r.PathValue("id"))
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Resume(r.Context(), r.PathValue("id"))
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

type completeRequest struct {
	Crew string `json:"crew"`
}

func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	var req completeRequest
	_ = decodeJSON(r, &req)
	o, err := s.svc.Complete(r.Context(), r.PathValue("id"), req.Crew)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

type cancelRequest struct {
	Reason string `json:"reason"`
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	var req cancelRequest
	_ = decodeJSON(r, &req)
	o, err := s.svc.Cancel(r.Context(), r.PathValue("id"), req.Reason)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

type evidenceRequest struct {
	Crew    string `json:"crew"`
	Kind    string `json:"kind"`
	Summary string `json:"summary"`
	Detail  string `json:"detail"`
}

func (s *Server) handleEvidence(w http.ResponseWriter, r *http.Request) {
	var req evidenceRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{"bad_json", err.Error()})
		return
	}
	o, err := s.svc.RecordEvidence(r.Context(), r.PathValue("id"), req.Crew, req.Kind, req.Summary, req.Detail)
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	events, err := s.svc.AuditTrail(r.Context(), r.PathValue("id"))
	if err != nil {
		errResponse(w, err)
		return
	}
	out := make([]domain.EventSummary, 0, len(events))
	for _, e := range events {
		out = append(out, domain.Summarize(e))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleOrderNotifications(w http.ResponseWriter, r *http.Request) {
	notifications, err := s.svc.Notifications(r.Context(), r.PathValue("id"))
	if err != nil {
		errResponse(w, err)
		return
	}
	if notifications == nil {
		notifications = []domain.Notification{}
	}
	writeJSON(w, http.StatusOK, notifications)
}

type drainResponse struct {
	Processed int `json:"processed"`
	Delivered int `json:"delivered"`
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	processed, delivered, err := s.dispatcher.DrainOnce(r.Context())
	if err != nil {
		errResponse(w, err)
		return
	}
	writeJSON(w, http.StatusOK, drainResponse{Processed: processed, Delivered: delivered})
}

// decodeJSON decodes the request body into v. An empty body is allowed and
// yields the zero value (for bodyless POST handlers).
func decodeJSON(r *http.Request, v any) error {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}
	if len(body) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("decode body: %w", err)
	}
	return nil
}
