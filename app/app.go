// Package app is the composition root: it wires the store, workflow service,
// notification dispatcher, and recovery into a single runtime that the CLI and
// HTTP server both consume. Keeping composition here means main.go is a thin
// entry point that just parses flags and calls app.Run or app.Smoke.
package app

import (
	"context"
	"fmt"
	"time"

	"signalforge/domain"
	"signalforge/notification"
	"signalforge/recovery"
	"signalforge/store"
	"signalforge/workflow"
)

// Config is the full runtime configuration.
type Config struct {
	// DBPath is the SQLite database path. ":memory:" for ephemeral.
	DBPath string
	// DispatcherInterval is the background drain interval. <=0 disables the
	// background loop (drain is then manual via the HTTP /drain endpoint).
	DispatcherInterval time.Duration
	// NotificationCfg tunes retry/dead-letter behavior.
	NotificationCfg notification.Config
}

// DefaultConfig returns a sensible production-ish config.
func DefaultConfig(dbPath string) Config {
	return Config{
		DBPath:             dbPath,
		DispatcherInterval: 250 * time.Millisecond,
		NotificationCfg:    notification.Config{},
	}
}

// Runtime is the wired-up system. The CLI and HTTP server hold a *Runtime.
type Runtime struct {
	Store      *store.Store
	Service    *workflow.Service
	Dispatcher *notification.Dispatcher
	Sink       notification.Sink
	Config     Config
}

// New opens the store and wires everything together. The sink is pluggable;
// pass nil to use a logging sink. The returned Runtime must be Closed.
func New(ctx context.Context, cfg Config, ids domain.IDGenerator, clock domain.Clock, log workflow.Logger, sink notification.Sink) (*Runtime, error) {
	st, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return nil, err
	}
	svc := workflow.NewService(st, ids, clock, log)
	if sink == nil {
		sink = notification.LogSink{Logf: func(format string, args ...any) {
			if log != nil {
				log.Info(fmt.Sprintf(format, args...))
			}
		}}
	}
	dispatcher := notification.NewDispatcher(st, sink, clock, cfg.NotificationCfg, func(msg string, fields ...any) {
		if log != nil {
			fs := make([]workflow.Field, 0, len(fields)/2)
			for i := 0; i+1 < len(fields); i += 2 {
				fs = append(fs, workflow.F(fmt.Sprint(fields[i]), fields[i+1]))
			}
			log.Info(msg, fs...)
		}
	})
	rt := &Runtime{
		Store:      st,
		Service:    svc,
		Dispatcher: dispatcher,
		Sink:       sink,
		Config:     cfg,
	}
	return rt, nil
}

// Recover runs the recovery pass on startup and returns the snapshot. It does
// not mutate state; it reads and reconciles so the dispatcher can resume
// draining the (possibly non-empty) pending queue.
func (rt *Runtime) Recover(ctx context.Context) (recovery.Snapshot, error) {
	return recovery.Recover(ctx, rt.Store)
}

// Close releases the store.
func (rt *Runtime) Close() error {
	return rt.Store.Close()
}
