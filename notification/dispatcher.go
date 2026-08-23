// Package notification implements the outbound delivery pipeline: a dispatcher
// that polls the durable queue for due notifications, delivers them through a
// pluggable Sink, and records the outcome (delivered / retry / dead-letter) back
// to the store with exponential backoff on failure.
//
// The dispatcher is the only component that mutates notification delivery
// state; everything else treats notifications as append-only records. This keeps
// the delivery retry story local and testable.
package notification

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"signalforge/domain"
)

// Sink is the delivery transport. Implementations deliver a notification and
// return nil on success or a (non-nil) error to trigger retry. The error is
// recorded; a sentinel ErrSinkDown signals permanent failure.
type Sink interface {
	Deliver(ctx context.Context, n domain.Notification) error
}

// SinkFunc adapts a function to the Sink interface.
type SinkFunc func(ctx context.Context, n domain.Notification) error

// Deliver calls f.
func (f SinkFunc) Deliver(ctx context.Context, n domain.Notification) error { return f(ctx, n) }

// ErrSinkDown is returned by a Sink to indicate the notification should be
// dead-lettered immediately rather than retried (e.g. invalid payload that no
// retry will fix). When a Sink returns a wrapped ErrSinkDown, the dispatcher
// marks the notification dead at the current attempt count.
var ErrSinkDown = errors.New("notification: sink permanently unavailable")

// Queue is the subset of the store the dispatcher needs. Keeping it narrow lets
// tests substitute a fake without dragging the whole store package.
type Queue interface {
	PendingNotifications(ctx context.Context, now time.Time, limit int) ([]domain.Notification, error)
	MarkDelivered(ctx context.Context, id string, at time.Time) error
	MarkRetry(ctx context.Context, id string, attempts int, next time.Time, max int) error
	PendingCount(ctx context.Context) (int, error)
}

// Config tunes the dispatcher's retry behavior.
type Config struct {
	// MaxAttempts is the delivery ceiling; after this many failures the
	// notification is dead-lettered. Defaults to domain.MaxNotificationAttempts.
	MaxAttempts int
	// RetryBase is the first backoff. Defaults to 100ms.
	RetryBase time.Duration
	// RetryMax is the backoff cap. Defaults to 5s.
	RetryMax time.Duration
	// BatchSize is the max notifications drained per tick. Defaults to 50.
	BatchSize int
}

// withDefaults returns cfg with zero fields replaced by production defaults.
func (c Config) withDefaults() Config {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = domain.MaxNotificationAttempts
	}
	if c.RetryBase <= 0 {
		c.RetryBase = 100 * time.Millisecond
	}
	if c.RetryMax <= 0 {
		c.RetryMax = 5 * time.Second
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 50
	}
	return c
}

// Dispatcher drains the notification queue. Run it with DispatchLoop for a
// background worker, or call DrainOnce for a single sweep (used by tests and
// the CLI smoke flow).
type Dispatcher struct {
	queue Queue
	sink  Sink
	clock domain.Clock
	cfg   Config
	log   func(msg string, fields ...any)
	mu    sync.Mutex
}

// NewDispatcher constructs a Dispatcher.
func NewDispatcher(queue Queue, sink Sink, clock domain.Clock, cfg Config, log func(string, ...any)) *Dispatcher {
	if clock == nil {
		clock = domain.SystemClock{}
	}
	if log == nil {
		log = func(string, ...any) {}
	}
	return &Dispatcher{
		queue: queue,
		sink:  sink,
		clock: clock,
		cfg:   cfg.withDefaults(),
		log:   log,
	}
}

// DrainOnce performs one sweep: it loads all due notifications and attempts to
// deliver each, recording the outcome. It returns the number of notifications
// processed and the number delivered.
//
// The whole sweep is serialized by d.mu. This is essential for correctness
// because PendingNotifications (the load) and MarkDelivered / MarkRetry (the
// outcome writes) are independent critical sections in the store; without
// serialization there is a window in which two concurrent sweeps each observe
// the same still-pending notification and both deliver it. That race is
// invisible when DrainOnce runs alone but surfaces whenever two drains overlap
// — exactly what happens during restart recovery (the backlog is non-empty, so
// the background DispatchLoop starts draining while an on-call dispatcher
// triggers a manual /api/notifications/drain), and during any manual catch-up
// that overlaps the background worker. The symptom is two identical downstream
// dispatch notifications for a single order operation. Holding d.mu across the
// load-deliver-mark sequence guarantees that a second sweep cannot load a row
// until the first has advanced its state, so each notification is delivered at
// most once per process.
func (d *Dispatcher) DrainOnce(ctx context.Context) (processed, delivered int, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.clock.Now()
	pending, err := d.queue.PendingNotifications(ctx, now, d.cfg.BatchSize)
	if err != nil {
		return 0, 0, fmt.Errorf("notification: load pending: %w", err)
	}
	for _, n := range pending {
		processed++
		if err := ctx.Err(); err != nil {
			return processed, delivered, err
		}
		deliverErr := d.sink.Deliver(ctx, n)
		if deliverErr == nil {
			if err := d.queue.MarkDelivered(ctx, n.ID, d.clock.Now()); err != nil {
				d.log("notification: mark delivered failed", "id", n.ID, "err", err)
			}
			delivered++
			continue
		}
		// Failure path: schedule retry or dead-letter.
		attempts := n.Attempts + 1
		if errors.Is(deliverErr, ErrSinkDown) || attempts >= d.cfg.MaxAttempts {
			next := time.Time{}
			if err := d.queue.MarkRetry(ctx, n.ID, attempts, next, d.cfg.MaxAttempts); err != nil {
				d.log("notification: dead-letter persist failed", "id", n.ID, "err", err)
			}
			d.log("notification: dead-lettered", "id", n.ID, "attempts", attempts, "err", deliverErr)
			continue
		}
		next := domain.NextRetryTime(d.clock.Now(), attempts, d.cfg.RetryBase, d.cfg.RetryMax)
		if err := d.queue.MarkRetry(ctx, n.ID, attempts, next, d.cfg.MaxAttempts); err != nil {
			d.log("notification: mark retry failed", "id", n.ID, "err", err)
		}
		d.log("notification: retry scheduled", "id", n.ID, "attempts", attempts, "next", next)
	}
	return processed, delivered, nil
}

// DispatchLoop runs DrainOnce on an interval until ctx is cancelled. It is the
// background worker started by the server.
func (d *Dispatcher) DispatchLoop(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, _, err := d.DrainOnce(ctx); err != nil {
			d.log("notification: drain error", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// PendingCount exposes the count of undelivered notifications.
func (d *Dispatcher) PendingCount(ctx context.Context) (int, error) {
	return d.queue.PendingCount(ctx)
}
