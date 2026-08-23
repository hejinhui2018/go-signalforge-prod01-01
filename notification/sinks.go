package notification

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"signalforge/domain"
)

// sinks.go provides a few production-grade Sink implementations: a logging
// sink (the default, since SignalForge has no real downstream system in this
// baseline), a recording sink for tests, and a faulting sink for retry tests.

// LogSink writes each notification's subject+body to a logger. It never fails,
// so notifications delivered through it always succeed. This is the baseline
// sink for the smoke run and the default for the HTTP server when no real
// consumer is configured.
type LogSink struct {
	Logf func(format string, args ...any)
}

// Deliver writes the notification to the logger.
func (l LogSink) Deliver(_ context.Context, n domain.Notification) error {
	if l.Logf != nil {
		l.Logf("DELIVER %s order=%s kind=%s subject=%s", n.ID, n.OrderID, n.Kind, n.Subject)
	}
	return nil
}

// RecordSink captures every delivery attempt. It is used by tests and by the
// CLI smoke flow to assert that notifications were produced. It is safe for
// concurrent use.
type RecordSink struct {
	mu        sync.Mutex
	delivered []domain.Notification
	failures  int
	// FailNext makes the next N deliveries fail with a transient error,
	// exercising retry behavior.
	FailNext int32
	// Permanent makes every delivery fail with ErrSinkDown (dead-letter).
	Permanent bool
}

// Deliver records the attempt and returns success, a transient failure (if
// FailNext > 0), or a permanent failure (if Permanent).
func (r *RecordSink) Deliver(_ context.Context, n domain.Notification) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Permanent {
		r.failures++
		return fmt.Errorf("%w: permanent consumer fault", ErrSinkDown)
	}
	if f := atomic.LoadInt32(&r.FailNext); f > 0 {
		atomic.AddInt32(&r.FailNext, -1)
		r.failures++
		return fmt.Errorf("transient consumer fault")
	}
	r.delivered = append(r.delivered, n)
	return nil
}

// Delivered returns a snapshot of the notifications successfully delivered.
func (r *RecordSink) Delivered() []domain.Notification {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]domain.Notification, len(r.delivered))
	copy(out, r.delivered)
	return out
}

// Failures returns the number of failed delivery attempts observed.
func (r *RecordSink) Failures() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failures
}

// Reset clears captured state. Useful between test cases.
func (r *RecordSink) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.delivered = nil
	r.failures = 0
	r.FailNext = 0
	r.Permanent = false
}

// ConsoleSink is a LogSink that writes to the package's standard logger.
// Provided for the CLI smoke path where structured logging is overkill.
func ConsoleSink() LogSink {
	return LogSink{Logf: func(format string, args ...any) {
		fmt.Printf(format+"\n", args...)
	}}
}

// SinkWithTimeout wraps a Sink and fails any delivery that exceeds the
// timeout. It models a slow consumer that the dispatcher should retry.
type SinkWithTimeout struct {
	Inner   Sink
	Timeout time.Duration
}

// Deliver delegates to Inner with a deadline.
func (s SinkWithTimeout) Deliver(ctx context.Context, n domain.Notification) error {
	if s.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.Timeout)
		defer cancel()
	}
	return s.Inner.Deliver(ctx, n)
}
