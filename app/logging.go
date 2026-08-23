package app

import (
	"fmt"
	"sync"
	"time"

	"signalforge/workflow"
)

// logging.go provides the structured logger used by the runtime. It is a
// minimal, dependency-free slog-style logger writing JSON-ish lines to an
// io.Writer, sufficient for the baseline and trivially swappable.

// Logger is a structured logger implementing workflow.Logger. It is safe for
// concurrent use.
type Logger struct {
	mu  sync.Mutex
	out func(line string)
}

// NewLogger returns a Logger that writes each entry via out.
func NewLogger(out func(string)) *Logger {
	if out == nil {
		out = func(string) {}
	}
	return &Logger{out: out}
}

// Info logs an informational entry.
func (l *Logger) Info(msg string, fields ...workflow.Field) {
	l.write("info", msg, fields)
}

// Error logs an error entry.
func (l *Logger) Error(msg string, fields ...workflow.Field) {
	l.write("error", msg, fields)
}

func (l *Logger) write(level, msg string, fields []workflow.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Compact "level msg k=v k=v" line: human and machine readable, no
	// external dependency.
	line := fmt.Sprintf("time=%s level=%s msg=%q", time.Now().UTC().Format(time.RFC3339Nano), level, msg)
	for _, f := range fields {
		line += fmt.Sprintf(" %s=%v", f.Key, f.Val)
	}
	l.out(line)
}
