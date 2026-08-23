# SignalForge Maintenance Dispatch

SignalForge is a Go service for coordinating maintenance work on distributed industrial telemetry gateways. Dispatch coordinators create work orders from device alerts, assign field crews, move orders through a controlled lifecycle, and record evidence from the field. The service persists orders and append-only domain events in SQLite, rebuilds in-memory projections after restart, emits downstream notifications, and exposes an HTTP API plus a command-line smoke workflow.

## Actors and workflow

- Dispatch coordinators open, prioritize, assign, pause, resume, and close work orders.
- Field crews claim assigned work, upload inspection evidence, and report completion.
- Reliability supervisors review audit history and replay projections after recovery.
- Notification consumers receive durable outbound messages for assignment, pause/resume, evidence, and completion events.

Each order transitions from `queued` through `assigned`, `in_progress`, `paused`, `in_progress`, and `completed` or `cancelled`. Every transition is validated, written to the event journal, applied to the current-order projection, and queued for downstream delivery. Restart recovery replays the journal and reconciles pending notifications without losing business state.

## Non-functional baseline

The repository must provide a runnable HTTP server, CLI smoke command, SQLite persistence without external services, structured logging, deterministic identifiers, graceful shutdown, and meaningful unit/integration tests. Production code is organized into domain, store, workflow, notification, recovery, HTTP, and command packages with no generated or placeholder files.

