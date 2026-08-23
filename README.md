# SignalForge Maintenance Dispatch

SignalForge is a Go service for coordinating maintenance work on distributed
industrial telemetry gateways. Dispatch coordinators open work orders from
device alerts, assign field crews, move orders through a controlled lifecycle,
and record field evidence. The service persists orders and an append-only
domain event journal in SQLite, rebuilds its in-memory projection after
restart, emits durable downstream notifications with retry, and exposes an HTTP
API plus a repeatable CLI smoke workflow.

The baseline is built with **no external services and no CGO**: SQLite runs
in-process via the pure-Go [`modernc.org/sqlite`](https://pkg.go.dev/modernc.org/sqlite)
driver, so the same binary compiles and runs on Linux amd64/arm64 (and elsewhere)
without a C toolchain.

## Architecture

```
                    ┌───────────────┐
   HTTP request  ──▶ │  httpserver   │
                    └──────┬────────┘
                           │
                    ┌──────▼────────┐    ┌──────────────┐
                    │   workflow    │──▶ │   domain     │  (commands, events, status rules)
                    │  (service)    │    └──────────────┘
                    └──────┬────────┘
                           │ AppendAndProject (one tx)
                    ┌──────▼────────┐
                    │    store       │  SQLite: orders + events + notifications
                    └──────┬────────┘
              ┌────────────┼─────────────┐
        ┌─────▼─────┐  ┌───▼────┐  ┌────▼─────┐
        │ recovery  │  │ notif. │  │ command  │
        │ (replay)  │  │ disp.  │  │  (CLI)   │
        └───────────┘  └────────┘  └──────────┘
```

Packages (no generated/placeholder code):

| Package | Responsibility |
|---|---|
| `domain` | Work-order lifecycle, status-transition rules, event payloads, projection applier, deterministic IDs & clock. Pure, I/O-free. |
| `store` | SQLite persistence: schema migration, append-only event journal, current-order projection, durable notification queue. The `AppendAndProject` transaction keeps all three consistent. |
| `workflow` | Application/command layer: validates transitions, prepares projections, delegates to the store. The single entry point for the API and CLI. |
| `notification` | Delivery pipeline: polls the queue for due notifications, delivers through a pluggable `Sink`, records retry/dead-letter with exponential backoff. |
| `recovery` | Startup reconciliation: replays the journal, cross-checks the projection, reports pending-notification backlog. |
| `httpserver` | REST API + graceful shutdown. |
| `app` | Composition root: wires store + workflow + dispatcher + recovery into a `Runtime`. |
| `command` | CLI subcommands (`serve`, `smoke`). |

## Work-order lifecycle

```
queued ─▶ assigned ─▶ in_progress ◀──▶ paused
   │         │           │                 │
   │         │           └──▶ completed   │
   └─────────┴───────────┴────────────────┴──▶ cancelled
```

`in_progress` and `paused` may alternate any number of times before the order
reaches `completed` or `cancelled` (both terminal). `ValidateTransition`
encodes the full rule set; every command goes through it. Each transition
appends exactly one event to the journal, updates the current-order projection,
and—when the event implies a notification—enqueues a durable message, all in
one transaction.

## Getting started

```bash
# build
go build ./...

# run the HTTP server (default :8080, default db signalforge.db)
go run . serve

# run the end-to-end smoke (in-memory)
go run . smoke

# run the smoke against a file db to verify persistence + restart recovery
go run . smoke -db /tmp/sf-smoke.db

# tests + vet
go test ./...
go vet ./...
```

## HTTP API

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/orders` | Open an order `{title, device_id, alert, priority}` |
| `GET` | `/api/orders` | List orders; filter `?status=queued\|assigned\|in_progress\|paused\|completed\|cancelled` |
| `GET` | `/api/orders/{id}` | Get one order |
| `POST` | `/api/orders/{id}/assign` | Assign `{crew}` |
| `POST` | `/api/orders/{id}/start` | Start work |
| `POST` | `/api/orders/{id}/pause` | Pause work |
| `POST` | `/api/orders/{id}/resume` | Resume work |
| `POST` | `/api/orders/{id}/complete` | Complete work `{crew}` |
| `POST` | `/api/orders/{id}/cancel` | Cancel work `{reason}` |
| `POST` | `/api/orders/{id}/evidence` | Record evidence `{crew, kind, summary, detail}` |
| `GET` | `/api/orders/{id}/audit` | Journal (event audit trail) for an order |
| `GET` | `/api/orders/{id}/notifications` | Notifications derived from an order |
| `POST` | `/api/notifications/drain` | Drain the notification queue once |
| `GET` | `/api/recovery` | Recovery snapshot (journal/projection/queue reconciliation) |
| `GET` | `/api/health` | Liveness |

Validation errors map to `400 Bad Request`; unknown orders map to `404 Not Found`.

### Example

```bash
go run . serve &  # or in another terminal
o=$(curl -s -XPOST localhost:8080/api/orders -d \
  '{"title":"GW-7 telemetry loss","device_id":"GW-7","alert":"telemetry_stream_down","priority":"high"}' \
  | jq -r .id)
curl -s -XPOST localhost:8080/api/orders/$o/assign   -d '{"crew":"crew-alpha"}'
curl -s -XPOST localhost:8080/api/orders/$o/start
curl -s -XPOST localhost:8080/api/orders/$o/complete  -d '{"crew":"crew-alpha"}'
curl -s localhost:8080/api/orders/$o/audit
curl -s -XPOST localhost:8080/api/notifications/drain
```

## Configuration

Defaults are production-sensible; override via flags:

| Flag | Command | Default | Notes |
|---|---|---|---|
| `-db PATH` | both | `:memory:` (smoke) / `signalforge.db` (serve) | SQLite path; `:memory:` for ephemeral |
| `-addr ADDR` | serve | `127.0.0.1:8080` | HTTP listen address |

Notification retry/backoff (`notification.Config`) and dispatcher interval
(`app.Config.DispatcherInterval`) are programmable; the `serve` command uses
sensible defaults (base 100ms, cap 5s, max 5 attempts, 250ms poll).

## Persistence & recovery

- **Append-only journal** (`events` table): each command appends exactly one
  event with a monotonic sequence. Events are never modified.
- **Current-order projection** (`orders` table): the read model served by the
  API. Updated in the same transaction as the originating event.
- **Notification queue** (`notifications` table): durable, with
  `pending`/`delivered`/`dead` states, attempt count, and `next_retry_at`.
- **Recovery** (`GET /api/recovery` / startup): replays the whole journal into
  an in-memory projection to cross-check the persisted read model and reports the
  pending-notification backlog so the dispatcher can resume draining.

On restart the projection and queue are already on disk; recovery is a
read-only reconciliation, not a rebuild-from-scratch.

## Testing

`go test ./...` covers:

- **State transitions** — legal happy path, cancellation from every
  non-terminal state, illegal steps, and no-op rejection (`domain`).
- **Persistence & recovery** — journal sequence order, projection round-trips,
  reopen-after-close, and restart reconciliation (`store`, `recovery`).
- **Notification retry** — successful delivery, transient-then-success, and
  dead-lettering at the attempt ceiling (`notification`, `store`).
- **HTTP & CLI main flows** — the full open→…→complete lifecycle, illegal
  transition → 400, list/filter, audit trail, notification drain, health, and
  recovery endpoints (`httpserver`); the CLI `smoke` exercises the real service
  end-to-end including persistence reopen.

Run with `go test -count=2 ./...` to flush flakes.

## Build & platform

- `go 1.23.0` (pinned in `go.mod`; no toolchain auto-download).
- Pure-Go SQLite → no CGO. Verified to cross-compile and vet-clean on
  `linux/amd64` and `linux/arm64`:

```bash
GOOS=linux GOARCH=amd64 go build .
GOOS=linux GOARCH=arm64 go build .
```

## Project layout

```
.
├── main.go                 # entry: dispatches to command.Run
├── go.mod / go.sum         # module signalforge, go 1.23.0, modernc.org/sqlite
├── PROJECT.md              # spec
├── README.md               # this file
├── domain/                 # lifecycle, events, payloads, projection, ids/clock
│   ├── domain.go
│   ├── payloads.go
│   └── order.go
├── store/                  # SQLite: store, events, orders, notifications, tx, adapter
├── workflow/               # command service
├── notification/           # dispatcher + sinks
├── recovery/               # replay + reconcile
├── httpserver/             # REST API
├── app/                    # composition root, logging, smoke
└── command/                # CLI (serve, smoke)
```
