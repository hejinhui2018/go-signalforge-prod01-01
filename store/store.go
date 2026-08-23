// Package store provides the SQLite-backed persistence for SignalForge: the
// append-only event journal, the current-order projection snapshot, and the
// durable notification queue. The store is the only package that touches SQL;
// everything above it works with domain types.
//
// The store is safe for concurrent use by a single process: it guards the
// connection with a mutex and wraps every multi-statement logical operation in
// a transaction. It is not designed for multi-process access.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	_ "modernc.org/sqlite" // pure-Go SQLite driver; no CGO required
)

// SchemaVersion is the migration version embedded in this build. The schema
// migrations table tracks the applied version so future versions can evolve the
// schema without a destructive recreate.
const SchemaVersion = 1

// Store is the persistence layer. It owns a single *sql.DB (SQLite is fine with
// one connection when serialized) and a mutex that serializes write paths.
type Store struct {
	db *sql.DB
	mu sync.Mutex
}

// Open opens (or creates) the SQLite database at path and brings its schema up
// to SchemaVersion. Use ":memory:" for an ephemeral in-process database (used
// by tests and the CLI smoke run).
func Open(ctx context.Context, path string) (*Store, error) {
	// The SQLite shared cache + busy timeout keeps concurrent writers from
	// erroring on lock contention within the process.
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	// Limit to one writer connection to avoid SQLite "database is locked"
	// errors; reads can use the pool, but a single conn keeps things simple
	// and matches our serialized write model.
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: ping %s: %w", path, err)
	}
	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close releases the database handle.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// DB exposes the underlying *sql.DB for callers (recovery) that need to run
// read transactions outside the store's own helpers. Callers must not mutate
// schema through it.
func (s *Store) DB() *sql.DB { return s.db }

// migrate applies any pending schema migrations. It is idempotent.
func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, schemaMigrationsTable); err != nil {
		return fmt.Errorf("store: create migrations table: %w", err)
	}
	var applied int
	row := s.db.QueryRowContext(ctx, "SELECT version FROM schema_migrations WHERE version = ?", SchemaVersion)
	switch err := row.Scan(&applied); err {
	case nil:
		// Already at this version.
		return nil
	case sql.ErrNoRows:
		// Apply the schema.
	default:
		return fmt.Errorf("store: read migrations: %w", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin migrate tx: %w", err)
	}
	if _, err := tx.ExecContext(ctx, schemaV1); err != nil {
		tx.Rollback()
		return fmt.Errorf("store: apply schema v1: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO schema_migrations (version, applied_at) VALUES (?, current_timestamp)", SchemaVersion); err != nil {
		tx.Rollback()
		return fmt.Errorf("store: record migration: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit migrate: %w", err)
	}
	return nil
}

const schemaMigrationsTable = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);
`

// schemaV1 is the initial schema. Tables:
//   - orders: the current-order projection (the read model).
//   - events: the append-only journal; events.rowid order equals insert order
//     but the Sequence column is the authoritative monotonic id.
//   - notifications: the durable outbound queue.
//
// Timestamps are stored as RFC3339 strings (UTC) so they sort lexically and
// survive round-trips through JSON without sub-second ambiguity.
const schemaV1 = `
CREATE TABLE IF NOT EXISTS orders (
	id            TEXT PRIMARY KEY,
	title         TEXT NOT NULL,
	device_id     TEXT NOT NULL,
	alert         TEXT NOT NULL,
	priority      TEXT NOT NULL,
	status        TEXT NOT NULL,
	assigned_crew TEXT NOT NULL DEFAULT '',
	updated_at    TEXT NOT NULL,
	created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
	sequence    INTEGER PRIMARY KEY AUTOINCREMENT,
	order_id    TEXT NOT NULL,
	type        TEXT NOT NULL,
	occurred_at TEXT NOT NULL,
	payload     BLOB,
	FOREIGN KEY (order_id) REFERENCES orders(id)
);
CREATE INDEX IF NOT EXISTS idx_events_order ON events(order_id, sequence);

CREATE TABLE IF NOT EXISTS notifications (
	id            TEXT PRIMARY KEY,
	order_id      TEXT NOT NULL,
	kind          TEXT NOT NULL,
	subject       TEXT NOT NULL,
	body          TEXT NOT NULL,
	status        TEXT NOT NULL,
	attempts      INTEGER NOT NULL DEFAULT 0,
	next_retry_at TEXT NOT NULL,
	created_at    TEXT NOT NULL,
	delivered_at  TEXT,
	FOREIGN KEY (order_id) REFERENCES orders(id)
);
CREATE INDEX IF NOT EXISTS idx_notif_status ON notifications(status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_notif_order ON notifications(order_id);
`

// ErrNotFound is returned by getters when no row matches the query.
var ErrNotFound = errors.New("store: not found")
