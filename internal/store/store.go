// Package store opens the SQLite database of the server and brings its schema up to date.
package store

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite" // the "sqlite" driver, pure Go
)

// migrations are applied in order; PRAGMA user_version holds how many have run.
// Never edit one that has shipped: append.
var migrations = []string{
	`CREATE TABLE users (
		id            INTEGER PRIMARY KEY,
		username      TEXT NOT NULL UNIQUE COLLATE NOCASE,
		password_hash TEXT NOT NULL,
		role          TEXT NOT NULL CHECK (role IN ('viewer', 'editor', 'admin')),
		disabled      INTEGER NOT NULL DEFAULT 0
	);
	CREATE TABLE sessions (
		id_hash    BLOB PRIMARY KEY, -- SHA-256 of the cookie, so a copy of the database signs nobody in
		user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
		expires_at INTEGER NOT NULL  -- unix seconds
	)`,
	// Append only: there is no API to change it, and the triggers stop a mistake in ours.
	// The username is copied, so an entry reads the same after the user changes.
	`CREATE TABLE audit_log (
		id       INTEGER PRIMARY KEY AUTOINCREMENT,
		at       INTEGER NOT NULL, -- unix milliseconds
		user_id  INTEGER,          -- NULL when nobody was signed in
		username TEXT NOT NULL,
		action   TEXT NOT NULL,
		target   TEXT NOT NULL,
		detail   TEXT NOT NULL     -- JSON; never a payload, only its hash and size
	);
	CREATE INDEX audit_log_at ON audit_log (at);
	CREATE TRIGGER audit_log_keep_update BEFORE UPDATE ON audit_log BEGIN SELECT RAISE(ABORT, 'the audit log is append only'); END;
	CREATE TRIGGER audit_log_keep_delete BEFORE DELETE ON audit_log BEGIN SELECT RAISE(ABORT, 'the audit log is append only'); END`,
	// Connections made in the UI. config is JSON; secret is that row's secrets, encrypted.
	`CREATE TABLE connections (
		name   TEXT PRIMARY KEY COLLATE NOCASE,
		config TEXT NOT NULL,
		secret BLOB NOT NULL
	)`,
	// Saved payloads, test flows and their history. A run keeps the names it had, and goes
	// when its flow does.
	`CREATE TABLE templates (
		id   INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL UNIQUE COLLATE NOCASE,
		body TEXT NOT NULL
	);
	CREATE TABLE flows (
		id   INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL UNIQUE COLLATE NOCASE,
		yaml TEXT NOT NULL
	);
	CREATE TABLE runs (
		id          TEXT PRIMARY KEY,
		flow_id     INTEGER NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
		user_id     INTEGER NOT NULL,
		username    TEXT NOT NULL,
		status      TEXT NOT NULL, -- running, passed, failed, cancelled or aborted
		started_at  INTEGER NOT NULL, -- unix milliseconds
		duration_ms INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX runs_flow ON runs (flow_id, started_at);
	CREATE TABLE run_steps (
		run_id     TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
		n          INTEGER NOT NULL,
		step_id    TEXT NOT NULL,
		kind       TEXT NOT NULL,
		conn       TEXT NOT NULL, -- to check the reader's rights when the step is shown
		status     TEXT NOT NULL, -- pending, passed, failed or skipped
		latency_us INTEGER NOT NULL DEFAULT 0,
		error      TEXT NOT NULL DEFAULT '',
		message    TEXT NOT NULL DEFAULT '', -- the received message as JSON, cut short
		PRIMARY KEY (run_id, n)
	)`,
	// What the team saved to watch again. start and filter are as the Add source form has them.
	`CREATE TABLE sources (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		connection TEXT NOT NULL COLLATE NOCASE,
		topic      TEXT NOT NULL,
		start      TEXT NOT NULL,
		filter     TEXT NOT NULL,
		UNIQUE (connection, topic)
	)`,
	// A workspace the team saved: its sources in column order, as JSON.
	`CREATE TABLE views (
		id      INTEGER PRIMARY KEY AUTOINCREMENT,
		name    TEXT NOT NULL COLLATE NOCASE UNIQUE,
		sources TEXT NOT NULL
	)`,
	// Uploaded .proto files, and which message type the payloads of a topic have.
	`CREATE TABLE protos (
		name   TEXT PRIMARY KEY,
		source TEXT NOT NULL
	);
	CREATE TABLE decoders (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		connection TEXT NOT NULL COLLATE NOCASE,
		pattern    TEXT NOT NULL,
		type       TEXT NOT NULL,
		nested     TEXT NOT NULL, -- JSON: bytes fields that hold another message
		UNIQUE (connection, pattern)
	)`,
}

// Text makes s storable: PostgreSQL takes neither NUL nor bytes that are not UTF-8, and
// an entry that holds what a stranger or a broker sent must not be lost for it.
func Text(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// Open opens dir/mqdock.db, creating both, readable by the owner only.
func Open(dir string) (*sql.DB, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	file, err := filepath.Abs(filepath.Join(dir, "mqdock.db"))
	if err != nil {
		return nil, err
	}
	// Create the file ourselves to set its mode; SQLite gives its journal files the same one.
	f, err := os.OpenFile(file, os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	dsn := url.URL{Scheme: "file", Path: file, RawQuery: url.Values{"_pragma": {
		"foreign_keys(1)", "busy_timeout(5000)", "journal_mode(WAL)",
	}}.Encode()}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	// shortcut: one connection, so no SQLITE_BUSY; never query while iterating rows.
	// Split into read and write pools if the database becomes the bottleneck.
	db.SetMaxOpenConns(1)
	if err := migrate(db, migrations); err != nil {
		db.Close()
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return db, nil
}

func migrate(db *sql.DB, steps []string) error {
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > len(steps) {
		return fmt.Errorf("the database has schema %d, newer than this mqdock knows (%d)", version, len(steps))
	}
	for i := version; i < len(steps); i++ {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		if _, err = tx.Exec(steps[i]); err == nil {
			// PRAGMA takes no parameters; i is our own counter.
			_, err = tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", i+1))
		}
		if err == nil {
			err = tx.Commit()
		}
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
	}
	return nil
}
