// Package store opens the SQLite database of the server and brings its schema up to date.
package store

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // the "sqlite" driver, pure Go
)

// migrations are applied in order; PRAGMA user_version holds how many have run.
// Never edit one that has shipped: append.
var migrations = []string{}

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
