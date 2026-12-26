package store

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // the "pgx" driver
)

// The variables that move the database from the data directory to a PostgreSQL server.
const (
	envHost = "MQDOCK_DB_HOST" // host or host:port
	envUser = "MQDOCK_DB_USER"
	envPass = "MQDOCK_DB_PASS"
	envName = "MQDOCK_DB_NAME"
)

// FromEnv opens PostgreSQL when the MQDOCK_DB_ variables are set, and SQLite in dir when
// none is. Some without the others is an error: it must not fall back to an empty SQLite.
func FromEnv(dir string) (*sql.DB, error) {
	host, user, pass, name := os.Getenv(envHost), os.Getenv(envUser), os.Getenv(envPass), os.Getenv(envName)
	if host == "" && user == "" && pass == "" && name == "" {
		return Open(dir)
	}
	if host == "" || user == "" || pass == "" || name == "" {
		return nil, fmt.Errorf("for PostgreSQL set all of %s, %s, %s and %s; for SQLite set none", envHost, envUser, envPass, envName)
	}
	return OpenPostgres(URL(host, user, pass, name))
}

// URL builds the address of a database. TLS follows PGSSLMODE, by default "prefer".
func URL(host, user, pass, name string) string {
	u := url.URL{Scheme: "postgres", User: url.UserPassword(user, pass), Host: host, Path: "/" + name,
		RawQuery: "connect_timeout=10"}
	return u.String()
}

// OpenPostgres connects and brings the schema up to date.
func OpenPostgres(dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, errors.New("postgres: bad address") // the parse error may quote the password
	}
	db.SetMaxOpenConns(10)
	db.SetConnMaxIdleTime(5 * time.Minute)
	if err := migratePostgres(db, postgresMigrations); err != nil {
		db.Close()
		return nil, fmt.Errorf("postgres: %w", err)
	}
	return db, nil
}

// migratePostgres is migrate for PostgreSQL. All in one transaction, under a lock, so that
// two processes starting together do not both create the tables.
func migratePostgres(db *sql.DB, steps []string) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Any number will do, as long as every mqdock asks for the same one.
	if _, err := tx.Exec(`SELECT pg_advisory_xact_lock(727100)`); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)`); err != nil {
		return err
	}
	var version int
	if err := tx.QueryRow(`SELECT COALESCE(max(version), 0) FROM schema_version`).Scan(&version); err != nil {
		return err
	}
	if version > len(steps) {
		return fmt.Errorf("the database has schema %d, newer than this mqdock knows (%d)", version, len(steps))
	}
	for i := version; i < len(steps); i++ {
		if _, err := tx.Exec(steps[i]); err != nil {
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
		if _, err := tx.Exec(`INSERT INTO schema_version (version) VALUES ($1)`, i+1); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// postgresMigrations is the schema of migrations for PostgreSQL. A change of the schema is
// appended to both lists. The first entry holds what SQLite had reached when this was added.
var postgresMigrations = []string{
	// nocase stands in for SQLite's: names that differ in case are the same name.
	`CREATE COLLATION nocase (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
	CREATE TABLE users (
		id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		username      TEXT COLLATE nocase NOT NULL UNIQUE,
		password_hash TEXT NOT NULL,
		role          TEXT NOT NULL CHECK (role IN ('viewer', 'editor', 'admin')),
		disabled      BOOLEAN NOT NULL DEFAULT FALSE
	);
	CREATE TABLE sessions (
		id_hash    BYTEA PRIMARY KEY,
		user_id    BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
		expires_at BIGINT NOT NULL
	);
	CREATE TABLE audit_log (
		id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		at       BIGINT NOT NULL,
		user_id  BIGINT,
		username TEXT NOT NULL,
		action   TEXT NOT NULL,
		target   TEXT NOT NULL,
		detail   TEXT NOT NULL
	);
	CREATE INDEX audit_log_at ON audit_log (at);
	CREATE FUNCTION audit_log_keep() RETURNS trigger LANGUAGE plpgsql AS
		$$ BEGIN RAISE EXCEPTION 'the audit log is append only'; END $$;
	CREATE TRIGGER audit_log_keep BEFORE UPDATE OR DELETE OR TRUNCATE ON audit_log
		FOR EACH STATEMENT EXECUTE FUNCTION audit_log_keep();
	CREATE TABLE connections (
		name   TEXT COLLATE nocase PRIMARY KEY,
		config TEXT NOT NULL,
		secret BYTEA NOT NULL
	);
	CREATE TABLE templates (
		id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		name TEXT COLLATE nocase NOT NULL UNIQUE,
		body TEXT NOT NULL
	);
	CREATE TABLE flows (
		id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		name TEXT COLLATE nocase NOT NULL UNIQUE,
		yaml TEXT NOT NULL
	);
	CREATE TABLE runs (
		id          TEXT PRIMARY KEY,
		flow_id     BIGINT NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
		user_id     BIGINT NOT NULL,
		username    TEXT NOT NULL,
		status      TEXT NOT NULL,
		started_at  BIGINT NOT NULL,
		duration_ms BIGINT NOT NULL DEFAULT 0
	);
	CREATE INDEX runs_flow ON runs (flow_id, started_at);
	CREATE TABLE run_steps (
		run_id     TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
		n          INTEGER NOT NULL,
		step_id    TEXT NOT NULL,
		kind       TEXT NOT NULL,
		conn       TEXT NOT NULL,
		status     TEXT NOT NULL,
		latency_us BIGINT NOT NULL DEFAULT 0,
		error      TEXT NOT NULL DEFAULT '',
		message    TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (run_id, n)
	);
	CREATE TABLE sources (
		id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		connection TEXT COLLATE nocase NOT NULL,
		topic      TEXT NOT NULL,
		start      TEXT NOT NULL,
		filter     TEXT NOT NULL,
		UNIQUE (connection, topic)
	);
	CREATE TABLE views (
		id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		name    TEXT COLLATE nocase NOT NULL UNIQUE,
		sources TEXT NOT NULL
	);
	CREATE TABLE protos (
		name   TEXT PRIMARY KEY,
		source TEXT NOT NULL
	);
	CREATE TABLE decoders (
		id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		connection TEXT COLLATE nocase NOT NULL,
		pattern    TEXT NOT NULL,
		type       TEXT NOT NULL,
		nested     TEXT NOT NULL,
		UNIQUE (connection, pattern)
	)`,
}
