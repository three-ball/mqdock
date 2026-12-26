// Package storetest gives tests an empty database: SQLite, or, when MQDOCK_TEST_POSTGRES
// holds a postgres:// URL, a new schema of its own on that server.
package storetest

import (
	"crypto/rand"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/three-ball/mqdock/internal/store"
)

// Open returns a database that is closed, and on PostgreSQL removed, when the test ends.
func Open(t testing.TB) *sql.DB {
	t.Helper()
	return Opener(t)()
}

// Opener returns a way to open one database again, as after a restart.
func Opener(t testing.TB) func() *sql.DB {
	t.Helper()
	open := func(db *sql.DB, err error) *sql.DB {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	server := os.Getenv("MQDOCK_TEST_POSTGRES")
	if server == "" {
		dir := t.TempDir()
		return func() *sql.DB { t.Helper(); return open(store.Open(dir)) }
	}
	u, err := url.Parse(server)
	if err != nil {
		t.Fatal("MQDOCK_TEST_POSTGRES is not a URL")
	}
	schema := "t_" + strings.ToLower(rand.Text())
	admin := open(sql.Open("pgx", server))
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	// Runs after the cleanups of the databases opened later.
	t.Cleanup(func() {
		db, err := sql.Open("pgx", server)
		if err == nil {
			defer db.Close()
			_, err = db.Exec("DROP SCHEMA " + schema + " CASCADE")
		}
		if err != nil {
			t.Error(err)
		}
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return func() *sql.DB { t.Helper(); return open(store.OpenPostgres(u.String())) }
}
