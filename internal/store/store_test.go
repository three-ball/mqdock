package store

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenAndMigrate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a dir?#") // characters a DSN would trip on
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, p := range []string{dir, filepath.Join(dir, "mqdock.db")} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s has mode %v", p, info.Mode())
		}
	}
	steps := []string{"CREATE TABLE a(x); CREATE TABLE b(x)", "CREATE TABLE c(x); nonsense"}
	base := len(migrations)
	all := append(append([]string{}, migrations...), steps...)
	if err := migrate(db, all); err == nil {
		t.Fatal("a broken migration passed")
	}
	var version, c int
	db.QueryRow("PRAGMA user_version").Scan(&version)
	db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name = 'c'").Scan(&c)
	if version != base+1 || c != 0 {
		t.Fatalf("after the failure: version %d, table c %d", version, c)
	}
	if err := migrate(db, all[:base+1]); err != nil {
		t.Fatalf("running again: %v", err)
	}
	if err := migrate(db, migrations); err == nil {
		t.Error("a newer database was accepted")
	}
}

func TestFromEnv(t *testing.T) {
	clear := func() {
		for _, v := range []string{envHost, envUser, envPass, envName} {
			t.Setenv(v, "")
		}
	}
	clear()
	dir := t.TempDir()
	db, err := FromEnv(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err := os.Stat(filepath.Join(dir, "mqdock.db")); err != nil {
		t.Fatal("without the variables there is no SQLite:", err)
	}
	// Some of them is a mistake, and must not quietly start an empty SQLite.
	t.Setenv(envHost, "db.test")
	if _, err := FromEnv(t.TempDir()); err == nil {
		t.Error("a part of the settings was accepted")
	}
	// A server that is not there is an error, which does not quote the password.
	t.Setenv(envHost, "127.0.0.1:1")
	t.Setenv(envUser, "u")
	t.Setenv(envPass, "p@ss/w:rd?")
	t.Setenv(envName, "d")
	if _, err := FromEnv(t.TempDir()); err == nil || strings.Contains(err.Error(), "p@ss") || !strings.Contains(err.Error(), "127.0.0.1") {
		t.Error(err)
	}
}

func TestPostgresMigrate(t *testing.T) {
	server := os.Getenv("MQDOCK_TEST_POSTGRES")
	if server == "" {
		t.Skip("MQDOCK_TEST_POSTGRES is not set")
	}
	db, err := sql.Open("pgx", server)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // the search_path below is the connection's
	if _, err := db.Exec("DROP SCHEMA IF EXISTS migrate_test CASCADE; CREATE SCHEMA migrate_test; SET search_path = migrate_test"); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA migrate_test CASCADE")
	if err := migratePostgres(db, postgresMigrations); err != nil {
		t.Fatal(err)
	}
	base := len(postgresMigrations)
	all := append(append([]string{}, postgresMigrations...), "CREATE TABLE a(x int)", "CREATE TABLE c(x int); nonsense")
	if err := migratePostgres(db, all); err == nil {
		t.Fatal("a broken migration passed")
	}
	var a sql.NullString
	if err := db.QueryRow("SELECT to_regclass('a')").Scan(&a); err != nil || a.Valid {
		t.Fatal("a failed run left a table behind", a, err)
	}
	if err := migratePostgres(db, all[:base+1]); err != nil {
		t.Fatal(err)
	}
	if err := migratePostgres(db, all[:base+1]); err != nil {
		t.Fatalf("running again: %v", err)
	}
	if err := migratePostgres(db, postgresMigrations); err == nil {
		t.Error("a newer database was accepted")
	}
}
