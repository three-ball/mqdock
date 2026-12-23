package store

import (
	"os"
	"path/filepath"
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
