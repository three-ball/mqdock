package auth

import (
	"cmp"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/store/storetest"
)

func open(t *testing.T) *Service {
	t.Helper()
	db := storetest.Open(t)
	return New(db)
}

const pw = "correct horse battery"

func ptr[T any](v T) *T { return &v }

func TestUsers(t *testing.T) {
	s, ctx := open(t), context.Background()
	if made, err := s.Bootstrap(ctx, "root", pw); !made || err != nil {
		t.Fatal(made, err)
	}
	if made, err := s.Bootstrap(ctx, "other", pw); made || err != nil {
		t.Fatal("a second bootstrap:", made, err)
	}
	for _, bad := range [][3]string{{"a b", pw, "viewer"}, {"", pw, "viewer"}, {"x", "short", "viewer"}, {"x", pw, "root"}, {"x", strings.Repeat("a", 257), "viewer"}} {
		var invalid InvalidError
		if _, err := s.Create(ctx, bad[0], bad[1], bad[2]); !errors.As(err, &invalid) {
			t.Errorf("Create(%q): %v", bad, err)
		}
	}
	if _, err := s.Create(ctx, "ROOT", pw, "viewer"); !errors.Is(err, ErrExists) {
		t.Error("same name, other case:", err)
	}
	users, _ := s.List(ctx)
	if len(users) != 1 || users[0].Role != "admin" {
		t.Fatalf("%+v", users)
	}
	root := users[0].ID
	for _, c := range []Change{{Role: ptr("editor")}, {Disabled: ptr(true)}} {
		if _, err := s.Update(ctx, root, c); !errors.Is(err, ErrLastAdmin) {
			t.Error("last admin:", err)
		}
	}
	if _, err := s.Update(ctx, 99, Change{}); !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
}

func TestSessions(t *testing.T) {
	s, ctx := open(t), context.Background()
	clock := time.Now()
	s.now = func() time.Time { return clock }
	u, err := s.Create(ctx, "lan", pw, "editor")
	if err != nil {
		t.Fatal(err)
	}
	var stored string
	s.db.QueryRow("SELECT password_hash FROM users").Scan(&stored)
	if strings.Contains(stored, "horse") || !strings.HasPrefix(stored, "$argon2id$") {
		t.Fatal(stored)
	}
	for _, try := range [][2]string{{"lan", "wrong password"}, {"nobody", pw}} {
		if _, _, err := s.Login(ctx, try[0], try[1], "a"); !errors.Is(err, ErrBadLogin) {
			t.Error(try, err)
		}
	}
	login := func() string {
		t.Helper()
		token, got, err := s.Login(ctx, "LAN", pw, "a")
		if err != nil || got.Username != "lan" {
			t.Fatal(got, err)
		}
		return token
	}
	signedIn := func(token string) bool {
		_, _, err := s.Session(ctx, token)
		if err != nil && !errors.Is(err, ErrNoSession) {
			t.Fatal(err)
		}
		return err == nil
	}
	a, b := login(), login()
	if a == b || !signedIn(a) || signedIn("made up") || signedIn("") {
		t.Fatal("session check")
	}
	var plain int
	s.db.QueryRow("SELECT count(*) FROM sessions WHERE id_hash = $1", []byte(a)).Scan(&plain)
	if plain != 0 {
		t.Error("the token is stored as is")
	}
	if s.Logout(ctx, a); signedIn(a) || !signedIn(b) {
		t.Error("logout")
	}
	clock = clock.Add(SessionTTL + time.Second)
	if signedIn(b) {
		t.Error("an expired session still works")
	}
	for name, c := range map[string]Change{"role": {Role: ptr("viewer")}, "password": {Password: ptr(pw)}, "disable": {Disabled: ptr(true)}} {
		if _, err := s.Update(ctx, u.ID, Change{Disabled: ptr(false)}); err != nil {
			t.Fatal(err)
		}
		token := login()
		if _, err := s.Update(ctx, u.ID, c); err != nil || signedIn(token) {
			t.Error(name, "did not end the session:", err)
		}
	}
	if _, err := s.Update(ctx, u.ID, Change{Disabled: ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Login(ctx, "lan", pw, "a"); !errors.Is(err, ErrBadLogin) {
		t.Error("a disabled user signed in:", err)
	}
}

func TestLockout(t *testing.T) {
	s, ctx := open(t), context.Background()
	clock := time.Now()
	s.now = func() time.Time { return clock }
	s.Create(ctx, "lan", pw, "viewer")
	// All at once: no more than the limit may reach the password check.
	var wg sync.WaitGroup
	var checked atomic.Int32
	for range 3 * userFailures {
		wg.Go(func() {
			if _, _, err := s.Login(ctx, "Lan", "nope nope nope", "a"); errors.Is(err, ErrBadLogin) {
				checked.Add(1)
			}
		})
	}
	wg.Wait()
	if checked.Load() != userFailures {
		t.Errorf("%d attempts checked a password", checked.Load())
	}
	if _, _, err := s.Login(ctx, "lan", pw, "b"); !errors.Is(err, ErrLocked) {
		t.Error("not locked:", err)
	}
	clock = clock.Add(lockFor)
	if _, _, err := s.Login(ctx, "lan", pw, "b"); err != nil {
		t.Error("still locked:", err)
	}
	for range addrFailures {
		s.limit.attempt("addr:c", addrFailures, clock)
	}
	if _, _, err := s.Login(ctx, "lan", pw, "c"); !errors.Is(err, ErrLocked) {
		t.Error("address not locked:", err)
	}
}

// Two admins demoting each other at the same moment must leave one. SQLite has one
// connection, so only PostgreSQL can run the two side by side.
func TestLastAdminAtOnce(t *testing.T) {
	if os.Getenv("MQDOCK_TEST_POSTGRES") == "" {
		t.Skip("MQDOCK_TEST_POSTGRES is not set")
	}
	ctx := context.Background()
	db := storetest.Open(t)
	s := New(db)
	var ids []int64
	for _, n := range []string{"a", "b"} {
		u, err := s.Create(ctx, n, "a long password", "admin")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, u.ID)
	}
	// Ending the sessions is each change's last step: held here, both have made their check.
	hold, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback()
	if _, err := hold.Exec("LOCK TABLE sessions"); err != nil {
		t.Fatal(err)
	}
	viewer := "viewer"
	results := make(chan error, len(ids))
	for _, id := range ids {
		go func() {
			_, err := s.Update(ctx, id, Change{Role: &viewer})
			results <- err
		}()
	}
	time.Sleep(500 * time.Millisecond)
	if err := hold.Commit(); err != nil {
		t.Fatal(err)
	}
	first, second := <-results, <-results
	if (first == nil) == (second == nil) || !errors.Is(cmp.Or(first, second), ErrLastAdmin) {
		t.Fatalf("one change should pass and one be refused: %v, %v", first, second)
	}
}
