package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/store"
)

func open(t *testing.T) *Service {
	t.Helper()
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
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
	s.db.QueryRow("SELECT count(*) FROM sessions WHERE id_hash = ?", []byte(a)).Scan(&plain)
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
