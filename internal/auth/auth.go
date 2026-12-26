// Package auth keeps the users of the server and their sessions.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/policy"
)

// SessionTTL is how long a sign-in lasts.
const SessionTTL = 12 * time.Hour

var (
	ErrBadLogin  = errors.New("wrong username or password")
	ErrLocked    = errors.New("too many failed sign-ins: try again in 15 minutes")
	ErrNoSession = errors.New("not signed in")
	ErrNotFound  = errors.New("no such user")
	ErrExists    = errors.New("that username is taken")
	ErrLastAdmin = errors.New("this is the last admin who can sign in")
)

// InvalidError is a user or password that cannot be accepted. Its text is for the person.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

// User as shown to admins. It never carries the password hash.
type User struct {
	ID       int64
	Username string
	Role     string // viewer, editor or admin
	Disabled bool
}

var roles = map[string]policy.Role{"viewer": policy.Viewer, "editor": policy.Editor, "admin": policy.Admin}

// Policy returns the user as package policy wants it. An unknown role has no rights.
func (u User) Policy() *policy.User { return &policy.User{Role: roles[u.Role]} }

// Service works on the database of package store.
type Service struct {
	db    *sql.DB
	limit limiter
	now   func() time.Time
}

// New returns a Service.
func New(db *sql.DB) *Service { return &Service{db: db, now: time.Now} }

var username = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$`)

func checkPassword(p string) error {
	if utf8.RuneCountInString(p) < 10 || len(p) > 256 {
		return InvalidError("a password needs 10 characters or more, and 256 bytes at most")
	}
	return nil
}

func checkRole(r string) error {
	if roles[r] == 0 {
		return InvalidError("the role must be viewer, editor or admin")
	}
	return nil
}

// Create adds a user.
func (s *Service) Create(ctx context.Context, name, password, role string) (User, error) {
	if !username.MatchString(name) {
		return User{}, InvalidError("a username has letters, digits, '.', '_', '@' or '-', 64 at most")
	}
	if err := errors.Join(checkRole(role), checkPassword(password)); err != nil {
		return User{}, err
	}
	u := User{Username: name, Role: role}
	err := s.db.QueryRowContext(ctx, `INSERT INTO users (username, password_hash, role) VALUES ($1, $2, $3)
		ON CONFLICT (username) DO NOTHING RETURNING id`, name, hashPassword(password), role).Scan(&u.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrExists
	}
	if err != nil {
		return User{}, err
	}
	return u, nil
}

func cmpErr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// Bootstrap creates the first admin. It does nothing once any user exists.
func (s *Service) Bootstrap(ctx context.Context, name, password string) (bool, error) {
	n, err := s.Count(ctx)
	if err != nil || n > 0 {
		return false, err
	}
	_, err = s.Create(ctx, name, password, "admin")
	return err == nil, err
}

// Count returns the number of users.
func (s *Service) Count(ctx context.Context) (n int, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT count(*) FROM users").Scan(&n)
	return n, err
}

// List returns all users by name.
func (s *Service) List(ctx context.Context) ([]User, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, username, role, disabled FROM users ORDER BY username")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	users := []User{}
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Username, &u.Role, &u.Disabled); err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

// Change holds the fields to change; nil ones stay.
type Change struct {
	Role     *string
	Password *string
	Disabled *bool
}

// Update changes a user. Any change ends that user's sessions, so it takes effect at once.
func (s *Service) Update(ctx context.Context, id int64, c Change) (User, error) {
	var hash string
	if c.Password != nil {
		if err := checkPassword(*c.Password); err != nil {
			return User{}, err
		}
		hash = hashPassword(*c.Password) // before the transaction, which holds the only connection
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return User{}, err
	}
	defer tx.Rollback()
	// Changes nothing, but holds the user and every admin until the end, so that two changes
	// at once cannot each count the other as the admin that remains.
	if _, err := tx.ExecContext(ctx, "UPDATE users SET role = role WHERE role = 'admin' OR id = $1", id); err != nil {
		return User{}, err
	}
	u := User{ID: id}
	err = tx.QueryRowContext(ctx, "SELECT username, role, disabled FROM users WHERE id = $1", id).Scan(&u.Username, &u.Role, &u.Disabled)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrNotFound
	}
	if err != nil {
		return User{}, err
	}
	wasAdmin := u.Role == "admin" && !u.Disabled
	if c.Role != nil {
		if err := checkRole(*c.Role); err != nil {
			return User{}, err
		}
		u.Role = *c.Role
	}
	if c.Disabled != nil {
		u.Disabled = *c.Disabled
	}
	if wasAdmin && (u.Role != "admin" || u.Disabled) {
		var others int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM users WHERE role = 'admin' AND NOT disabled AND id <> $1", id).Scan(&others); err != nil {
			return User{}, err
		}
		if others == 0 {
			return User{}, ErrLastAdmin
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE users SET role = $1, disabled = $2,
		password_hash = CASE WHEN $3 = '' THEN password_hash ELSE $3 END WHERE id = $4`, u.Role, u.Disabled, hash, id); err != nil {
		return User{}, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM sessions WHERE user_id = $1", id); err != nil {
		return User{}, err
	}
	return u, tx.Commit()
}

// An unknown username is checked against this, so that it takes as long as a wrong password.
var noUser = hashPassword("no user has this password")

// Login checks the password and starts a session. addr is the address of the client.
// With ErrBadLogin, the user is set when the name exists, so that callers can record it
// without recording what a stranger typed, which may be a password in the wrong box.
func (s *Service) Login(ctx context.Context, name, password, addr string) (token string, u User, err error) {
	now := s.now()
	nameKey, addrKey := "user:"+strings.ToLower(name), "addr:"+addr
	if !s.limit.attempt(addrKey, addrFailures, now) || !s.limit.attempt(nameKey, userFailures, now) {
		return "", User{}, ErrLocked
	}
	var hash string
	err = sql.ErrNoRows // a name that no user can have is not asked for
	if username.MatchString(name) {
		err = s.db.QueryRowContext(ctx, "SELECT id, username, role, disabled, password_hash FROM users WHERE username = $1", name).
			Scan(&u.ID, &u.Username, &u.Role, &u.Disabled, &hash)
	}
	found := err == nil
	if errors.Is(err, sql.ErrNoRows) {
		hash = noUser
	} else if err != nil {
		return "", User{}, err
	}
	if !verifyPassword(hash, password) || !found || u.Disabled {
		if !found {
			u = User{}
		}
		return "", u, ErrBadLogin
	}
	s.limit.reset(nameKey)
	s.limit.forgive(addrKey)
	token = rand.Text()
	if _, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE expires_at <= $1", now.Unix()); err != nil {
		return "", User{}, err
	}
	// The user may have been disabled while the password was being checked. Locking the row
	// first waits for a change that is under way.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", User{}, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE users SET role = role WHERE id = $1", u.ID); err != nil {
		return "", User{}, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO sessions (id_hash, user_id, expires_at)
		SELECT $1, id, $2 FROM users WHERE id = $3 AND NOT disabled AND password_hash = $4`,
		sum(token), now.Add(SessionTTL).Unix(), u.ID, hash)
	if err != nil {
		return "", User{}, err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return "", User{}, cmpErr(err, ErrBadLogin)
	}
	if err := tx.Commit(); err != nil {
		return "", User{}, err
	}
	return token, u, nil
}

// Session returns the user of a token and when the session ends.
func (s *Service) Session(ctx context.Context, token string) (User, time.Time, error) {
	var u User
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT u.id, u.username, u.role, u.disabled, s.expires_at
		FROM sessions s JOIN users u ON u.id = s.user_id
		WHERE s.id_hash = $1 AND s.expires_at > $2 AND NOT u.disabled`, sum(token), s.now().Unix()).
		Scan(&u.ID, &u.Username, &u.Role, &u.Disabled, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, time.Time{}, ErrNoSession
	}
	if err != nil {
		return User{}, time.Time{}, fmt.Errorf("session: %w", err)
	}
	return u, time.Unix(expires, 0), nil
}

// Logout ends the session of a token.
func (s *Service) Logout(ctx context.Context, token string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE id_hash = $1", sum(token))
	return err
}

func sum(token string) []byte {
	h := sha256.Sum256([]byte(token))
	return h[:]
}
