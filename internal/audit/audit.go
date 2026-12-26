// Package audit records who did what. Entries are added and read, never changed.
package audit

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/three-ball/mqdock/internal/store"
)

// Entry of the log. Detail never holds a payload or a secret.
type Entry struct {
	ID       int64          `json:"id"`
	At       time.Time      `json:"at"`
	UserID   int64          `json:"user_id,omitempty"` // 0 when nobody was signed in
	Username string         `json:"username"`
	Action   string         `json:"action"`
	Target   string         `json:"target"`
	Detail   map[string]any `json:"detail,omitempty"`
}

// Log is the audit table of package store.
type Log struct{ db *sql.DB }

// New returns the Log.
func New(db *sql.DB) *Log { return &Log{db} }

// Append adds an entry, stamped now.
func (l *Log) Append(ctx context.Context, e Entry) error {
	detail, err := json.Marshal(e.Detail)
	if err != nil {
		return err
	}
	_, err = l.db.ExecContext(ctx, `INSERT INTO audit_log (at, user_id, username, action, target, detail)
		VALUES ($1, NULLIF($2, 0), $3, $4, $5, $6)`, time.Now().UnixMilli(), e.UserID, store.Text(e.Username), e.Action, store.Text(e.Target), string(detail))
	return err
}

// Filter narrows a List. Zero fields do not filter.
type Filter struct {
	Username, Action string
	Since, Until     time.Time
	Before           int64 // only entries older than this ID, for the next page
	Limit            int   // 100 when 0, 500 at most
}

// List returns entries, newest first.
func (l *Log) List(ctx context.Context, f Filter) ([]Entry, error) {
	where, args := []string{"TRUE"}, []any{}
	add := func(condition string, v any) { // the condition ends where the number of its parameter goes
		args = append(args, v)
		where = append(where, condition+strconv.Itoa(len(args)))
	}
	if f.Username != "" {
		add("username COLLATE NOCASE = $", f.Username)
	}
	if f.Action != "" {
		add("action = $", f.Action)
	}
	if !f.Since.IsZero() {
		add("at >= $", f.Since.UnixMilli())
	}
	if !f.Until.IsZero() {
		add("at < $", f.Until.UnixMilli())
	}
	if f.Before > 0 {
		add("id < $", f.Before)
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	args = append(args, min(limit, 500))
	// The conditions are the constants above; every value goes in as a parameter.
	rows, err := l.db.QueryContext(ctx, `SELECT id, at, COALESCE(user_id, 0), username, action, target, detail
		FROM audit_log WHERE `+strings.Join(where, " AND ")+` ORDER BY id DESC LIMIT $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := []Entry{}
	for rows.Next() {
		var e Entry
		var at int64
		var detail string
		if err := rows.Scan(&e.ID, &at, &e.UserID, &e.Username, &e.Action, &e.Target, &detail); err != nil {
			return nil, err
		}
		e.At = time.UnixMilli(at).UTC()
		if err := json.Unmarshal([]byte(detail), &e.Detail); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
