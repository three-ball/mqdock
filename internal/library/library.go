// Package library keeps the saved payloads (templates) and test flows of the server.
package library

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Errors the caller can act on.
var (
	ErrNotFound = errors.New("not found")
	ErrExists   = errors.New("this name is taken")
)

// InvalidError says what is wrong with the input.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

const (
	maxName     = 100
	MaxTemplate = 1 << 20   // the largest message that can be published
	MaxFlow     = 256 << 10 // of YAML
)

var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._ -]*$`)

// Item is a template or a flow. Text is the payload of the one, the YAML of the other.
type Item struct {
	ID   int64
	Name string
	Text string
}

// Shelf is one of the two tables.
type Shelf struct {
	db     *sql.DB
	table  string
	column string
	max    int
}

// Templates and Flows open the two shelves.
func Templates(db *sql.DB) *Shelf { return &Shelf{db, "templates", "body", MaxTemplate} }

// Flows opens the shelf of flows.
func Flows(db *sql.DB) *Shelf { return &Shelf{db, "flows", "yaml", MaxFlow} }

// The table and column names below are the constants above; every value is a parameter.

// List returns everything, by name.
func (s *Shelf) List(ctx context.Context) ([]Item, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT id, name, %s FROM %s ORDER BY name`, s.column, s.table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []Item{}
	for rows.Next() {
		var i Item
		if err := rows.Scan(&i.ID, &i.Name, &i.Text); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}

func (s *Shelf) get(ctx context.Context, column string, value any) (Item, error) {
	var i Item
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT id, name, %s FROM %s WHERE %s = ?`, s.column, s.table, column), value).
		Scan(&i.ID, &i.Name, &i.Text)
	if errors.Is(err, sql.ErrNoRows) {
		return i, ErrNotFound
	}
	return i, err
}

// Get returns one by ID.
func (s *Shelf) Get(ctx context.Context, id int64) (Item, error) { return s.get(ctx, "id", id) }

// Named returns one by name, as a flow refers to a template.
func (s *Shelf) Named(ctx context.Context, name string) (Item, error) {
	return s.get(ctx, "name", name)
}

// Save adds an item with ID 0, else replaces that one.
func (s *Shelf) Save(ctx context.Context, i Item) (Item, error) {
	i.Name = strings.TrimSpace(i.Name)
	switch {
	case len(i.Name) > maxName || !validName.MatchString(i.Name):
		return i, InvalidError("name: up to 100 letters, digits, spaces, '.', '_' and '-'")
	case len(i.Text) > s.max:
		return i, InvalidError(fmt.Sprintf("larger than %d KiB", s.max>>10))
	}
	if other, err := s.Named(ctx, i.Name); err == nil && other.ID != i.ID {
		return i, ErrExists
	} else if err != nil && !errors.Is(err, ErrNotFound) {
		return i, err
	}
	if i.ID == 0 {
		res, err := s.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (name, %s) VALUES (?, ?)`, s.table, s.column), i.Name, i.Text)
		if err != nil {
			return i, err
		}
		i.ID, err = res.LastInsertId()
		return i, err
	}
	return i, s.found(s.db.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET name = ?, %s = ? WHERE id = ?`, s.table, s.column), i.Name, i.Text, i.ID))
}

// Delete removes one, and of a flow also its history.
func (s *Shelf) Delete(ctx context.Context, id int64) error {
	return s.found(s.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, s.table), id))
}

// found turns a statement that touched no row into ErrNotFound.
func (s *Shelf) found(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}
