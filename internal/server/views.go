package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/three-ball/mqdock/internal/client"
	"github.com/three-ball/mqdock/internal/policy"
)

// A saved view is the columns of a workspace, in their order, shared by the team.
type savedView struct {
	ID      int64         `json:"id"`
	Name    string        `json:"name"`
	Sources []savedSource `json:"sources"`
}

const (
	maxSavedViews = 100
	maxViewName   = 80
)

func (s *Server) viewRoutes() {
	s.handle("GET /api/views", policy.Viewer, s.listViews)
	s.handle("POST /api/views", policy.Editor, s.saveView)
	s.handle("DELETE /api/views/{id}", policy.Editor, s.deleteView)
}

func (s *Server) savedViews(ctx context.Context) ([]savedView, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, name, sources FROM views ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []savedView{}
	for rows.Next() {
		var v savedView
		var sources string
		if err := rows.Scan(&v.ID, &v.Name, &sources); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(sources), &v.Sources); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// sees tells whether the user may read every source of a view. What a removed connection
// was allowed to is unknown, so only an admin sees a view that names one.
func (s *Server) sees(u *policy.User, v savedView) bool {
	for _, src := range v.Sources {
		c := s.conns.Get(src.Connection)
		if c == nil && u.Role != policy.Admin || c != nil && policy.CanRead(u, c) != nil {
			return false
		}
	}
	return true
}

func (s *Server) listViews(w http.ResponseWriter, r *http.Request, sess session) {
	all, err := s.savedViews(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	u := sess.user.Policy()
	out := []savedView{}
	for _, v := range all {
		if s.sees(u, v) {
			out = append(out, v)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"views": out})
}

// saveView adds a view, or replaces the one of the same name.
func (s *Server) saveView(w http.ResponseWriter, r *http.Request, sess session) {
	var in savedView
	if !readJSON(w, r, 64<<10, &in) {
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" || len(in.Name) > maxViewName || len(in.Sources) == 0 || len(in.Sources) > client.MaxTails {
		writeError(w, http.StatusBadRequest, "give a name and the sources to keep")
		return
	}
	u := sess.user.Policy()
	for i, src := range in.Sources {
		if !src.valid() {
			writeError(w, http.StatusBadRequest, "give a topic, and from latest or earliest")
			return
		}
		c, ok := s.connection(w, src.Connection, u)
		if !ok {
			return
		}
		in.Sources[i].ID, in.Sources[i].Connection = 0, c.Name
	}
	all, err := s.savedViews(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	replaces := false
	for _, v := range all {
		if !strings.EqualFold(v.Name, in.Name) {
			continue
		}
		if !s.sees(u, v) {
			writeError(w, http.StatusConflict, "that name is taken")
			return
		}
		replaces = true
	}
	if !replaces && len(all) >= maxSavedViews {
		writeError(w, http.StatusConflict, "too many saved views, delete some first")
		return
	}
	sources, err := json.Marshal(in.Sources)
	if err == nil {
		err = s.db.QueryRowContext(r.Context(), `INSERT INTO views (name, sources) VALUES ($1, $2)
			ON CONFLICT (name) DO UPDATE SET name = excluded.name, sources = excluded.sources
			RETURNING id`, in.Name, string(sources)).Scan(&in.ID)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.record(r, sess.user, "view.save", in.Name, map[string]any{"sources": len(in.Sources)})
	writeJSON(w, http.StatusOK, in)
}

func (s *Server) deleteView(w http.ResponseWriter, r *http.Request, sess session) {
	id, err := pathID(r)
	var name string
	if err == nil {
		var all []savedView
		if all, err = s.savedViews(r.Context()); err == nil {
			err = sql.ErrNoRows
			for _, v := range all {
				// A view the user cannot see is not theirs to delete.
				if v.ID == id && s.sees(sess.user.Policy(), v) {
					name = v.Name
					_, err = s.db.ExecContext(r.Context(), "DELETE FROM views WHERE id = $1", id)
					break
				}
			}
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "no such saved view")
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.record(r, sess.user, "view.delete", name, nil)
	w.WriteHeader(http.StatusNoContent)
}
