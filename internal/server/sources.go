package server

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	"github.com/three-ball/mqdock/internal/library"
	"github.com/three-ball/mqdock/internal/policy"
)

// A saved source is what to watch on a connection, kept for the whole team to add again.
type savedSource struct {
	ID         int64  `json:"id"`
	Connection string `json:"connection"`
	Topic      string `json:"topic"`
	From       string `json:"from,omitempty"` // Kafka only: latest or earliest
	Filter     string `json:"filter,omitempty"`
}

const maxSavedSources = 500

func (s *Server) sourceRoutes() {
	s.handle("GET /api/sources", policy.Viewer, s.listSources)
	s.handle("POST /api/sources", policy.Editor, s.saveSource)
	s.handle("DELETE /api/sources/{id}", policy.Editor, s.deleteSource)
}

func (s *Server) savedSources(ctx context.Context) ([]savedSource, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, connection, topic, start, filter FROM sources ORDER BY connection, topic")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []savedSource{}
	for rows.Next() {
		var v savedSource
		if err := rows.Scan(&v.ID, &v.Connection, &v.Topic, &v.From, &v.Filter); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// listSources shows only those on connections the user can read.
func (s *Server) listSources(w http.ResponseWriter, r *http.Request, sess session) {
	all, err := s.savedSources(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	u := sess.user.Policy()
	out := []savedSource{}
	for _, v := range all {
		if c := s.conns.Get(v.Connection); c != nil && policy.CanRead(u, c) == nil {
			out = append(out, v)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": out})
}

func (v savedSource) valid() bool {
	return v.Topic != "" && len(v.Topic) <= maxTopic && len(v.Filter) <= maxTopic && (v.From == "" || v.From == "latest" || v.From == "earliest")
}

// saveSource adds one, or updates the start and filter of the same topic on the same connection.
func (s *Server) saveSource(w http.ResponseWriter, r *http.Request, sess session) {
	var in savedSource
	if !readJSON(w, r, 8<<10, &in) {
		return
	}
	if !in.valid() {
		writeError(w, http.StatusBadRequest, "give a topic, and from latest or earliest")
		return
	}
	c, ok := s.connection(w, in.Connection, sess.user.Policy())
	if !ok {
		return
	}
	var count int
	err := s.db.QueryRowContext(r.Context(), "SELECT count(*) FROM sources").Scan(&count)
	if err == nil && count >= maxSavedSources {
		writeError(w, http.StatusConflict, "too many saved sources, delete some first")
		return
	}
	if err == nil {
		err = s.db.QueryRowContext(r.Context(), `INSERT INTO sources (connection, topic, start, filter) VALUES ($1, $2, $3, $4)
			ON CONFLICT (connection, topic) DO UPDATE SET start = excluded.start, filter = excluded.filter
			RETURNING id`, c.Name, in.Topic, in.From, in.Filter).Scan(&in.ID)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	in.Connection = c.Name
	s.record(r, sess.user, "source.save", c.Name, map[string]any{"topic": in.Topic})
	writeJSON(w, http.StatusOK, in)
}

func (s *Server) deleteSource(w http.ResponseWriter, r *http.Request, sess session) {
	id, err := pathID(r)
	var v savedSource
	if err == nil {
		err = s.db.QueryRowContext(r.Context(), "DELETE FROM sources WHERE id = $1 RETURNING connection, topic", id).Scan(&v.Connection, &v.Topic)
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, library.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no such saved source")
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.record(r, sess.user, "source.delete", v.Connection, map[string]any{"topic": v.Topic})
	w.WriteHeader(http.StatusNoContent)
}
