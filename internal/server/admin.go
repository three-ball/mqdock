package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
)

// record adds an audit entry for something already done, so a failure is only logged.
// Publishing does not use it: that must be recorded before it happens.
func (s *Server) record(r *http.Request, u auth.User, action, target string, detail map[string]any) {
	// Recorded even if the client has gone away.
	err := s.audit.Append(context.WithoutCancel(r.Context()), entry(u, action, target, detail))
	if err != nil {
		s.log.Error("audit entry lost", "action", action, "user", u.Username, "target", target, "error", err)
	}
}

func entry(u auth.User, action, target string, detail map[string]any) audit.Entry {
	return audit.Entry{UserID: u.ID, Username: u.Username, Action: action, Target: target, Detail: detail}
}

func (s *Server) listUsers(w http.ResponseWriter, r *http.Request, _ session) {
	users, err := s.auth.List(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]userJSON, len(users))
	for i, u := range users {
		out[i] = toUser(u)
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": out})
}

// userError answers for the errors that are the caller's to fix.
func (s *Server) userError(w http.ResponseWriter, r *http.Request, err error) {
	var invalid auth.InvalidError
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, invalid.Error())
	case errors.Is(err, auth.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, auth.ErrExists), errors.Is(err, auth.ErrLastAdmin):
		writeError(w, http.StatusConflict, err.Error())
	default:
		s.fail(w, r, err)
	}
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request, sess session) {
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
		Role     string `json:"role"`
	}
	if !readJSON(w, r, 4<<10, &in) {
		return
	}
	u, err := s.auth.Create(r.Context(), in.Username, in.Password, in.Role)
	if err != nil {
		s.userError(w, r, err)
		return
	}
	s.record(r, sess.user, "user.create", u.Username, map[string]any{"role": u.Role})
	writeJSON(w, http.StatusCreated, toUser(u))
}

func (s *Server) updateUser(w http.ResponseWriter, r *http.Request, sess session) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, auth.ErrNotFound.Error())
		return
	}
	var in struct {
		Role     *string `json:"role"`
		Password *string `json:"password"`
		Disabled *bool   `json:"disabled"`
	}
	if !readJSON(w, r, 4<<10, &in) {
		return
	}
	u, err := s.auth.Update(r.Context(), id, auth.Change{Role: in.Role, Password: in.Password, Disabled: in.Disabled})
	if err != nil {
		s.userError(w, r, err)
		return
	}
	s.streams.CloseUser(u.ID) // after the sessions are gone, so none can start again
	if s.runner != nil {
		s.runner.CancelUser(u.ID)
	}
	detail := map[string]any{"role": u.Role, "disabled": u.Disabled}
	if in.Password != nil {
		detail["password"] = "changed"
	}
	s.record(r, sess.user, "user.update", u.Username, detail)
	writeJSON(w, http.StatusOK, toUser(u))
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request, _ session) {
	q := r.URL.Query()
	f := audit.Filter{Username: q.Get("user"), Action: q.Get("action")}
	var errs []error
	moment := func(name string) (t time.Time) {
		if v := q.Get(name); v != "" {
			var err error
			t, err = time.Parse(time.RFC3339, v)
			errs = append(errs, err)
		}
		return t
	}
	number := func(name string) (n int64) {
		if v := q.Get(name); v != "" {
			var err error
			n, err = strconv.ParseInt(v, 10, 32)
			errs = append(errs, err)
		}
		return n
	}
	f.Since, f.Until, f.Before, f.Limit = moment("since"), moment("until"), number("before"), int(number("limit"))
	if errors.Join(errs...) != nil {
		writeError(w, http.StatusBadRequest, "since and until are RFC 3339 times; before and limit are numbers")
		return
	}
	entries, err := s.audit.List(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}
