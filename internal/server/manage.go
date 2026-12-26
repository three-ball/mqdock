package server

import (
	"errors"
	"net/http"

	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/registry"
)

// Three PEM blocks of 64 KiB, escaped, and room to spare.
const maxConnectionBody = 512 << 10

func (s *Server) connectionError(w http.ResponseWriter, r *http.Request, err error) {
	var invalid registry.InvalidError
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, invalid.Error())
	case errors.Is(err, registry.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, registry.ErrExists), errors.Is(err, registry.ErrFromFile):
		writeError(w, http.StatusConflict, err.Error())
	default:
		s.fail(w, r, err)
	}
}

// savedDetail is what the audit log keeps of a change: which secrets were given, never them.
func savedDetail(c *config.Connection, in registry.Input) map[string]any {
	given := []string{}
	for _, f := range []struct {
		name  string
		value *string
	}{{"password", in.Password}, {"ca_pem", in.CA}, {"cert_pem", in.Cert}, {"key_pem", in.Key}} {
		if f.value != nil {
			given = append(given, f.name)
		}
	}
	address := c.Brokers
	if c.Kind != config.Kafka {
		address = []string{c.URL}
	}
	return map[string]any{"kind": c.Kind, "address": address, "mode": c.Mode, "publish_allowlist": c.PublishAllowlist,
		"min_role_read": c.MinRoleRead, "tls": c.TLS != nil, "secrets_changed": given}
}

func (s *Server) createConnection(w http.ResponseWriter, r *http.Request, sess session) {
	var in registry.Input
	if !readJSON(w, r, maxConnectionBody, &in) {
		return
	}
	c, err := s.conns.Create(r.Context(), in)
	if err != nil {
		s.connectionError(w, r, err)
		return
	}
	s.record(r, sess.user, "connection.create", c.Name, savedDetail(c, in))
	writeJSON(w, http.StatusCreated, toConnection(c, sess.user.Policy()))
}

func (s *Server) updateConnection(w http.ResponseWriter, r *http.Request, sess session) {
	var in registry.Input
	if !readJSON(w, r, maxConnectionBody, &in) {
		return
	}
	c, err := s.conns.Update(r.Context(), r.PathValue("name"), in)
	if err != nil {
		s.connectionError(w, r, err)
		return
	}
	s.changed(c.Name)
	s.record(r, sess.user, "connection.update", c.Name, savedDetail(c, in))
	writeJSON(w, http.StatusOK, toConnection(c, sess.user.Policy()))
}

func (s *Server) deleteConnection(w http.ResponseWriter, r *http.Request, sess session) {
	name := r.PathValue("name")
	if err := s.conns.Delete(r.Context(), name); err != nil {
		s.connectionError(w, r, err)
		return
	}
	s.changed(name)
	s.record(r, sess.user, "connection.delete", name, nil)
	// A new connection of the same name must not inherit them.
	if s.db != nil {
		if _, err := s.db.ExecContext(r.Context(), "DELETE FROM sources WHERE connection = $1", name); err != nil {
			s.fail(w, r, err)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// changed ends whatever still uses the old form of a connection.
func (s *Server) changed(name string) {
	s.mu.Lock()
	p, ok := s.publishers[name]
	delete(s.publishers, name)
	s.mu.Unlock()
	if ok {
		go p.driver.Close() // may wait for the network
	}
	s.streams.CloseConnection(name)
}

// testDraft tries the connection in the form. "?connection=" names the saved one being
// edited, whose secrets fill the fields left empty.
func (s *Server) testDraft(w http.ResponseWriter, r *http.Request, sess session) {
	var in registry.Input
	if !readJSON(w, r, maxConnectionBody, &in) {
		return
	}
	c, err := s.conns.Draft(r.URL.Query().Get("connection"), in)
	if err != nil {
		s.connectionError(w, r, err)
		return
	}
	err = s.check(r.Context(), c)
	detail := savedDetail(c, in)
	detail["ok"] = err == nil
	s.record(r, sess.user, "connection.test", c.Name, detail)
	out := map[string]any{"ok": err == nil}
	if err != nil {
		out["error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}
