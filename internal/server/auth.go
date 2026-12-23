package server

import (
	"errors"
	"net"
	"net/http"

	"github.com/three-ball/mqdock/internal/auth"
)

const cookieName = "mqdock_session"

type userJSON struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
	Role     string `json:"role"`
	Disabled bool   `json:"disabled"`
}

func toUser(u auth.User) userJSON { return userJSON{u.ID, u.Username, u.Role, u.Disabled} }

// cookie returns the session cookie; maxAge below zero deletes it.
func (s *Server) cookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name: cookieName, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil || s.secureCookie,
	}
}

// remoteHost is the address of the client, or of the proxy in front of us. Forwarding headers
// are not trusted: anyone can send them.
func remoteHost(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if !readJSON(w, r, 4<<10, &in) {
		return
	}
	token, u, err := s.auth.Login(r.Context(), in.Username, in.Password, remoteHost(r))
	switch {
	case errors.Is(err, auth.ErrBadLogin):
		// Only attempts that reach the password check are recorded, so a flood of refused
		// ones cannot fill the database.
		s.record(r, u, "auth.login_failed", "", map[string]any{"address": remoteHost(r)})
		writeError(w, http.StatusUnauthorized, err.Error())
		return
	case errors.Is(err, auth.ErrLocked):
		writeError(w, http.StatusTooManyRequests, err.Error())
		return
	case err != nil:
		s.fail(w, r, err)
		return
	}
	// A new session on every sign-in; the one this browser had ends.
	if old, err := r.Cookie(cookieName); err == nil {
		s.streams.CloseSession(old.Value)
		if err := s.auth.Logout(r.Context(), old.Value); err != nil {
			s.log.Error("ending the old session", "error", err)
		}
	}
	s.record(r, u, "auth.login", "", map[string]any{"address": remoteHost(r)})
	http.SetCookie(w, s.cookie(r, token, int(auth.SessionTTL.Seconds())))
	writeJSON(w, http.StatusOK, toUser(u))
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request, sess session) {
	if err := s.auth.Logout(r.Context(), sess.token); err != nil {
		s.fail(w, r, err)
		return
	}
	s.streams.CloseSession(sess.token)
	s.record(r, sess.user, "auth.logout", "", nil)
	http.SetCookie(w, s.cookie(r, "", -1))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) me(w http.ResponseWriter, _ *http.Request, sess session) {
	writeJSON(w, http.StatusOK, toUser(sess.user))
}
