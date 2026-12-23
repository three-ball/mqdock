package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
	"github.com/three-ball/mqdock/internal/store"
)

const pw = "correct horse battery"

type env struct {
	t    *testing.T
	s    *Server
	auth *auth.Service
}

// newEnv is a server with one user per role, named after it.
func newEnv(t *testing.T, set func(*Options)) *env {
	t.Helper()
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	a := auth.New(db)
	for _, role := range []string{"viewer", "editor", "admin"} {
		if _, err := a.Create(context.Background(), role, pw, role); err != nil {
			t.Fatal(err)
		}
	}
	o := Options{Auth: a, Audit: audit.New(db)}
	if set != nil {
		set(&o)
	}
	return &env{t, New(o), a}
}

// request is as a browser on our own page sends it; change edits it before it is served.
func (e *env) request(cookie *http.Cookie, method, path, body string, change ...func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://mqdock.test"+path, strings.NewReader(body))
	r.Header.Set("Origin", "http://mqdock.test")
	r.Header.Set("X-MQDOCK-CSRF", "1")
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if cookie != nil {
		r.AddCookie(cookie)
	}
	for _, c := range change {
		c(r)
	}
	w := httptest.NewRecorder()
	e.s.ServeHTTP(w, r)
	return w
}

// login returns the session cookie of a user.
func (e *env) login(name string) *http.Cookie {
	e.t.Helper()
	w := e.request(nil, "POST", "/api/auth/login", `{"username":"`+name+`","password":"`+pw+`"}`)
	if w.Code != 200 || len(w.Result().Cookies()) != 1 {
		e.t.Fatalf("login: %d %s", w.Code, w.Body)
	}
	return w.Result().Cookies()[0]
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) (v T) {
	t.Helper()
	if err := json.NewDecoder(w.Body).Decode(&v); err != nil {
		t.Fatalf("%d: %v", w.Code, err)
	}
	return v
}

func TestSignIn(t *testing.T) {
	e := newEnv(t, nil)
	c := e.login("editor")
	if !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Secure || c.MaxAge != 12*3600 || c.Path != "/" {
		t.Errorf("cookie: %+v", c)
	}
	if w := e.request(c, "GET", "/api/auth/me", ""); w.Code != 200 || decode[userJSON](t, w).Role != "editor" {
		t.Error("me:", w.Code)
	}
	// A second sign-in in the same browser ends the first session.
	w := e.request(c, "POST", "/api/auth/login", `{"username":"admin","password":"`+pw+`"}`)
	next := w.Result().Cookies()[0]
	if w := e.request(c, "GET", "/api/auth/me", ""); w.Code != 401 {
		t.Error("old session:", w.Code)
	}
	if w := e.request(next, "POST", "/api/auth/logout", ""); w.Code != 204 || w.Result().Cookies()[0].MaxAge >= 0 {
		t.Error("logout:", w.Code)
	}
	if w := e.request(next, "GET", "/api/auth/me", ""); w.Code != 401 {
		t.Error("after logout:", w.Code)
	}

	secure := newEnv(t, func(o *Options) { o.SecureCookie = true })
	if !secure.login("viewer").Secure {
		t.Error("SecureCookie ignored")
	}
}

func TestRefusals(t *testing.T) {
	e := newEnv(t, nil)
	c := e.login("viewer")
	good := `{"username":"viewer","password":"` + pw + `"}`
	header := func(k, v string) func(*http.Request) {
		return func(r *http.Request) { r.Header.Set(k, v) }
	}
	tests := []struct {
		name   string
		cookie *http.Cookie
		body   string
		change func(*http.Request)
		want   int
	}{
		{"no Origin", nil, good, header("Origin", ""), 403},
		{"other Origin", nil, good, header("Origin", "http://evil.test"), 403},
		{"other port", nil, good, header("Origin", "http://mqdock.test:81"), 403},
		{"odd scheme", nil, good, header("Origin", "ftp://mqdock.test"), 403},
		{"no CSRF header", nil, good, header("X-MQDOCK-CSRF", ""), 403},
		{"form post", nil, good, header("Content-Type", "text/plain"), 415},
		{"wrong password", nil, `{"username":"viewer","password":"nope nope nope"}`, header("A", "b"), 401},
		{"unknown field", nil, `{"username":"viewer","role":"admin"}`, header("A", "b"), 400},
		{"two values", nil, good + good, header("A", "b"), 400},
		{"too large", nil, `{"username":"` + strings.Repeat("a", 5000) + `"}`, header("A", "b"), 413},
	}
	for _, tt := range tests {
		w := e.request(tt.cookie, "POST", "/api/auth/login", tt.body, tt.change)
		if w.Code != tt.want || len(w.Result().Cookies()) != 0 {
			t.Errorf("%s: %d %s", tt.name, w.Code, w.Body)
		}
	}
	if w := e.request(nil, "GET", "/api/auth/me", ""); w.Code != 401 {
		t.Error("no cookie:", w.Code)
	}
	if w := e.request(&http.Cookie{Name: cookieName, Value: "guess"}, "GET", "/api/auth/me", ""); w.Code != 401 {
		t.Error("made-up cookie:", w.Code)
	}
	if w := e.request(c, "POST", "/api/auth/logout", "", header("Origin", "http://evil.test")); w.Code != 403 {
		t.Error("cross-site logout:", w.Code)
	}
	for range 10 {
		e.request(nil, "POST", "/api/auth/login", `{"username":"admin","password":"nope nope nope"}`)
	}
	w := e.request(nil, "POST", "/api/auth/login", `{"username":"admin","password":"`+pw+`"}`)
	if body, _ := io.ReadAll(w.Body); w.Code != 429 || !strings.Contains(string(body), "15 minutes") {
		t.Errorf("lockout: %d %s", w.Code, body)
	}
}
