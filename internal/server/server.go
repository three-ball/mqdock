// Package server is the HTTP side of "mqdock serve".
package server

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/client"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/library"
	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/registry"
	"github.com/three-ball/mqdock/internal/runner"
	"github.com/three-ball/mqdock/internal/schema"
)

// Options of the server.
type Options struct {
	Auth  *auth.Service
	Audit *audit.Log
	// Registry holds the connections. Nil means one with Connections only, saving nothing.
	Registry    *registry.Registry
	Connections []*config.Connection
	// Templates, Flows and Runner serve the saved payloads and test flows; all three or none.
	DB        *sql.DB // for the saved sources
	Templates *library.Shelf
	Flows     *library.Shelf
	Runner    *runner.Runner
	// Env looks up the variables that templates and flows may read. Nil means none.
	Env func(name string) (string, bool)
	// Open and Check reach the brokers; nil means package broker.
	Open  func(*config.Connection) (broker.Driver, error)
	Check func(context.Context, *config.Connection) error
	// SecureCookie marks the session cookie Secure when TLS ends at a proxy in front.
	SecureCookie bool
	Log          *slog.Logger // nil discards
	// UI holds the built web pages, index.html at its root; nil serves none.
	UI fs.FS
	// Schemas decodes Protobuf payloads; nil leaves them as bytes.
	Schemas *schema.Store
}

// Server routes the requests.
type Server struct {
	auth         *auth.Service
	audit        *audit.Log
	secureCookie bool
	log          *slog.Logger
	mux          *http.ServeMux

	conns *registry.Registry
	open  func(*config.Connection) (broker.Driver, error)
	check func(context.Context, *config.Connection) error

	db        *sql.DB // the saved sources; nil leaves them out
	templates *library.Shelf
	flows     *library.Shelf
	runner    *runner.Runner
	env       func(string) (string, bool)
	clients   atomic.Int64 // broker clients open now

	streams   *client.Manager
	heartbeat time.Duration
	schemas   *schema.Store

	mu         sync.Mutex
	publishers map[string]publisher // one per connection, shared by all users
}

// New builds the handler.
func New(o Options) *Server {
	s := &Server{auth: o.Auth, audit: o.Audit, secureCookie: o.SecureCookie, log: o.Log, mux: http.NewServeMux(),
		conns: o.Registry, open: o.Open, check: o.Check, publishers: map[string]publisher{}}
	if s.conns == nil {
		s.conns = registry.Static(o.Connections)
	}
	if s.open == nil {
		s.open = broker.Open
	}
	if s.check == nil {
		s.check = broker.Check
	}
	s.open = s.counted(s.open)
	if s.schemas = o.Schemas; s.schemas != nil {
		open := s.open
		s.open = func(c *config.Connection) (broker.Driver, error) {
			d, err := open(c)
			if err != nil {
				return nil, err
			}
			return s.schemas.Wrap(c.Name, c.Kind, d), nil
		}
	}
	s.templates, s.flows, s.runner, s.env = o.Templates, o.Flows, o.Runner, o.Env
	s.db = o.DB
	s.streams, s.heartbeat = client.New(s.open), 15*time.Second
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	s.mux.HandleFunc("POST /api/auth/login", s.login)
	s.mux.Handle("GET /", pages(o.UI))
	s.handle("POST /api/auth/logout", policy.Viewer, s.logout)
	s.handle("GET /api/auth/me", policy.Viewer, s.me)
	s.handle("GET /api/users", policy.Admin, s.listUsers)
	s.handle("POST /api/users", policy.Admin, s.createUser)
	s.handle("PATCH /api/users/{id}", policy.Admin, s.updateUser)
	s.handle("GET /api/audit", policy.Admin, s.listAudit)
	s.handle("GET /api/connections", policy.Viewer, s.listConnections)
	s.handle("GET /api/connections/{name}", policy.Viewer, s.getConnection)
	s.handle("POST /api/connections", policy.Admin, s.createConnection)
	s.handle("PUT /api/connections/{name}", policy.Admin, s.updateConnection)
	s.handle("DELETE /api/connections/{name}", policy.Admin, s.deleteConnection)
	// For a connection as it is in the form, saved or not.
	s.handle("POST /api/connection-test", policy.Admin, s.testDraft)
	s.handle("GET /api/connections/{name}/key", policy.Viewer, s.readKey)
	s.handle("POST /api/connections/{name}/test", policy.Admin, s.testConnection)
	// Viewers reach the handler so that their refused attempts are recorded.
	s.handle("POST /api/connections/{name}/publish", policy.Viewer, s.publish)
	if s.runner != nil {
		s.libraryRoutes()
	}
	if s.db != nil {
		s.sourceRoutes()
		s.viewRoutes()
	}
	if s.schemas != nil {
		s.schemaRoutes()
	}
	s.handle("POST /api/streams", policy.Viewer, s.newStream)
	s.handle("DELETE /api/streams/{id}", policy.Viewer, s.closeStream)
	s.handle("GET /api/streams/{id}/events", policy.Viewer, s.events)
	s.handle("POST /api/streams/{id}/tails", policy.Viewer, s.addTail)
	s.handle("DELETE /api/streams/{id}/tails/{tail}", policy.Viewer, s.removeTail)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	// Messages come from other people: only our own files may run, and nothing may frame us.
	h.Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet && r.Method != http.MethodHead && !sameOrigin(r) {
		writeError(w, http.StatusForbidden, "cross-site request refused: send a matching Origin and the X-MQDOCK-CSRF header")
		return
	}
	s.mux.ServeHTTP(w, r)
}

// sameOrigin reports whether a request that changes something comes from our own pages.
// Both checks are needed by the requirements: the Origin must name this host exactly, and the
// custom header cannot be sent cross-site without a CORS permission that we never give.
func sameOrigin(r *http.Request) bool {
	o, err := url.Parse(r.Header.Get("Origin"))
	if err != nil || r.Header.Get("X-MQDOCK-CSRF") == "" || o.Host != r.Host {
		return false
	}
	// With our own TLS the origin must be https. Behind a proxy we cannot know its scheme.
	return o.Scheme == "https" || (o.Scheme == "http" && r.TLS == nil)
}

// session is who is asking.
type session struct {
	user    auth.User
	token   string
	expires time.Time
}

// handle registers a route for signed-in users of at least the given role.
func (s *Server) handle(pattern string, min policy.Role, h func(http.ResponseWriter, *http.Request, session)) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie(cookieName)
		if err != nil {
			writeError(w, http.StatusUnauthorized, auth.ErrNoSession.Error())
			return
		}
		u, expires, err := s.auth.Session(r.Context(), c.Value)
		switch {
		case errors.Is(err, auth.ErrNoSession):
			writeError(w, http.StatusUnauthorized, err.Error())
		case err != nil:
			s.fail(w, r, err)
		case u.Policy().Role < min:
			writeError(w, http.StatusForbidden, "your role does not allow this")
		default:
			h(w, r, session{u, c.Value, expires})
		}
	})
}

// fail reports an error of ours: the details go to the log, not to the client.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "something went wrong on the server")
}

// readJSON decodes a body of at most limit bytes. It answers the request itself on failure.
func readJSON(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "the body must be application/json")
		return false
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	d.DisallowUnknownFields()
	err := d.Decode(v)
	if err == nil && d.Decode(&struct{}{}) != io.EOF {
		err = errors.New("more than one value")
	}
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		writeError(w, http.StatusRequestEntityTooLarge, "the request is too large")
	case err != nil:
		writeError(w, http.StatusBadRequest, "the body is not the JSON expected here")
	}
	return err == nil
}

// writeJSON answers with a JSON body.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // the client has gone if this fails
}

// writeError answers {"error": message}. The message is shown to the user.
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// Serve listens on addr until ctx ends, then lets requests in flight finish.
// Request contexts end with ctx, which is how long-lived streams learn to stop.
func Serve(ctx context.Context, addr string, certFile, keyFile string, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		// No WriteTimeout: event streams stay open.
	}
	secure := certFile != "" || keyFile != ""
	if secure {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return err
		}
		srv.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if tcp, ok := l.Addr().(*net.TCPAddr); ok && !secure && !tcp.IP.IsLoopback() {
		log.Warn("plain HTTP on a non-loopback address: put a TLS proxy in front, or set MQDOCK_TLS_CERT_FILE and MQDOCK_TLS_KEY_FILE")
	}
	scheme := "http"
	if secure {
		scheme = "https"
	}
	log.Info("listening", "url", scheme+"://"+l.Addr().String())

	done := make(chan error, 1)
	go func() {
		if secure {
			done <- srv.ServeTLS(l, "", "")
		} else {
			done <- srv.Serve(l)
		}
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(stop); err != nil {
		srv.Close()
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
