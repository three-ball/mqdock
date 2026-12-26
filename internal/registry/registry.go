// Package registry holds the broker connections: the ones from the config file, which are
// read only, and the ones made in the UI, which are stored with their secrets encrypted.
package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/secret"
)

// Sources of a connection.
const (
	File = "file"
	UI   = "ui"
)

// maxPEM is far more than a certificate chain needs.
const maxPEM = 64 << 10

// Errors the caller can act on.
var (
	ErrNotFound = errors.New("no such connection")
	ErrExists   = errors.New("a connection with this name exists already")
	ErrFromFile = errors.New("this connection comes from the config file: change it there")
)

// InvalidError says what is wrong with the input.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

func invalid(format string, args ...any) error { return InvalidError(fmt.Sprintf(format, args...)) }

// Spec is what is stored in clear.
type Spec struct {
	Name             string   `json:"name"`
	Kind             string   `json:"kind"`
	Mode             string   `json:"mode"`
	MinRoleRead      string   `json:"min_role_read"`
	PublishAllowlist []string `json:"publish_allowlist"`
	Address          []string `json:"address"` // host:port; MQTT has exactly one
	TLS              bool     `json:"tls"`
	MQTTVersion      string   `json:"mqtt_version,omitempty"`
	Username         string   `json:"username,omitempty"`
	SASLMechanism    string   `json:"sasl_mechanism,omitempty"` // Kafka with a username
}

// Input is a Spec and its secrets as they come from the UI. A secret left out keeps the
// stored one; an empty one removes it. Nothing here names a file or a variable of the server.
type Input struct {
	Spec
	Password *string `json:"password"`
	CA       *string `json:"ca_pem"`
	Cert     *string `json:"cert_pem"`
	Key      *string `json:"key_pem"`
}

// secrets is what is stored encrypted.
type secrets struct {
	Password string `json:"password,omitempty"`
	CA       string `json:"ca,omitempty"`
	Cert     string `json:"cert,omitempty"`
	Key      string `json:"key,omitempty"`
}

type saved struct {
	spec    Spec
	secrets secrets
	conn    *config.Connection
}

// Options of New.
type Options struct {
	DB   *sql.DB
	File []*config.Connection
	// Key encrypts the secrets. Without one, NoKey says why, and nothing can be saved.
	Key   *secret.Key
	NoKey string
	// Hosts limits where a saved connection may point: names, globs or CIDR blocks. Empty allows all.
	Hosts []string
}

// Registry is safe for concurrent use. A *config.Connection it returns never changes: an
// update makes a new one.
type Registry struct {
	db    *sql.DB
	key   *secret.Key
	hosts []string
	file  []*config.Connection

	mu       sync.RWMutex
	ui       map[string]*saved
	disabled string // why nothing can be saved
	problems []string
}

// Static holds only these connections and saves nothing.
func Static(file []*config.Connection) *Registry {
	return &Registry{file: file, disabled: "saving connections is not set up", ui: map[string]*saved{}}
}

// New loads the saved connections. One that cannot be read is left out and listed in Problems.
func New(ctx context.Context, o Options) (*Registry, error) {
	r := &Registry{db: o.DB, key: o.Key, hosts: o.Hosts, file: o.File, ui: map[string]*saved{}}
	if r.key == nil {
		r.disabled = o.NoKey
	}
	rows, err := readRows(ctx, o.DB)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if slices.ContainsFunc(r.file, func(c *config.Connection) bool { return strings.EqualFold(c.Name, row.name) }) {
			return nil, fmt.Errorf("connection %q is both in the config file and saved in mqdock: rename it in the file", row.name)
		}
		if r.key == nil {
			r.problems = append(r.problems, fmt.Sprintf("connection %q: no master key to read it with", row.name))
			continue
		}
		s, err := r.load(row)
		if err != nil {
			r.problems = append(r.problems, fmt.Sprintf("connection %q: %v", row.name, err))
			// Saving now could mix two keys in one database.
			r.disabled = "the master key does not open the saved connections"
			continue
		}
		r.ui[row.name] = s
	}
	return r, nil
}

// Problems lists the saved connections that New left out.
func (r *Registry) Problems() []string { return r.problems }

// Disabled says why connections cannot be saved, or is empty.
func (r *Registry) Disabled() string { return r.disabled }

// List returns the file connections, then the saved ones by name.
func (r *Registry) List() []*config.Connection {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := slices.Clone(r.file)
	names := make([]string, 0, len(r.ui))
	for name := range r.ui {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		out = append(out, r.ui[name].conn)
	}
	return out
}

// Get returns the named connection, or nil.
func (r *Registry) Get(name string) *config.Connection {
	for _, c := range r.List() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

// Draft builds the connection the input describes without saving it, to test it. With
// existing set, secrets left out are taken from that saved connection, under the rules of Update.
func (r *Registry) Draft(existing string, in Input) (*config.Connection, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var old *saved
	if existing != "" {
		if old = r.ui[existing]; old == nil {
			return nil, ErrNotFound
		}
		in.Name, in.Kind = old.spec.Name, old.spec.Kind
	}
	s, err := r.build(old, in)
	if err != nil {
		return nil, err
	}
	return s.conn, nil
}

// Create saves a new connection.
func (r *Registry) Create(ctx context.Context, in Input) (*config.Connection, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.canSave(); err != nil {
		return nil, err
	}
	taken := func(name string) bool { return strings.EqualFold(name, in.Name) }
	if slices.ContainsFunc(r.file, func(c *config.Connection) bool { return taken(c.Name) }) {
		return nil, ErrExists
	}
	for name := range r.ui {
		if taken(name) {
			return nil, ErrExists
		}
	}
	s, err := r.build(nil, in)
	if err != nil {
		return nil, err
	}
	return s.conn, r.save(ctx, s, `INSERT INTO connections (config, secret, name) VALUES ($1, $2, $3)`)
}

// Update replaces a saved connection. Its name and kind stay.
func (r *Registry) Update(ctx context.Context, name string, in Input) (*config.Connection, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old, err := r.editable(name)
	if err != nil {
		return nil, err
	}
	if err := r.canSave(); err != nil {
		return nil, err
	}
	in.Name, in.Kind = old.spec.Name, old.spec.Kind
	s, err := r.build(old, in)
	if err != nil {
		return nil, err
	}
	return s.conn, r.save(ctx, s, `UPDATE connections SET config = $1, secret = $2 WHERE name = $3`)
}

// Delete removes a saved connection. It needs no key.
func (r *Registry) Delete(ctx context.Context, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.editable(name); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, `DELETE FROM connections WHERE name = $1`, name); err != nil {
		return err
	}
	delete(r.ui, name)
	return nil
}

func (r *Registry) editable(name string) (*saved, error) {
	if s := r.ui[name]; s != nil {
		return s, nil
	}
	if slices.ContainsFunc(r.file, func(c *config.Connection) bool { return c.Name == name }) {
		return nil, ErrFromFile
	}
	return nil, ErrNotFound
}

func (r *Registry) canSave() error {
	if r.disabled != "" {
		return InvalidError(r.disabled)
	}
	return nil
}

// build merges the input with what is stored and checks the result.
func (r *Registry) build(old *saved, in Input) (*saved, error) {
	s := &saved{spec: in.Spec}
	p := &s.spec
	if old != nil {
		s.secrets = old.secrets
	}
	if len(p.Address) == 0 || len(p.Address) > 20 {
		return nil, invalid("give the address as host:port")
	}
	for _, a := range p.Address {
		host, port, err := net.SplitHostPort(a)
		if err != nil || host == "" || port == "" || strings.ContainsAny(a, "/@?# ") {
			return nil, invalid("every address must be host:port")
		}
		if !r.allowed(host) {
			return nil, invalid("the host %q is not in MQDOCK_CONNECTION_HOST_ALLOWLIST", host)
		}
	}
	// A stored secret goes wherever the connection points. If that changes, whoever changes
	// it must know the secret, or they could have it sent to a server of their own.
	moved := old != nil && (!slices.Equal(old.spec.Address, p.Address) || old.spec.TLS != p.TLS ||
		(in.CA != nil && *in.CA != old.secrets.CA))
	for _, f := range []struct {
		in     *string
		stored *string
		what   string
		used   bool
	}{
		// Redis may have a password without a username.
		{in.Password, &s.secrets.Password, "password", p.Username != "" || p.Kind == config.Redis},
		{in.CA, &s.secrets.CA, "CA certificate", p.TLS},
		{in.Cert, &s.secrets.Cert, "client certificate", p.TLS},
		{in.Key, &s.secrets.Key, "client key", p.TLS},
	} {
		switch {
		case !f.used:
			*f.stored = ""
		case f.in != nil:
			if len(*f.in) > maxPEM {
				return nil, invalid("the %s is too large", f.what)
			}
			*f.stored = *f.in
		case moved && *f.stored != "" && (f.stored == &s.secrets.Password || f.stored == &s.secrets.Key):
			return nil, invalid("the address or TLS changed: enter the %s again", f.what)
		}
	}
	if p.Kind != config.Kafka {
		p.SASLMechanism = ""
	}
	if p.Kind != config.MQTT {
		p.MQTTVersion = ""
	}
	if p.Kind != config.Kafka && len(p.Address) != 1 {
		return nil, invalid("%s takes one address", p.Kind)
	}
	conn, err := connect(*p, s.secrets)
	if err != nil {
		return nil, err
	}
	// The drivers read the certificates when they open, without connecting.
	d, err := broker.Open(conn)
	if err != nil {
		return nil, InvalidError(err.Error())
	}
	d.Close()
	// Store the filled-in defaults.
	p.Mode, p.MinRoleRead, p.MQTTVersion = conn.Mode, conn.MinRoleRead, conn.MQTTVersion
	s.conn = conn
	return s, nil
}

func (r *Registry) allowed(host string) bool {
	if len(r.hosts) == 0 {
		return true
	}
	ip := net.ParseIP(host)
	return slices.ContainsFunc(r.hosts, func(pattern string) bool {
		if _, block, err := net.ParseCIDR(pattern); err == nil {
			return ip != nil && block.Contains(ip)
		}
		ok, _ := path.Match(strings.ToLower(pattern), strings.ToLower(host))
		return ok
	})
}

// connect turns a Spec and its secrets into the connection the drivers use.
func connect(p Spec, s secrets) (*config.Connection, error) {
	c := &config.Connection{
		Name: p.Name, Kind: p.Kind, Source: UI, Mode: p.Mode, MinRoleRead: p.MinRoleRead,
		PublishAllowlist: p.PublishAllowlist, MQTTVersion: p.MQTTVersion,
	}
	if p.TLS {
		c.TLS = &config.TLS{CAPEM: s.CA, CertPEM: s.Cert}
		if s.Key != "" {
			c.TLS.KeyPEM = config.NewSecret(s.Key)
		}
	}
	var password *config.Secret
	if s.Password != "" {
		password = config.NewSecret(s.Password)
	}
	switch p.Kind {
	case config.Kafka:
		c.Brokers = p.Address
		if p.Username != "" {
			c.SASL = &config.SASL{Mechanism: p.SASLMechanism, Username: p.Username, Password: password}
		}
	case config.MQTT:
		scheme := "mqtt://"
		if p.TLS {
			scheme = "mqtts://"
		}
		c.URL, c.Username, c.Password = scheme+p.Address[0], p.Username, password
	case config.Redis:
		scheme := "redis://"
		if p.TLS {
			scheme = "rediss://"
		}
		c.URL, c.Username, c.Password = scheme+p.Address[0], p.Username, password
	}
	if _, err := c.Check(); err != nil {
		return nil, InvalidError(err.Error())
	}
	return c, nil
}

// bound ties the encrypted secrets to the row's name and settings, so that neither can be
// changed or swapped in the database without the secrets becoming unreadable.
func bound(name string, spec []byte) []byte { return append([]byte(name+"\n"), spec...) }

func (r *Registry) save(ctx context.Context, s *saved, query string) error {
	spec, err := json.Marshal(s.spec)
	if err != nil {
		return err
	}
	plain, err := json.Marshal(s.secrets)
	if err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, query, string(spec), r.key.Seal(plain, bound(s.spec.Name, spec)), s.spec.Name); err != nil {
		return err
	}
	r.ui[s.spec.Name] = s
	return nil
}

type row struct {
	name   string
	spec   []byte
	secret []byte
}

func readRows(ctx context.Context, db *sql.DB) ([]row, error) {
	rows, err := db.QueryContext(ctx, `SELECT name, config, secret FROM connections ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []row
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.name, &x.spec, &x.secret); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

func (r *Registry) load(x row) (*saved, error) {
	plain, err := r.key.Open(x.secret, bound(x.name, x.spec))
	if err != nil {
		return nil, err
	}
	s := &saved{}
	if err := json.Unmarshal(x.spec, &s.spec); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(plain, &s.secrets); err != nil {
		return nil, err
	}
	s.conn, err = connect(s.spec, s.secrets)
	return s, err
}

// Rotate encrypts every saved secret under a new key, all or none.
func Rotate(ctx context.Context, db *sql.DB, from, to *secret.Key) (int, error) {
	rows, err := readRows(ctx, db)
	if err != nil {
		return 0, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	for _, x := range rows {
		context := bound(x.name, x.spec)
		plain, err := from.Open(x.secret, context)
		if err != nil {
			return 0, fmt.Errorf("connection %q: %w", x.name, err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE connections SET secret = $1 WHERE name = $2`, to.Seal(plain, context), x.name); err != nil {
			return 0, err
		}
	}
	return len(rows), tx.Commit()
}
