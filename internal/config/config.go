// Package config reads connections.yaml, the source of "file" connections.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Values of Kind, Mode and MinRoleRead.
const (
	Kafka = "kafka"
	MQTT  = "mqtt"
	Redis = "redis"

	ReadOnly  = "read-only"
	ReadWrite = "read-write"

	Viewer = "viewer"
	Editor = "editor"
)

// Connection is one broker. After Load, the defaults are filled in and paths are absolute.
type Connection struct {
	Name             string   `yaml:"name"`
	Kind             string   `yaml:"kind"`
	Mode             string   `yaml:"mode"`              // default read-only
	PublishAllowlist []string `yaml:"publish_allowlist"` // MQTT topic filters, or globs for Kafka
	MinRoleRead      string   `yaml:"min_role_read"`     // default viewer
	TLS              *TLS     `yaml:"tls"`               // nil means no TLS, except for mqtts URLs

	// Kafka only.
	Brokers []string `yaml:"brokers"`
	SASL    *SASL    `yaml:"sasl"`

	// MQTT and Redis. MQTTVersion is MQTT's own.
	URL         string  `yaml:"url"`          // mqtt[s]://host:port or redis[s]://host:port[/db]
	MQTTVersion string  `yaml:"mqtt_version"` // "5" (default) or "3.1.1"
	Username    string  `yaml:"username"`
	Password    *Secret `yaml:"password"`

	Source string `yaml:"-"` // "ui" for a connection saved in mqdock, else from the file
}

// TLS holds file paths, or the PEM text of a connection saved in mqdock. An empty block
// turns TLS on with the system CA pool.
type TLS struct {
	CAFile   string `yaml:"ca_file"`
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`

	CAPEM   string  `yaml:"-"`
	CertPEM string  `yaml:"-"`
	KeyPEM  *Secret `yaml:"-"`
}

// SASL is the Kafka login.
type SASL struct {
	Mechanism string  `yaml:"mechanism"` // plain, scram-sha-256 or scram-sha-512
	Username  string  `yaml:"username"`
	Password  *Secret `yaml:"password"`
}

// Secret is read from an environment variable or a file, never from the YAML itself.
type Secret struct {
	env, file string
	// A pointer, so that printing a struct that holds a Secret shows an address and not the value.
	value *string
}

// NewSecret holds a value that did not come from the file.
func NewSecret(value string) *Secret { return &Secret{value: &value} }

// Reveal returns the secret. Call it only where the value goes to a broker.
func (s *Secret) Reveal() string {
	if s == nil || s.value == nil {
		return ""
	}
	return *s.value
}

// String keeps the value out of logs.
func (s Secret) String() string { return "[secret]" }

// UnmarshalYAML accepts {env: NAME} or {file: PATH}. Its errors never quote the input.
func (s *Secret) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.MappingNode && len(n.Content) == 2 && n.Content[1].Value != "" {
		switch n.Content[0].Value {
		case "env":
			s.env = n.Content[1].Value
			return nil
		case "file":
			s.file = n.Content[1].Value
			return nil
		}
	}
	return fmt.Errorf("line %d: a secret must be {env: NAME} or {file: PATH}, not written in this file", n.Line)
}

// Load reads and checks the file. Every error names the file and, where it can, the line.
func Load(file string) ([]*Connection, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	conns, err := parse(data, filepath.Dir(file))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return conns, nil
}

// yaml.v3 quotes the offending value in type errors, and that value may be a password.
// Greedy and across lines, because the value may hold a backtick itself.
var quoted = regexp.MustCompile("(?s)`.*`")

func parse(data []byte, dir string) ([]*Connection, error) {
	var doc struct {
		Connections []*Connection `yaml:"connections"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return nil, errors.New(quoted.ReplaceAllString(err.Error(), "value"))
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("only one YAML document is allowed")
	}
	if len(doc.Connections) == 0 {
		return nil, errors.New("no connections defined")
	}
	// A second pass over the node tree, only to find line numbers.
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	nodes := child(root.Content[0], "connections")

	seen := map[string]bool{}
	for i, c := range doc.Connections {
		node := root.Content[0]
		if nodes != nil && i < len(nodes.Content) {
			node = nodes.Content[i]
		}
		fail := func(key, format string, args ...any) error {
			line := node.Line
			if v := child(node, key); v != nil {
				line = v.Line
			}
			return fmt.Errorf("line %d: connection %d: %s", line, i+1, fmt.Sprintf(format, args...))
		}
		if c == nil {
			return nil, fail("", "is empty")
		}
		if key, err := c.Check(); err != nil {
			return nil, fail(key, "%v", err)
		}
		if seen[c.Name] {
			return nil, fail("name", "duplicate name %q", c.Name)
		}
		seen[c.Name] = true
		if key, err := c.resolve(dir); err != nil {
			return nil, fail(key, "%v", err)
		}
	}
	return doc.Connections, nil
}

// child returns the value of key in a mapping node, or nil.
func child(n *yaml.Node, key string) *yaml.Node {
	if n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	for i := 0; n.Kind == yaml.MappingNode && i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// Check fills the defaults and validates the fields. On error it also returns the YAML key at fault.
func (c *Connection) Check() (string, error) {
	if !validName.MatchString(c.Name) {
		return "name", errors.New("name is required: letters, digits, '.', '_' and '-'")
	}
	if c.Mode == "" {
		c.Mode = ReadOnly
	}
	if c.Mode != ReadOnly && c.Mode != ReadWrite {
		return "mode", errors.New("mode must be read-only or read-write")
	}
	if c.MinRoleRead == "" {
		c.MinRoleRead = Viewer
	}
	if c.MinRoleRead != Viewer && c.MinRoleRead != Editor {
		return "min_role_read", errors.New("min_role_read must be viewer or editor")
	}
	if t := c.TLS; t != nil && (t.CertFile == "") != (t.KeyFile == "") {
		return "tls", errors.New("tls needs both cert_file and key_file, or neither")
	}
	if t := c.TLS; t != nil && (t.CertPEM == "") != (t.KeyPEM == nil) {
		return "tls", errors.New("tls needs both the client certificate and its key, or neither")
	}
	switch c.Kind {
	case Kafka:
		return c.checkKafka()
	case MQTT:
		return c.checkMQTT()
	case Redis:
		return c.checkRedis()
	}
	return "kind", errors.New("kind must be kafka, mqtt or redis")
}

func (c *Connection) checkKafka() (string, error) {
	for key, set := range map[string]bool{
		"url": c.URL != "", "mqtt_version": c.MQTTVersion != "",
		"username": c.Username != "", "password": c.Password != nil,
	} {
		if set {
			return key, fmt.Errorf("%s is for mqtt; kafka logs in with sasl", key)
		}
	}
	if len(c.Brokers) == 0 {
		return "brokers", errors.New("kafka needs brokers")
	}
	for _, b := range c.Brokers {
		if host, port, err := net.SplitHostPort(b); err != nil || host == "" || port == "" {
			return "brokers", errors.New("every broker must be host:port")
		}
	}
	if s := c.SASL; s != nil {
		if !slices.Contains([]string{"plain", "scram-sha-256", "scram-sha-512"}, s.Mechanism) {
			return "sasl", errors.New("sasl.mechanism must be plain, scram-sha-256 or scram-sha-512")
		}
		if s.Username == "" || s.Password == nil {
			return "sasl", errors.New("sasl needs username and password")
		}
	}
	for _, p := range c.PublishAllowlist {
		if _, err := path.Match(p, ""); err != nil || p == "" {
			return "publish_allowlist", fmt.Errorf("bad pattern %q", p)
		}
	}
	return "", nil
}

func (c *Connection) checkMQTT() (string, error) {
	if len(c.Brokers) > 0 {
		return "brokers", errors.New("brokers is for kafka; mqtt uses url")
	}
	if c.SASL != nil {
		return "sasl", errors.New("sasl is for kafka; mqtt uses username and password")
	}
	// The URL is never echoed in errors: it could hold a password.
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "mqtt" && u.Scheme != "mqtts") || u.Hostname() == "" || u.Port() == "" {
		return "url", errors.New("url must be mqtt://host:port or mqtts://host:port")
	}
	if u.User != nil {
		return "url", errors.New("put the login in username and password, not in url")
	}
	if u.Scheme == "mqtt" && c.TLS != nil {
		return "tls", errors.New("tls needs an mqtts:// url")
	}
	if c.MQTTVersion == "" {
		c.MQTTVersion = "5"
	}
	if c.MQTTVersion != "5" && c.MQTTVersion != "3.1.1" {
		return "mqtt_version", errors.New(`mqtt_version must be "5" or "3.1.1"`)
	}
	if c.Password != nil && c.Username == "" {
		return "password", errors.New("password needs a username")
	}
	for _, p := range c.PublishAllowlist {
		if !validFilter(p) {
			return "publish_allowlist", fmt.Errorf("bad topic filter %q", p)
		}
	}
	return "", nil
}

func (c *Connection) checkRedis() (string, error) {
	switch {
	case len(c.Brokers) > 0:
		return "brokers", errors.New("brokers is for kafka; redis uses url")
	case c.SASL != nil:
		return "sasl", errors.New("sasl is for kafka; redis uses username and password")
	case c.MQTTVersion != "":
		return "mqtt_version", errors.New("mqtt_version is for mqtt")
	}
	// The URL is never echoed in errors: it could hold a password.
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") || u.Hostname() == "" || u.Port() == "" || u.RawQuery != "" {
		return "url", errors.New("url must be redis://host:port or rediss://host:port, with /N for another database")
	}
	if u.User != nil {
		return "url", errors.New("put the login in username and password, not in url")
	}
	if p := strings.TrimPrefix(u.Path, "/"); p != "" && !regexp.MustCompile(`^[0-9]{1,4}$`).MatchString(p) {
		return "url", errors.New("the path of a redis url is the database number")
	}
	if u.Scheme == "redis" && c.TLS != nil {
		return "tls", errors.New("tls needs a rediss:// url")
	}
	if c.Username != "" && c.Password == nil {
		return "username", errors.New("username needs a password")
	}
	for _, p := range c.PublishAllowlist {
		if _, err := path.Match(p, ""); err != nil || p == "" {
			return "publish_allowlist", fmt.Errorf("bad pattern %q", p)
		}
	}
	return "", nil
}

// validFilter follows MQTT: '+' and '#' fill a whole level, and '#' comes last.
func validFilter(f string) bool {
	levels := strings.Split(f, "/")
	for i, l := range levels {
		if strings.ContainsAny(l, "+#") && l != "+" && (l != "#" || i != len(levels)-1) {
			return false
		}
	}
	return f != ""
}

// resolve reads the secrets and makes the TLS paths absolute. Relative paths start at dir.
func (c *Connection) resolve(dir string) (string, error) {
	abs := func(p string) string {
		if p == "" || filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(dir, p)
	}
	if t := c.TLS; t != nil {
		t.CAFile, t.CertFile, t.KeyFile = abs(t.CAFile), abs(t.CertFile), abs(t.KeyFile)
	}
	key, s := "password", c.Password
	if c.SASL != nil {
		key, s = "sasl", c.SASL.Password
	}
	if s == nil {
		return "", nil
	}
	var value string
	if s.env != "" {
		if value = os.Getenv(s.env); value == "" {
			return key, fmt.Errorf("environment variable %s is not set", s.env)
		}
	} else {
		data, err := os.ReadFile(abs(s.file))
		if err != nil {
			return key, fmt.Errorf("password file: %w", err)
		}
		if value = strings.TrimRight(string(data), "\r\n"); value == "" {
			return key, fmt.Errorf("password file %s is empty", s.file)
		}
	}
	s.value = &value
	return "", nil
}
