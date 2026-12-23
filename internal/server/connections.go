package server

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/registry"
)

const (
	maxPayload     = 1 << 20
	maxTopic       = 1000
	publishTimeout = 30 * time.Second
)

// connectionJSON never has a secret, only whether one is set.
type connectionJSON struct {
	Name             string   `json:"name"`
	Kind             string   `json:"kind"`
	Source           string   `json:"source"` // "file" or "ui"
	Address          []string `json:"address"`
	Mode             string   `json:"mode"`
	PublishAllowlist []string `json:"publish_allowlist"`
	MinRoleRead      string   `json:"min_role_read"`
	TLS              bool     `json:"tls"`
	MQTTVersion      string   `json:"mqtt_version,omitempty"`
	CanPublish       bool     `json:"can_publish"`            // by the caller, on the topics in the allowlist
	Username         string   `json:"username,omitempty"`     // admins only
	PasswordSet      bool     `json:"password_set,omitempty"` // admins only
	SASLMechanism    string   `json:"sasl_mechanism,omitempty"`
	CASet            bool     `json:"ca_set,omitempty"`          // admins only
	ClientCertSet    bool     `json:"client_cert_set,omitempty"` // admins only
}

func toConnection(c *config.Connection, u *policy.User) connectionJSON {
	j := connectionJSON{
		Name: c.Name, Kind: c.Kind, Source: cmp.Or(c.Source, registry.File), Address: c.Brokers,
		Mode: c.Mode, PublishAllowlist: c.PublishAllowlist, MinRoleRead: c.MinRoleRead,
		TLS: c.TLS != nil, MQTTVersion: c.MQTTVersion,
		CanPublish: u.Role >= policy.Editor && c.Mode == config.ReadWrite && len(c.PublishAllowlist) > 0,
	}
	if j.PublishAllowlist == nil {
		j.PublishAllowlist = []string{}
	}
	if c.Kind != config.Kafka {
		if address, err := url.Parse(c.URL); err == nil {
			address.User = nil
			j.Address = []string{address.String()}
			if c.Source == registry.UI {
				j.Address = []string{address.Host} // as the form takes it, which has no database number
			}
			j.TLS = j.TLS || address.Scheme == "mqtts" || address.Scheme == "rediss"
		}
	}
	if u.Role >= policy.Admin {
		j.Username, j.PasswordSet = c.Username, c.Password != nil
		if c.SASL != nil {
			j.Username, j.PasswordSet = c.SASL.Username, c.SASL.Password != nil
			j.SASLMechanism = c.SASL.Mechanism
		}
		if t := c.TLS; t != nil {
			j.CASet = t.CAPEM != "" || t.CAFile != ""
			j.ClientCertSet = t.CertPEM != "" || t.CertFile != ""
		}
	}
	return j
}

// connection returns the named connection if the user may see it. One they may not see looks
// the same as one that does not exist, and the request has then been answered.
func (s *Server) connection(w http.ResponseWriter, name string, u *policy.User) (*config.Connection, bool) {
	c := s.conns.Get(name)
	if c == nil || policy.CanRead(u, c) != nil {
		writeError(w, http.StatusNotFound, registry.ErrNotFound.Error())
		return nil, false
	}
	return c, true
}

func (s *Server) listConnections(w http.ResponseWriter, _ *http.Request, sess session) {
	u := sess.user.Policy()
	out := []connectionJSON{}
	for _, c := range s.conns.List() {
		if policy.CanRead(u, c) == nil {
			out = append(out, toConnection(c, u))
		}
	}
	body := map[string]any{"connections": out}
	if u.Role >= policy.Admin {
		body["save_disabled"] = s.conns.Disabled() // why connections cannot be saved, or ""
	}
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) getConnection(w http.ResponseWriter, r *http.Request, sess session) {
	if c, ok := s.connection(w, r.PathValue("name"), sess.user.Policy()); ok {
		writeJSON(w, http.StatusOK, toConnection(c, sess.user.Policy()))
	}
}

func (s *Server) testConnection(w http.ResponseWriter, r *http.Request, sess session) {
	c, ok := s.connection(w, r.PathValue("name"), sess.user.Policy())
	if !ok {
		return
	}
	err := s.check(r.Context(), c)
	s.record(r, sess.user, "connection.test", c.Name, map[string]any{"ok": err == nil})
	out := map[string]any{"ok": err == nil}
	if err != nil {
		out["error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

type publishRequest struct {
	Topic       string  `json:"topic"`
	Value       string  `json:"value"`        // text
	ValueBase64 string  `json:"value_base64"` // or bytes
	Key         *string `json:"key"`
	Headers     []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"headers"`
	Partition       *int32 `json:"partition"`
	QoS             byte   `json:"qos"`
	Retain          bool   `json:"retain"`
	ContentType     string `json:"content_type"`
	CorrelationData string `json:"correlation_data"`
}

func (p publishRequest) message() (broker.Message, error) {
	m := broker.Message{Topic: p.Topic, Value: []byte(p.Value), QoS: p.QoS, Retained: p.Retain, ContentType: p.ContentType}
	if p.ValueBase64 != "" {
		if p.Value != "" {
			return m, errors.New("give value or value_base64, not both")
		}
		b, err := base64.StdEncoding.DecodeString(p.ValueBase64)
		if err != nil {
			return m, errors.New("value_base64 is not base64")
		}
		m.Value = b
	}
	if p.Key != nil {
		m.Key = []byte(*p.Key)
	}
	if p.CorrelationData != "" {
		m.CorrelationData = []byte(p.CorrelationData)
	}
	for _, h := range p.Headers {
		m.Headers = append(m.Headers, broker.Header{Key: h.Name, Value: []byte(h.Value)})
	}
	size := len(m.Value) + len(m.Key) + len(m.ContentType) + len(m.CorrelationData)
	for _, h := range m.Headers {
		size += len(h.Key) + len(h.Value)
	}
	switch {
	case size > maxPayload:
		return m, errors.New("the message is larger than 1 MiB")
	case len(m.Topic) > maxTopic || !utf8.ValidString(m.Topic) || strings.ContainsFunc(m.Topic, func(r rune) bool { return r < ' ' }):
		return m, errors.New("the topic is too long or has control characters")
	}
	return m, nil
}

// payloadDetail is what the audit log keeps of a payload: never the payload itself.
func payloadDetail(m broker.Message) map[string]any {
	hash := sha256.Sum256(m.Value)
	detail := map[string]any{"size": len(m.Value), "sha256": hex.EncodeToString(hash[:])}
	if m.Retained {
		detail["retain"] = true
	}
	return detail
}

// publish checks the policy, records, and only then sends. Nothing goes out unrecorded.
func (s *Server) publish(w http.ResponseWriter, r *http.Request, sess session) {
	u := sess.user.Policy()
	c, ok := s.connection(w, r.PathValue("name"), u)
	if !ok {
		return
	}
	var in publishRequest
	// Escaping can make the JSON several times the size of the message.
	if !readJSON(w, r, 8*maxPayload, &in) {
		return
	}
	m, err := in.message()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	target := c.Name + " " + m.Topic
	detail := payloadDetail(m)
	if err := policy.CanWrite(u, c, m.Topic); err != nil {
		detail["reason"] = err.Error()
		s.record(r, sess.user, "publish.denied", target, detail)
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	if err := s.audit.Append(r.Context(), entry(sess.user, "publish", target, detail)); err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), publishTimeout)
	defer cancel()
	d, err := s.publisher(c)
	if err == nil {
		err = d.Publish(ctx, m, broker.PublishOpts{Partition: in.Partition})
	}
	if err != nil {
		detail["error"] = err.Error()
		s.record(r, sess.user, "publish.failed", target, detail)
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type publisher struct {
	conn   *config.Connection
	driver broker.Driver
}

// publisher returns the shared driver of a connection. Opening does not connect.
func (s *Server) publisher(c *config.Connection) (broker.Driver, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.publishers == nil {
		return nil, errors.New("the server is stopping")
	}
	old, ok := s.publishers[c.Name]
	if ok && old.conn == c {
		return old.driver, nil
	}
	d, err := s.open(c)
	if err != nil {
		return nil, err
	}
	if ok {
		go old.driver.Close() // may wait for the network
	}
	s.publishers[c.Name] = publisher{c, d}
	return d, nil
}

// Close ends the runs, the streams and the broker connections.
func (s *Server) Close() {
	if s.runner != nil {
		s.runner.Close()
	}
	s.streams.Close()
	s.mu.Lock()
	publishers := s.publishers
	s.publishers = nil
	s.mu.Unlock()
	for name, p := range publishers {
		if err := p.driver.Close(); err != nil {
			s.log.Warn("closing", "connection", name, "error", err)
		}
	}
}
