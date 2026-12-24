// Package broker publishes and subscribes on the supported message queues.
// It does not check permissions: callers go through package policy first.
package broker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/three-ball/mqdock/internal/config"
)

// Header of a message. Kafka allows repeated keys and binary values.
type Header struct {
	Key   string
	Value []byte
}

// Message as published or received.
type Message struct {
	Topic     string
	Key       []byte // Kafka only; nil means no key
	Value     []byte
	Headers   []Header
	Partition int32 // Kafka, received messages
	Offset    int64 // Kafka, received messages
	QoS       byte  // MQTT only
	Retained  bool  // MQTT only
	// MQTT 5 only, like Headers on MQTT (user properties, text values).
	ContentType     string
	CorrelationData []byte
	BrokerTime      time.Time // the record timestamp, zero if the broker has none
	ReceivedAt      time.Time // when mqdock got it; ordering and latency use this one

	// Set when a schema is mapped to the topic. Value keeps the bytes as they arrived.
	Decoded     []byte // the payload as JSON
	DecodedAs   string // the message type
	DecodeError string
}

// Payload is what a person reads and a flow matches: the decoded form when there is one.
func (m *Message) Payload() []byte {
	if m.Decoded != nil {
		return m.Decoded
	}
	return m.Value
}

// Status of the connection behind a subscription.
type Status int

// Ready is always the first event: anything published after it will be received.
const (
	Ready Status = iota + 1
	Disconnected
	Reconnected
)

// StateChange reports a new Status.
type StateChange struct {
	Status Status
	Err    error
	At     time.Time
}

// Event holds exactly one of Message or State.
type Event struct {
	Message *Message
	State   *StateChange
}

// Start says where a Kafka subscription begins. Other brokers only have Latest.
type Start int

// The zero value is Latest.
const (
	Latest Start = iota
	Earliest
	AtOffset
	AtTime
)

// Selector says what to subscribe to.
type Selector struct {
	Topic        string
	From         Start
	Offset       int64     // with AtOffset, applied to every partition
	Time         time.Time // with AtTime
	SkipRetained bool      // MQTT only
}

// PublishOpts are the settings of one publish that are not part of the message.
type PublishOpts struct {
	Partition *int32 // Kafka only; nil lets the key decide
}

// Driver is one broker connection.
type Driver interface {
	Publish(ctx context.Context, m Message, opt PublishOpts) error
	// Subscribe fails at once on errors that a retry cannot fix, such as a wrong password
	// or a missing topic. The channel closes when ctx ends or the driver is closed, and also
	// after a Disconnected event that carries an error no reconnect can fix.
	Subscribe(ctx context.Context, sel Selector) (<-chan Event, error)
	Close() error
}

// KeyValue is what a Redis key holds.
type KeyValue struct {
	Exists    bool
	Type      string
	TTL       time.Duration // 0 means it does not expire
	Value     []byte        // of a string
	Fields    []Header      // of a hash
	Truncated bool
}

// KeyReader is a Driver that can also read keys. Only Redis is one.
type KeyReader interface {
	ReadKey(ctx context.Context, key string) (KeyValue, error)
}

// Open returns the driver for the connection's kind. It does not connect yet.
func Open(c *config.Connection) (Driver, error) {
	switch c.Kind {
	case config.Kafka:
		return NewKafka(c)
	case config.MQTT:
		return NewMQTT(c)
	case config.Redis:
		return NewRedis(c)
	}
	return nil, fmt.Errorf("connection %q: unsupported kind %q", c.Name, c.Kind)
}

// Check connects and logs in to the broker, then closes again.
func Check(ctx context.Context, c *config.Connection) error {
	d, err := Open(c)
	if err != nil {
		return err
	}
	defer d.Close()
	switch d := d.(type) {
	case *Kafka:
		_, err = d.client(ctx)
	case *MQTT:
		_, err = d.client(ctx)
	case *Redis:
		err = d.check(ctx)
	default:
		err = fmt.Errorf("connection %q: cannot be tested", c.Name)
	}
	return err
}

// tlsConfig returns nil when the connection does not use TLS.
func tlsConfig(t *config.TLS) (*tls.Config, error) {
	if t == nil {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	pem := []byte(t.CAPEM)
	if t.CAFile != "" {
		var err error
		if pem, err = os.ReadFile(t.CAFile); err != nil {
			return nil, fmt.Errorf("ca_file: %w", err)
		}
	}
	if len(pem) > 0 {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("CA certificate: no certificate found in the PEM")
		}
	}
	if t.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(t.CertFile, t.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	if t.CertPEM != "" {
		cert, err := tls.X509KeyPair([]byte(t.CertPEM), []byte(t.KeyPEM.Reveal()))
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
