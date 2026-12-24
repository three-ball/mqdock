// Package wire is the JSON form of a message, shared by the command line and the API.
package wire

import (
	"encoding/base64"
	"time"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// Bytes holds bytes as text when they are UTF-8, and as base64 otherwise.
type Bytes struct {
	Text   *string `json:"text,omitempty"`
	Base64 string  `json:"base64,omitempty"`
}

// ToBytes is nil for nil.
func ToBytes(b []byte) *Bytes {
	if b == nil {
		return nil
	}
	if utf8.Valid(b) {
		s := string(b)
		return &Bytes{Text: &s}
	}
	return &Bytes{Base64: base64.StdEncoding.EncodeToString(b)}
}

// Header of a message.
type Header struct {
	Name  string `json:"name"`
	Value *Bytes `json:"value"`
}

// Message as JSON.
type Message struct {
	ReceivedAt      time.Time  `json:"received_at"`
	BrokerTime      *time.Time `json:"broker_time,omitempty"`
	Topic           string     `json:"topic"`
	Partition       *int32     `json:"partition,omitempty"`
	Offset          *int64     `json:"offset,omitempty"`
	QoS             *byte      `json:"qos,omitempty"`
	Retained        bool       `json:"retained,omitempty"`
	Key             *Bytes     `json:"key,omitempty"`
	Headers         []Header   `json:"headers,omitempty"`
	ContentType     string     `json:"content_type,omitempty"`
	CorrelationData *Bytes     `json:"correlation_data,omitempty"`
	Value           *Bytes     `json:"value"`
	Decoded         string     `json:"decoded,omitempty"` // the value as JSON, by its schema
	DecodedAs       string     `json:"decoded_as,omitempty"`
	DecodeError     string     `json:"decode_error,omitempty"`
}

// FromBroker converts a message; kind says which of its fields mean something.
func FromBroker(m *broker.Message, kind string) Message {
	j := Message{
		ReceivedAt: m.ReceivedAt, Topic: m.Topic, Retained: m.Retained, ContentType: m.ContentType,
		Key: ToBytes(m.Key), CorrelationData: ToBytes(m.CorrelationData), Value: ToBytes(m.Value),
		Decoded: string(m.Decoded), DecodedAs: m.DecodedAs, DecodeError: m.DecodeError,
	}
	if j.Value == nil {
		j.Value = ToBytes([]byte{})
	}
	if !m.BrokerTime.IsZero() {
		j.BrokerTime = &m.BrokerTime
	}
	switch kind {
	case config.Kafka:
		j.Partition, j.Offset = &m.Partition, &m.Offset
	case config.MQTT:
		j.QoS = &m.QoS
	}
	for _, h := range m.Headers {
		j.Headers = append(j.Headers, Header{h.Key, ToBytes(h.Value)})
	}
	return j
}

// Shorten cuts a payload larger than max, keeping text valid UTF-8, and reports whether it did.
func Shorten(m *broker.Message, max int) (*broker.Message, bool) {
	if len(m.Value) <= max && len(m.Decoded) <= max {
		return m, false
	}
	short := *m
	if len(short.Decoded) > max {
		short.Decoded = nil // half a JSON document reads as nothing
	}
	if len(m.Value) <= max {
		return &short, true
	}
	end := max
	for i := 0; i < utf8.UTFMax && end > 0 && utf8.Valid(m.Value) && !utf8.RuneStart(m.Value[end]); i++ {
		end--
	}
	short.Value = m.Value[:end]
	return &short, true
}
