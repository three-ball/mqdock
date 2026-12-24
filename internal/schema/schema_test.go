package schema

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/store"
)

// The shape of TR-369: an envelope with a oneof, whose bytes hold a second message.
const record = `syntax = "proto3";
package demo_record;
message Record {
  string from_id = 1;
  oneof record_type { Plain plain = 7; Other other = 8; }
}
message Plain { bytes payload = 2; }
message Other { string reason = 1; }
`

const msg = `syntax = "proto3";
package demo;
import "common/head.proto";
message Msg { Header header = 1; oneof body { string request = 2; string response = 3; } }
`

const head = `syntax = "proto3";
package demo;
message Header { string msg_id = 1; }
`

func encode(t *testing.T, s *Store, name, text string) []byte {
	t.Helper()
	md, err := message(s.types, name)
	if err != nil {
		t.Fatal(err)
	}
	m := dynamicpb.NewMessage(md)
	if err := protojson.Unmarshal([]byte(text), m); err != nil {
		t.Fatal(err)
	}
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDecodeEnvelope(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := Load(db)
	if err != nil {
		t.Fatal(err)
	}
	for name, source := range map[string]string{
		"../x.proto": head, "x.txt": head,
		"bad.proto":  "not proto",
		"disk.proto": `syntax = "proto3"; import "/etc/hostname";`,
	} {
		if err := s.Upload(ctx, map[string]string{name: source}); !errors.Is(err, ErrInvalid) {
			t.Error(name, err)
		}
	}
	if err := s.Upload(ctx, map[string]string{"record.proto": record, "msg.proto": msg, "head.proto": head}); err != nil {
		t.Fatal(err)
	}
	d := Decoder{Connection: "emqx", Pattern: "usp/#", Type: "demo_record.Record", Nested: []Nested{{"plain.payload", "demo.Msg"}}}
	if _, err := s.Save(ctx, Decoder{Connection: "emqx", Pattern: "x", Type: "demo_record.Record", Nested: []Nested{{"from_id", "demo.Msg"}}}); !errors.Is(err, ErrInvalid) {
		t.Error("a text field taken as bytes:", err)
	}
	if _, err := s.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, "msg.proto"); !errors.Is(err, ErrInvalid) {
		t.Error("removed a file a decoder needs:", err)
	}

	inner := encode(t, s, "demo.Msg", `{"header":{"msg_id":"m-1"},"request":"get"}`)
	wrapped, _ := json.Marshal(map[string]any{"from_id": "agent", "plain": map[string]any{"payload": inner}})
	// What was saved is compiled again on the next start.
	if s, err = Load(db); err != nil {
		t.Fatal(err)
	}
	m := &broker.Message{Topic: "usp/a/b", Value: encode(t, s, "demo_record.Record", string(wrapped))}
	s.Decode("emqx", config.MQTT, m)
	var got struct {
		From  string `json:"from_id"`
		Plain struct {
			Payload struct {
				Header struct {
					ID string `json:"msg_id"`
				}
				Request string
			}
		}
	}
	if err := json.Unmarshal(m.Decoded, &got); err != nil || m.DecodeError != "" {
		t.Fatal(err, m.DecodeError)
	}
	if got.From != "agent" || got.Plain.Payload.Header.ID != "m-1" || got.Plain.Payload.Request != "get" {
		t.Errorf("%s", m.Decoded)
	}
	junk := &broker.Message{Topic: "usp/a", Value: []byte{0xff, 0xff}}
	s.Decode("emqx", config.MQTT, junk)
	other := &broker.Message{Topic: "else", Value: []byte("x")}
	s.Decode("emqx", config.MQTT, other)
	if junk.DecodeError == "" || junk.Decoded != nil || other.DecodedAs != "" {
		t.Error(junk.DecodeError, other.DecodedAs)
	}
}
