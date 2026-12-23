package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// safeBuffer lets a test read the output of a command that is still running.
type safeBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func exec(t *testing.T, stdin string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut safeBuffer
	code = run(t.Context(), args, strings.NewReader(stdin), &out, &errOut)
	return code, out.String(), errOut.String()
}

// Nothing here needs a broker: every case stops before connecting.
func TestPubTailRefusals(t *testing.T) {
	file := filepath.Join(t.TempDir(), "c.yaml")
	yaml := `connections:
- {name: ro, kind: mqtt, url: "mqtt://127.0.0.1:1"}
- {name: rw, kind: mqtt, url: "mqtt://127.0.0.1:1", mode: read-write, publish_allowlist: ["test/#"]}
`
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MQDOCK_CONFIG", file)
	for _, tt := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"pub", "ro", "test/a", "-m", "x"}, 1, "read-only"},
		{[]string{"pub", "rw", "prod/a", "-m", "x"}, 1, "publish_allowlist"},
		{[]string{"pub", "nope", "test/a", "-m", "x"}, 1, `no connection "nope"`},
		{[]string{"pub", "rw", "test/a"}, 2, "exactly one of -m and -f"},
		{[]string{"pub", "rw", "test/a", "-m", "x", "-f", "y"}, 2, "exactly one"},
		{[]string{"pub", "rw", "test/a", "-m", "x", "-qos", "3"}, 2, "-qos"},
		{[]string{"pub", "rw", "test/a", "-m", "x", "-partition", "-2"}, 2, "-partition"},
		{[]string{"pub", "rw", "test/a", "-m", "x", "-H", "novalue"}, 2, "name=value"},
		{[]string{"pub", "rw"}, 2, "Usage:"},
		{[]string{"pub", "-h"}, 0, "Usage:"},
		{[]string{"tail", "rw", "test/a", "-from", "yesterday"}, 2, "-from"},
		{[]string{"tail", "rw", "test/a", "-o", "xml"}, 2, "text or json"},
		{[]string{"tail", "-config", file + ".none", "rw", "t"}, 1, "no such file"},
	} {
		code, stdout, stderr := exec(t, "", tt.args...)
		if code != tt.code || !strings.Contains(stderr, tt.want) || stdout != "" {
			t.Errorf("%q: code %d, stderr %q; want %d and %q", tt.args, code, stderr, tt.code, tt.want)
		}
	}
}

func TestFormat(t *testing.T) {
	m := &broker.Message{
		Topic: "t", Key: []byte("k"), Value: []byte("{\n  \"a\": 1\n}"), Partition: 2, Offset: 7,
		Headers: []broker.Header{{Key: "h", Value: []byte("\x1b[2J")}},
	}
	got := formatText(m, config.Kafka)
	if want := `t [2@7] key=k h="\x1b[2J"  {"a":1}`; !strings.HasSuffix(got, want) {
		t.Errorf("got %q, want suffix %q", got, want)
	}
	// Nothing from a message may reach the terminal as a control character.
	for _, value := range []string{"\x1b]0;x\x07", "a\r\nb", "\u009b2J", "\u202e"} {
		m := &broker.Message{Topic: value, Key: []byte(value), Value: []byte(value), ContentType: value}
		if got := formatText(m, config.MQTT); strings.ContainsAny(got, "\x1b\x07\r\n\u009b\u202e") {
			t.Errorf("%q printed as %q", value, got)
		}
	}
	if got := formatText(&broker.Message{Value: []byte{0xff, 0}}, config.MQTT); !strings.HasSuffix(got, "(2 bytes, hex) ff00") {
		t.Errorf("binary: %q", got)
	}

	var j map[string]any
	if err := json.Unmarshal([]byte(formatJSON(&broker.Message{Value: []byte{0xff}, QoS: 0}, config.MQTT)), &j); err != nil {
		t.Fatal(err)
	}
	if j["value"].(map[string]any)["base64"] != "/w==" || j["qos"] != 0.0 || j["partition"] != nil {
		t.Errorf("json: %v", j)
	}
}

// Against real brokers, with the same MQDOCK_TEST_CONFIG as the driver tests.
func TestPubTail(t *testing.T) {
	file := os.Getenv("MQDOCK_TEST_CONFIG")
	if file == "" {
		t.Skip("set MQDOCK_TEST_CONFIG to run against real brokers")
	}
	suffix := strings.ToLower(rand.Text()[:8])
	for _, tt := range []struct {
		conn, topic string
		pubFlags    []string
		want        string
	}{
		{"mqtt-userpass", "mqdock-test/cli/" + suffix, []string{"-H", "h=v"}, "qos=1 h=v  hello"},
		{"kafka-userpass", "mqdock-test-cli-" + suffix, []string{"-key", "k", "-H", "h=v", "-partition", "0"}, "[0@0] key=k h=v  hello"},
	} {
		t.Run(tt.conn, func(t *testing.T) {
			if strings.HasPrefix(tt.conn, "kafka") {
				createTopic(t, file, tt.conn, tt.topic)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var out, errOut safeBuffer
			done := make(chan int)
			go func() {
				done <- run(ctx, []string{"tail", "-config", file, tt.conn, tt.topic, "-n", "1"}, strings.NewReader(""), &out, &errOut)
			}()
			for !strings.Contains(errOut.String(), "ready") {
				select {
				case code := <-done:
					t.Fatalf("tail exited %d: %s", code, errOut.String())
				case <-time.After(50 * time.Millisecond):
				}
			}
			code, _, stderr := exec(t, "hello", append([]string{"pub", "-config", file, tt.conn, tt.topic, "-f", "-"}, tt.pubFlags...)...)
			if code != 0 {
				t.Fatalf("pub exited %d: %s", code, stderr)
			}
			if code := <-done; code != 0 || !strings.Contains(out.String(), tt.want) {
				t.Errorf("tail exited %d, stdout %q, stderr %q", code, out.String(), errOut.String())
			}

			// Without -n, tail runs until it is interrupted, and that is a success.
			ictx, interrupt := context.WithTimeout(t.Context(), 2*time.Second)
			defer interrupt()
			var errOut2 safeBuffer
			if code := run(ictx, []string{"tail", "-config", file, tt.conn, tt.topic}, strings.NewReader(""), &safeBuffer{}, &errOut2); code != 0 {
				t.Errorf("interrupted tail exited %d: %s", code, errOut2.String())
			}
		})
	}
}

func createTopic(t *testing.T, file, name, topic string) {
	t.Helper()
	conns, err := config.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range conns {
		if c.Name != name {
			continue
		}
		cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...), kgo.SASL(plain.Auth{User: c.SASL.Username, Pass: c.SASL.Password.Reveal()}.AsMechanism()))
		if err != nil {
			t.Fatal(err)
		}
		adm := kadm.NewClient(cl)
		if _, err := adm.CreateTopic(t.Context(), 1, -1, nil, topic); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			defer adm.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := adm.DeleteTopics(ctx, topic); err != nil {
				t.Error(err)
			}
		})
		time.Sleep(time.Second) // let every broker learn about it
		return
	}
	t.Fatalf("no connection %q", name)
}
