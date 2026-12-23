package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/flow"
)

func result() *flow.Result {
	return &flow.Result{
		RunID: "r1", Flow: `a<b"`, StartedAt: time.Now(), Duration: 2 * time.Second,
		Steps: []flow.StepResult{
			{ID: "send", Kind: "publish", Status: flow.Passed, Latency: 3 * time.Millisecond},
			{ID: "in_kafka", Kind: "expect", Status: flow.Failed, Error: "$.a: \x1b[2J <x>\n$.b: not found",
				Message: &broker.Message{Topic: "t", Value: []byte(strings.Repeat("é", 4000))}},
			{ID: "later", Kind: "wait", Status: flow.Skipped},
		},
	}
}

func TestReports(t *testing.T) {
	kinds := []string{"", config.Kafka, ""}
	var text, asJSON, junit bytes.Buffer
	if err := reportText(&text, result(), kinds); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ok    send      publish  3.0 ms", "FAIL  in_kafka", "$.b: not found", "got: ", "FAILED: 1 failed, 1 skipped  (3 steps, 2s)"} {
		if !strings.Contains(text.String(), want) {
			t.Errorf("text lacks %q:\n%.600s", want, text.String())
		}
	}
	if strings.Contains(text.String(), "\x1b") || text.Len() > 6000 {
		t.Errorf("text has a control character or is too long (%d bytes)", text.Len())
	}

	if err := reportJSON(&asJSON, result(), kinds); err != nil {
		t.Fatal(err)
	}
	var j struct {
		Passed bool
		Steps  []struct {
			Status           string
			MessageTruncated bool `json:"message_truncated"`
			Message          struct {
				Partition *int
				Value     struct{ Text string }
			}
		}
	}
	if err := json.Unmarshal(asJSON.Bytes(), &j); err != nil {
		t.Fatal(err)
	}
	s := j.Steps[1]
	if j.Passed || s.Status != "failed" || !s.MessageTruncated || s.Message.Partition == nil ||
		len(s.Message.Value.Text) > maxReportValue || !utf8.ValidString(s.Message.Value.Text) || s.Message.Value.Text == "" {
		t.Errorf("json: %+v", s.Status)
	}

	if err := reportJUnit(&junit, result()); err != nil {
		t.Fatal(err)
	}
	var suite junitSuite
	if err := xml.Unmarshal(junit.Bytes(), &suite); err != nil {
		t.Fatalf("%v:\n%s", err, junit.String())
	}
	if suite.Tests != 3 || suite.Failures != 1 || suite.Skipped != 1 || suite.Name != `a<b"` || suite.Cases[1].Failure == nil ||
		suite.Cases[2].Skipped == nil || strings.Contains(junit.String(), "éé") || strings.Contains(junit.String(), "\x1b") {
		t.Errorf("junit:\n%s", junit.String())
	}
}

func TestRunRefusals(t *testing.T) {
	dir := t.TempDir()
	write := func(name, text string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	conns := write("c.yaml", "connections:\n- {name: ro, kind: mqtt, url: \"mqtt://127.0.0.1:1\"}\n")
	denied := write("f.yaml", "name: f\nsteps:\n- {id: s, publish: {conn: ro, topic: t}}\n")
	broken := write("b.yaml", "name: f\nsteps: []\n")
	for _, tt := range []struct {
		args           []string
		code           int
		stdout, stderr string
	}{
		{[]string{"run", "-config", conns, denied}, 1, "read-only", ""},
		{[]string{"run", denied, "-config", conns, "-o", "junit"}, 1, `failures="1"`, ""},
		{[]string{"run", "-config", conns, broken}, 1, "", "no steps"},
		{[]string{"run", "-config", conns, dir + "/none.yaml"}, 1, "", "no such file"},
		{[]string{"run", "-config", conns, denied, "-o", "xml"}, 2, "", "text, json or junit"},
		{[]string{"run"}, 2, "", "<flow.yaml>"},
	} {
		code, stdout, stderr := exec(t, "", tt.args...)
		if code != tt.code || !strings.Contains(stdout, tt.stdout) || !strings.Contains(stderr, tt.stderr) ||
			(tt.stdout == "") != (stdout == "") || (tt.stderr == "") != (stderr == "") {
			t.Errorf("%q: code %d, stdout %q, stderr %q", tt.args, code, stdout, stderr)
		}
	}
}

// The sample files of the README must stay loadable, and name the same connections.
func TestExamples(t *testing.T) {
	f, err := flow.Load("../../examples/telemetry.yaml")
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.Render()
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{"../../examples/connections.yaml", "../../examples/connections.docker.yaml"} {
		conns, err := config.Load(file)
		if err != nil {
			t.Fatal(err)
		}
		names := map[string]bool{}
		for _, c := range conns {
			names[c.Name] = true
		}
		for _, s := range run.Steps {
			if s.Publish != nil && !names[s.Publish.Conn] || s.Expect != nil && !names[s.Expect.Conn] {
				t.Errorf("%s lacks the connection of step %s", file, s.ID)
			}
		}
	}
}
