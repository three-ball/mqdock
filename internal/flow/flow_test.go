package flow

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
)

func TestSampleFlow(t *testing.T) {
	f, err := Load("../../examples/telemetry.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a, err := f.Render()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := f.Render()
	if a.ID == b.ID || a.Steps[0].Publish.Topic == b.Steps[0].Publish.Topic {
		t.Error("two runs share values")
	}
	mac := strings.Split(a.Steps[0].Publish.Topic, "/")[2]
	m, opt := a.Steps[0].Publish.Message()
	expect := a.Steps[1].Expect
	if len(mac) != 12 || *expect.Match.Key != mac || m.QoS != 1 || opt.Partition != nil || a.Timeout != 30*time.Second || expect.Within != 2*time.Second {
		t.Errorf("mac %q, message %+v, expect %+v", mac, m, expect)
	}
	// What the flow publishes is what it expects to read back.
	got := &broker.Message{Key: []byte(mac), Value: m.Value}
	if !expect.Matches(got) {
		t.Error("own message does not match")
	}
	if err := expect.Check(got); err != nil {
		t.Error(err)
	}
	if expect.Matches(&broker.Message{Key: []byte("other"), Value: m.Value}) || expect.Matches(&broker.Message{Value: m.Value}) {
		t.Error("another device's message matches")
	}
	if err := expect.Check(&broker.Message{Value: []byte(`{"run":"x"}`)}); err == nil ||
		!strings.Contains(err.Error(), "$.rssi") || !strings.Contains(err.Error(), "$.run") {
		t.Errorf("want both failures, got %v", err)
	}
}

func write(t *testing.T, text string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "flow.yaml")
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// expectStep loads a flow with one expect step that has the given match and assert.
func expectStep(t *testing.T, fields string) *Expect {
	t.Helper()
	f, err := Load(write(t, "name: f\nvars: {id: d1}\nsteps:\n- id: e\n  expect:\n    conn: c\n    topic: t\n"+fields))
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.Render()
	if err != nil {
		t.Fatal(err)
	}
	return run.Steps[0].Expect
}

func TestMatch(t *testing.T) {
	msg := &broker.Message{
		Key:     []byte("d1"),
		Value:   []byte(`{"dev":"d1","n":1,"big":9007199254740993,"list":[{"a b":true}],"nil":null,"huge":1e1000000000}`),
		Headers: []broker.Header{{Key: "h", Value: []byte("1")}, {Key: "h", Value: []byte("d1")}},
	}
	for match, want := range map[string]bool{
		`{}`:                        true,
		`{key: "{{id}}"}`:           true,
		`{key: d2}`:                 false,
		`{header: {h: "{{ id }}"}}`: true,
		`{header: {h: d2}}`:         false,
		`{header: {x: d1}}`:         false,
		`{jsonpath: {$.dev: "{{id}}", $.n: 1.0}}`: true,
		`{jsonpath: {$.n: "1"}}`:                  false,
		`{jsonpath: {$.big: 9007199254740993}}`:   true,
		`{jsonpath: {$.big: 9007199254740992}}`:   false,
		`{jsonpath: {"$.list[0]['a b']": true}}`:  true,
		`{jsonpath: {"$.list[1]": true}}`:         false,
		`{jsonpath: {$.nil: null}}`:               true,
		`{jsonpath: {$.none: null}}`:              false,
		`{jsonpath: {$.huge: 1}}`:                 false,
		`{jsonpath: {$.list: [{a b: true}]}}`:     true,
		`{key: d1, jsonpath: {$.dev: d2}}`:        false,
	} {
		if got := expectStep(t, "    match: "+match+"\n").Matches(msg); got != want {
			t.Errorf("match %s = %v, want %v", match, got, want)
		}
	}
	if expectStep(t, "    match: {jsonpath: {$.a: 1}}\n").Matches(&broker.Message{Value: []byte(`{"a":1} x`)}) {
		t.Error("a payload that is not JSON matched a jsonpath")
	}
}

func TestAssert(t *testing.T) {
	msg := &broker.Message{Value: []byte(`{"dev":"d1","n":-51,"nil":null}`), Headers: []broker.Header{{Key: "h", Value: []byte("v")}}}
	for assert, want := range map[string]string{ // "" means it passes
		`{jsonpath: $.n, equals: -51}`:       "",
		`{jsonpath: $.n, equals: -50}`:       "got -51, want -50",
		`{jsonpath: $.n, regex: "^-5"}`:      "",
		`{jsonpath: $.dev, regex: "{{id}}"}`: "",
		`{jsonpath: $.dev, regex: x}`:        "does not match",
		`{jsonpath: $.nil, exists: true}`:    "",
		`{jsonpath: $.no, exists: false}`:    "",
		`{jsonpath: $.no, exists: true}`:     "exists is false",
		`{jsonpath: $.no, equals: 1}`:        "not found",
		`{header: h, equals: v}`:             "",
		`{header: no, exists: true}`:         "exists is false",
		`{regex: '"dev":"d1"'}`:              "",
		`{equals: other}`:                    "payload",
	} {
		err := expectStep(t, "    assert: ["+assert+"]\n").Check(msg)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("assert %s: got %v, want %q", assert, err, want)
		}
	}
	if err := expectStep(t, "    assert: [{jsonpath: $.a, exists: true}]\n").Check(&broker.Message{Value: []byte("plain")}); err == nil {
		t.Error("jsonpath passed on a payload that is not JSON")
	}
}

func TestVariables(t *testing.T) {
	t.Setenv("FLOW_TEST_SITE", "hn")
	f, err := Load(write(t, `name: f
vars:
  id: "dev-{{env.FLOW_TEST_SITE}}"
  topic: "test/{{id}}"
steps:
- id: a
  publish: {conn: c, topic: "{{topic}}", payload: '{"u":"{{uuid}}","at":"{{now}}","x":{"y":1}}', key: "{{id}}", headers: {"{{id}}": "{{run_id}}"}}
- id: b
  after: a
  wait: 10ms
`))
	if err != nil {
		t.Fatal(err)
	}
	run, _ := f.Render()
	m, _ := run.Steps[0].Publish.Message()
	if m.Topic != "test/dev-hn" || string(m.Key) != "dev-hn" || m.Headers[0].Key != "dev-hn" || string(m.Headers[0].Value) != run.ID ||
		strings.Contains(string(m.Value), "{{") || !strings.Contains(string(m.Value), `{"y":1}`) || run.Timeout != defaultTimeout {
		t.Errorf("%+v %s", m, m.Value)
	}
}

func TestLoadErrors(t *testing.T) {
	const head = "name: f\nsteps:\n- id: a\n" // next line is 4
	const pub = head + "  publish: {conn: c, topic: t}\n"
	const exp = head + "  expect: {conn: c, topic: t, "
	for _, tt := range []struct{ yaml, want string }{
		{"", "name is required"},
		{"name: f\n", "no steps"},
		{pub + "timeout: -1s\n", "timeout"},
		{pub + "nope: 1\n", "line 5"},
		{head + "  publish: {conn: c, topic: t, qso: 1}\n", "line 4"},
		{head, "line 3: step 1: \"a\": needs exactly one"},
		{pub + "  wait: 1s\n", "needs exactly one"},
		{head + "  wait: -1s\n", "positive"},
		{head + "  wait: 5\n", "line 4"},
		{pub + "- id: a\n  wait: 1s\n", "line 5: step 2: id is required and must be unique"},
		{pub + "- wait: 1s\n", "id is required"},
		{"name: f\nsteps: [~]\n", "is empty"},
		{head + "  after: b\n  wait: 1s\n- id: b\n  wait: 1s\n", "no earlier step"},
		{head + "  publish: {topic: t}\n", "conn and topic"},
		{head + "  publish: {conn: c, topic: t, qos: 3}\n", "qos"},
		{head + "  publish: {conn: c, topic: t, partition: -1}\n", "partition"},
		{head + "  publish: {conn: c, topic: t, payload: x, payload_file: y}\n", "not both"},
		{head + "  publish: {conn: c, topic: t, payload_file: nope}\n", "payload_file"},
		{head + "  publish: {conn: c, topic: \"{{typo}}\"}\n", "unknown variable {{typo}}"},
		{head + "  publish: {conn: c, topic: \"{{env.FLOW_TEST_NOPE}}\"}\n", "FLOW_TEST_NOPE is not set"},
		{"vars: {a: \"{{b}}\", b: x}\n" + pub, "unknown variable {{b}}"},
		{"vars: {run_id: x}\n" + pub, "built-in"},
		{"vars: [a]\n" + pub, "vars must be a map"},
		{head + "  expect: {conn: c}\n", "either topic or key"},
		{head + "  expect: {conn: c, topic: t, key: k}\n", "either topic or key"},
		{head + "  expect: {conn: c, key: k, match: {key: x}}\n", "nothing to match"},
		{exp + "within: -1s}\n", "within"},
		{exp + "match: {jsonpath: {a.b: 1}}}\n", "jsonpath"},
		{exp + "match: {jsonpath: {$..b: 1}}}\n", "jsonpath"},
		{exp + "match: {topic: x}}\n", "line 4"},
		{exp + "assert: [~]}\n", "assert 1 is empty"},
		{exp + "assert: [{jsonpath: $.a}]}\n", "exactly one of exists"},
		{exp + "assert: [{jsonpath: $.a, exists: true, equals: 1}]}\n", "exactly one of exists"},
		{exp + "assert: [{jsonpath: $.a, header: h, exists: true}]}\n", "not both"},
		{exp + "assert: [{exists: true}]}\n", "exists needs"},
		{exp + "assert: [{equals: 1}]}\n", "needs text"},
		{exp + "assert: [{regex: \"(\"}]}\n", "regex"},
		{exp + "assert: [{jsonpath: \"$.a[\", exists: true}]}\n", "jsonpath"},
		{exp + "assert: [{jsonpath: $.a, equals: .nan}]}\n", "not a JSON value"},
		{pub + "---\nname: g\n", "one YAML document"},
	} {
		_, err := Load(write(t, tt.yaml))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: got %v, want %q", tt.yaml, err, tt.want)
		}
	}
}
