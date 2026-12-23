package flow

import (
	"strings"
	"testing"
)

// A flow written in the web UI must not reach the server's files or environment.
func TestServerOptions(t *testing.T) {
	env := func(name string) (string, bool) { return "seen", name == "SITE" }
	templates := func(name string) (string, bool) { return `{"at":"{{env.SITE}}"}`, name == "hello" }
	o := Options{Env: env, Template: templates}
	step := func(publish string) []byte {
		return []byte("name: x\nsteps:\n  - id: a\n    publish: { conn: c, topic: t, " + publish + " }\n")
	}
	f, err := Parse("flow", step("template: hello"), o)
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.Render()
	if err != nil || run.Steps[0].Publish.Payload != `{"at":"seen"}` {
		t.Fatal(run.Steps[0].Publish.Payload, err)
	}
	for publish, want := range map[string]string{
		"payload_file: /etc/passwd":         "cannot be used",
		"payload: '{{env.HOME}}'":           "not set",
		"template: nope":                    "no template",
		"template: hello, payload: another": "not both",
	} {
		if _, err := Parse("flow", step(publish), o); err == nil || !strings.Contains(err.Error(), want) {
			t.Error(publish, err)
		}
	}
	bomb := "name: x\nvars:\n  a: " + strings.Repeat("a", 1000) + "\n  b: '" + strings.Repeat("{{a}}", 1000) +
		"'\n  c: '" + strings.Repeat("{{b}}", 1000) + "'\nsteps:\n  - id: s\n    wait: 1s\n"
	if _, err := Parse("flow", []byte(bomb), o); err == nil || !strings.Contains(err.Error(), "4 MiB") {
		t.Error("expansion:", err)
	}
	out, err := Export(step("template: hello"), templates)
	if err != nil || strings.Contains(string(out), "template:") || !strings.Contains(string(out), "env.SITE") {
		t.Errorf("export: %v\n%s", err, out)
	}
}
