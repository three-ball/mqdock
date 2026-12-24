package server

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/library"
	"github.com/three-ball/mqdock/internal/runner"
	"github.com/three-ball/mqdock/internal/schema"
	"github.com/three-ball/mqdock/internal/store"
)

// echoBroker hands every published message to every subscription.
type echoBroker struct {
	mu   sync.Mutex
	subs []chan broker.Event
}

func (e *echoBroker) open(*config.Connection) (broker.Driver, error) { return e, nil }
func (e *echoBroker) Close() error                                   { return nil }

func (e *echoBroker) Subscribe(context.Context, broker.Selector) (<-chan broker.Event, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ch := make(chan broker.Event, 16)
	ch <- broker.Event{State: &broker.StateChange{Status: broker.Ready}}
	e.subs = append(e.subs, ch)
	return ch, nil
}

func (e *echoBroker) Publish(_ context.Context, m broker.Message, _ broker.PublishOpts) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	m.ReceivedAt = time.Now()
	for _, ch := range e.subs {
		ch <- broker.Event{Message: &m}
	}
	return nil
}

func TestTemplatesAndFlows(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	runs, err := runner.New(db, runner.Keep, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer runs.Close()
	echo := &echoBroker{}
	e := newEnv(t, func(o *Options) {
		o.Connections, o.Open, o.Audit = testConnections(t), echo.open, audit.New(db)
		o.DB, o.Templates, o.Flows, o.Runner = db, library.Templates(db), library.Flows(db), runs
		o.Env = func(name string) (string, bool) { return "lab", name == "SITE" }
	})
	viewer, editor, admin := e.login("viewer"), e.login("editor"), e.login("admin")

	save := func(who string, path, body string) (int, string) {
		c := editor
		if who == "viewer" {
			c = viewer
		}
		w := e.request(c, "POST", path, body)
		return w.Code, w.Body.String()
	}
	template := `{"name":"hello","body":"{\"site\":\"{{env.SITE}}\"}"}`
	if code, _ := save("viewer", "/api/templates", template); code != 403 {
		t.Error("a viewer saved a template:", code)
	}
	if code, body := save("editor", "/api/templates", template); code != 200 {
		t.Fatal(code, body)
	}
	if code, _ := save("editor", "/api/templates", template); code != 409 {
		t.Error("a taken name:", code)
	}
	if code, body := save("editor", "/api/render", `{"body":"at {{env.SITE}}"}`); code != 200 || !strings.Contains(body, "at lab") {
		t.Error(code, body)
	}
	if code, body := save("editor", "/api/render", `{"body":"{{env.HOME}}"}`); code != 400 {
		t.Error("the server's environment:", code, body)
	}

	yaml := "name: round\nsteps:\n  - id: send\n    publish: { conn: emqx, topic: test/a, template: hello }\n" +
		"  - id: back\n    expect: { conn: emqx, topic: test/a, within: 2s }\n"
	if code, body := save("editor", "/api/flows", `{"yaml":`+strconv.Quote("name: x\nsteps:\n  - id: a\n    publish: { conn: emqx, topic: test/a, payload_file: /etc/passwd }\n")+`}`); code != 400 || strings.Contains(body, "root:") {
		t.Error("payload_file:", code, body)
	}
	w := e.request(editor, "POST", "/api/flows", `{"yaml":`+strconv.Quote(yaml)+`}`)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	id := strconv.FormatInt(decode[flowJSON](t, w).ID, 10)
	if w := e.request(viewer, "POST", "/api/flows/"+id+"/runs", ""); w.Code != 403 {
		t.Error("a viewer ran a flow:", w.Code)
	}
	w = e.request(editor, "POST", "/api/flows/"+id+"/runs", "")
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body)
	}
	runID := decode[struct{ ID string }](t, w).ID
	var run runJSON
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		run = decode[runJSON](t, e.request(viewer, "GET", "/api/runs/"+runID, ""))
		if run.Status != "running" {
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("still running")
		}
	}
	if run.Status != "passed" || len(run.Steps) != 2 || !strings.Contains(string(run.Steps[1].Message), "lab") {
		t.Fatalf("%+v", run)
	}
	log := e.request(admin, "GET", "/api/audit", "").Body.String()
	if !strings.Contains(log, `"publish"`) || !strings.Contains(log, runID) || strings.Contains(log, `"lab"`) {
		t.Error("audit:", log)
	}
	if body := e.request(viewer, "GET", "/api/flows/"+id+"/export", "").Body.String(); strings.Contains(body, "template:") {
		t.Error("export:", body)
	}
	if body := e.request(nil, "GET", "/metrics", "").Body.String(); !strings.Contains(body, `mqdock_runs_total{status="passed"} 1`) {
		t.Error("metrics:", body)
	}

	// A connection only editors may read: its message is not for viewers, now or later.
	closed := strings.NewReplacer("name: round", "name: closed", "conn: emqx, topic: test/a, within", "conn: secret, topic: test/a, within").Replace(yaml)
	w = e.request(editor, "POST", "/api/flows", `{"yaml":`+strconv.Quote(closed)+`}`)
	other := strconv.FormatInt(decode[flowJSON](t, w).ID, 10)
	runID = decode[struct{ ID string }](t, e.request(editor, "POST", "/api/flows/"+other+"/runs", "")).ID
	for decode[runJSON](t, e.request(editor, "GET", "/api/runs/"+runID, "")).Status == "running" {
		time.Sleep(10 * time.Millisecond)
	}
	if run = decode[runJSON](t, e.request(viewer, "GET", "/api/runs/"+runID, "")); run.Steps[1].Message != nil || run.Steps[0].Status != "passed" {
		t.Errorf("a viewer reads a restricted message: %+v", run.Steps)
	}
	if run = decode[runJSON](t, e.request(editor, "GET", "/api/runs/"+runID, "")); run.Steps[1].Message == nil {
		t.Error("an editor lost the message")
	}

	// Outside the allowlist nothing runs.
	out := strings.ReplaceAll(strings.Replace(yaml, "name: round", "name: out", 1), "test/a", "prod/a")
	w = e.request(editor, "POST", "/api/flows", `{"yaml":`+strconv.Quote(out)+`}`)
	third := strconv.FormatInt(decode[flowJSON](t, w).ID, 10)
	if w := e.request(editor, "POST", "/api/flows/"+third+"/runs", ""); w.Code != 403 {
		t.Error("published outside the allowlist:", w.Code, w.Body)
	}
}

func TestSavedSources(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e := newEnv(t, func(o *Options) { o.Connections, o.DB, o.Audit = testConnections(t), db, audit.New(db) })
	viewer, editor := e.login("viewer"), e.login("editor")

	body := `{"connection":"emqx","topic":"test/+/state","filter":"on"}`
	if w := e.request(viewer, "POST", "/api/sources", body); w.Code != 403 {
		t.Error("a viewer saved a source:", w.Code)
	}
	for _, bad := range []string{`{"connection":"emqx","topic":""}`, `{"connection":"emqx","topic":"t","from":"offset"}`} {
		if w := e.request(editor, "POST", "/api/sources", bad); w.Code != 400 {
			t.Error(bad, w.Code)
		}
	}
	if w := e.request(editor, "POST", "/api/sources", `{"connection":"nope","topic":"t"}`); w.Code != 404 {
		t.Error("an unknown connection:", w.Code)
	}
	// Saving the same topic again changes the one there is.
	for _, b := range []string{body, strings.Replace(body, `"on"`, `"off"`, 1)} {
		if w := e.request(editor, "POST", "/api/sources", b); w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
	}
	list := func() []savedSource {
		return decode[map[string][]savedSource](t, e.request(viewer, "GET", "/api/sources", ""))["sources"]
	}
	got := list()
	if len(got) != 1 || got[0].Filter != "off" {
		t.Fatalf("%+v", got)
	}
	path := fmt.Sprintf("/api/sources/%d", got[0].ID)
	if w := e.request(viewer, "DELETE", path, ""); w.Code != 403 {
		t.Error("a viewer deleted a source:", w.Code)
	}
	if w := e.request(editor, "DELETE", path, ""); w.Code != 204 || len(list()) != 0 {
		t.Error(w.Code, list())
	}
	if w := e.request(editor, "DELETE", path, ""); w.Code != 404 {
		t.Error("deleted twice:", w.Code)
	}
}

func TestSavedViews(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e := newEnv(t, func(o *Options) { o.Connections, o.DB, o.Audit = testConnections(t), db, audit.New(db) })
	viewer, editor := e.login("viewer"), e.login("editor")

	body := `{"name":"Path","sources":[{"connection":"emqx","topic":"test/b"},{"connection":"emqx","topic":"test/a","filter":"x"}]}`
	if w := e.request(viewer, "POST", "/api/views", body); w.Code != 403 {
		t.Error("a viewer saved a view:", w.Code)
	}
	nine := strings.Repeat(`{"connection":"emqx","topic":"t"},`, 9)
	for bad, want := range map[string]int{
		`{"name":" ","sources":[{"connection":"emqx","topic":"t"}]}`:     400,
		`{"name":"v","sources":[]}`:                                      400,
		`{"name":"v","sources":[` + strings.TrimSuffix(nine, ",") + `]}`: 400,
		`{"name":"v","sources":[{"connection":"nope","topic":"t"}]}`:     404,
	} {
		if w := e.request(editor, "POST", "/api/views", bad); w.Code != want {
			t.Error(bad, w.Code)
		}
	}
	// The same name, in any case, replaces the view.
	for _, b := range []string{body, strings.Replace(body, `"Path"`, `"path"`, 1)} {
		if w := e.request(editor, "POST", "/api/views", b); w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
	}
	list := func() []savedView {
		return decode[map[string][]savedView](t, e.request(viewer, "GET", "/api/views", ""))["views"]
	}
	got := list()
	if len(got) != 1 || got[0].Name != "path" || len(got[0].Sources) != 2 || got[0].Sources[0].Topic != "test/b" {
		t.Fatalf("%+v", got)
	}
	path := fmt.Sprintf("/api/views/%d", got[0].ID)
	if w := e.request(viewer, "DELETE", path, ""); w.Code != 403 {
		t.Error("a viewer deleted a view:", w.Code)
	}
	if w := e.request(editor, "DELETE", path, ""); w.Code != 204 || len(list()) != 0 {
		t.Error(w.Code, list())
	}
}

func TestSchemas(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schemas, err := schema.Load(db)
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, func(o *Options) {
		o.Connections, o.DB, o.Audit, o.Schemas = testConnections(t), db, audit.New(db), schemas
	})
	viewer, editor := e.login("viewer"), e.login("editor")

	upload := `{"files":{"a.proto":"syntax = \"proto3\"; package a; message M { bytes b = 1; }"}}`
	if w := e.request(viewer, "GET", "/api/schemas", ""); w.Code != 403 {
		t.Error("a viewer listed schemas:", w.Code)
	}
	if w := e.request(editor, "GET", "/api/schemas", ""); !strings.Contains(w.Body.String(), `"files":[]`) {
		t.Error("an empty list must not be null:", w.Body)
	}
	if w := e.request(editor, "POST", "/api/schemas", `{"files":{"a.proto":"nonsense"}}`); w.Code != 400 {
		t.Error(w.Code, w.Body)
	}
	if w := e.request(editor, "POST", "/api/schemas", upload); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	if w := e.request(editor, "POST", "/api/decoders", `{"connection":"emqx","pattern":"test/#","type":"a.No"}`); w.Code != 400 {
		t.Error("an unknown type:", w.Code)
	}
	if w := e.request(editor, "POST", "/api/decoders", `{"connection":"emqx","pattern":"test/#","type":"a.M"}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if w := e.request(editor, "DELETE", "/api/schemas/a.proto", ""); w.Code != 400 {
		t.Error("removed a file in use:", w.Code)
	}
}
