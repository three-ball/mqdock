package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// fakeBroker records what is published.
type fakeBroker struct {
	mu     sync.Mutex
	sent   []broker.Message
	opened int
	closed int
}

func (f *fakeBroker) open(*config.Connection) (broker.Driver, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened++
	return &fakeDriver{f}, nil
}

type fakeDriver struct{ f *fakeBroker }

func (d *fakeDriver) Publish(_ context.Context, m broker.Message, _ broker.PublishOpts) error {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	if strings.HasSuffix(m.Topic, "/down") {
		return errors.New("broker unreachable")
	}
	d.f.sent = append(d.f.sent, m)
	return nil
}

func (d *fakeDriver) Subscribe(context.Context, broker.Selector) (<-chan broker.Event, error) {
	return nil, errors.New("not used")
}

func (d *fakeDriver) Close() error {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	d.f.closed++
	return nil
}

func testConnections(t *testing.T) []*config.Connection {
	t.Helper()
	t.Setenv("FAKE_PASSWORD", "s3cret-value")
	conns, err := config.Load("testdata/connections.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return conns
}

func withBroker(t *testing.T) (*env, *fakeBroker) {
	t.Helper()
	f := &fakeBroker{}
	conns := testConnections(t)
	return newEnv(t, func(o *Options) {
		o.Connections, o.Open = conns, f.open
		o.Check = func(_ context.Context, c *config.Connection) error {
			if c.Name == "secret" {
				return errors.New("no route")
			}
			return nil
		}
	}), f
}

func TestConnections(t *testing.T) {
	e, _ := withBroker(t)
	list := func(role string) (string, []connectionJSON) {
		w := e.request(e.login(role), "GET", "/api/connections", "")
		body := w.Body.String()
		return body, decode[struct{ Connections []connectionJSON }](t, w).Connections
	}
	body, conns := list("viewer")
	if len(conns) != 2 || conns[0].CanPublish || conns[0].Username != "" || strings.Contains(body, "s3cret") || strings.Contains(body, "tester") {
		t.Errorf("viewer: %s", body)
	}
	body, conns = list("admin")
	if len(conns) != 3 || !conns[0].CanPublish || conns[0].Username != "tester" || !conns[0].PasswordSet || strings.Contains(body, "s3cret") {
		t.Errorf("admin: %s", body)
	}
	viewer, admin := e.login("viewer"), e.login("admin")
	if w := e.request(viewer, "GET", "/api/connections/secret", ""); w.Code != 404 {
		t.Error("a viewer sees a restricted connection:", w.Code)
	}
	if w := e.request(viewer, "GET", "/api/connections/emqx", ""); w.Code != 200 {
		t.Error(w.Code)
	}
	if w := e.request(viewer, "POST", "/api/connections/emqx/test", ""); w.Code != 403 {
		t.Error("a viewer tested:", w.Code)
	}
	if w := e.request(admin, "POST", "/api/connections/secret/test", ""); !strings.Contains(w.Body.String(), `"ok":false`) {
		t.Error(w.Body)
	}
}

func TestPublish(t *testing.T) {
	e, f := withBroker(t)
	viewer, editor, admin := e.login("viewer"), e.login("editor"), e.login("admin")
	const path = "/api/connections/emqx/publish"
	for _, body := range []string{`{"topic":"test/a","value":"one","qos":1}`, `{"topic":"test/b","value_base64":"AAE="}`} {
		if w := e.request(editor, "POST", path, body); w.Code != 204 {
			t.Fatal(w.Code, w.Body)
		}
	}
	if len(f.sent) != 2 || string(f.sent[0].Value) != "one" || f.sent[0].QoS != 1 || string(f.sent[1].Value) != "\x00\x01" || f.opened != 1 {
		t.Fatalf("%+v, opened %d", f.sent, f.opened)
	}
	big := strings.Repeat("a", maxPayload+1)
	for _, tt := range []struct {
		name       string
		who        string
		path, body string
		want       int
	}{
		{"viewer", "viewer", path, `{"topic":"test/a"}`, 403},
		{"not allowed topic", "editor", path, `{"topic":"prod/a"}`, 403},
		{"wildcard", "editor", path, `{"topic":"test/#"}`, 403},
		{"read-only", "admin", "/api/connections/kafka/publish", `{"topic":"test.a"}`, 403},
		{"restricted", "editor", "/api/connections/nothing/publish", `{"topic":"test/a"}`, 404},
		{"control character", "editor", path, `{"topic":"test/\n"}`, 400},
		{"both values", "editor", path, `{"topic":"test/a","value":"x","value_base64":"eA=="}`, 400},
		{"too large", "editor", path, `{"topic":"test/a","value":"` + big + `"}`, 400},
		{"broker down", "editor", path, `{"topic":"test/down","value":"private words"}`, 502},
	} {
		cookie := viewer
		switch tt.who {
		case "editor":
			cookie = editor
		case "admin":
			cookie = admin
		}
		if w := e.request(cookie, "POST", tt.path, tt.body); w.Code != tt.want {
			t.Errorf("%s: %d %.200s", tt.name, w.Code, w.Body)
		}
	}
	if len(f.sent) != 2 {
		t.Fatalf("a refused message was sent: %d", len(f.sent))
	}
	w := e.request(admin, "GET", "/api/audit", "")
	text := w.Body.String()
	count := map[string]int{}
	for _, a := range decode[auditPage](t, w).Entries {
		count[a.Action]++
	}
	if count["publish"] != 3 || count["publish.denied"] != 4 || count["publish.failed"] != 1 || strings.Contains(text, "private words") || !strings.Contains(text, `"sha256"`) {
		t.Errorf("%v\n%.2000s", count, text)
	}
	e.s.Close()
	if f.closed != 1 {
		t.Error("closed", f.closed)
	}
	if w := e.request(editor, "POST", path, `{"topic":"test/a"}`); w.Code != 502 || f.opened != 1 {
		t.Error("published after Close:", w.Code, f.opened)
	}
}
