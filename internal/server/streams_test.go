package server

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// tailDriver sends Ready and one message to every subscription, then waits.
type tailDriver struct{ fakeDriver }

func (tailDriver) Subscribe(ctx context.Context, sel broker.Selector) (<-chan broker.Event, error) {
	events := make(chan broker.Event, 2)
	events <- broker.Event{State: &broker.StateChange{Status: broker.Ready}}
	events <- broker.Event{Message: &broker.Message{Topic: sel.Topic, Value: []byte("<script>\nline two")}}
	go func() {
		<-ctx.Done()
		close(events)
	}()
	return events, nil
}

func withTails(t *testing.T) *env {
	t.Helper()
	f := &fakeBroker{}
	conns := testConnections(t)
	e := newEnv(t, func(o *Options) {
		o.Connections = conns
		o.Open = func(*config.Connection) (broker.Driver, error) { return &tailDriver{fakeDriver{f}}, nil }
	})
	t.Cleanup(e.s.Close)
	return e
}

func (e *env) newStream(c *http.Cookie) string {
	e.t.Helper()
	w := e.request(c, "POST", "/api/streams", "")
	if w.Code != 201 {
		e.t.Fatal(w.Code, w.Body)
	}
	return "/api/streams/" + decode[struct{ ID string }](e.t, w).ID
}

// listen reads the events of a stream over real HTTP. next returns one event block.
func listen(t *testing.T, url string, c *http.Cookie, lastID string) (next func() string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	req.AddCookie(c)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal(res.Status)
	}
	r := bufio.NewReader(res.Body)
	return func() string {
		var block strings.Builder
		for {
			line, err := r.ReadString('\n')
			if err == io.EOF {
				return "EOF"
			}
			if err != nil {
				t.Fatal(err)
			}
			if line == "\n" {
				if s := block.String(); strings.HasPrefix(s, "retry:") {
					block.Reset()
					continue
				} else {
					return s
				}
			}
			block.WriteString(line)
		}
	}
}

func TestStreams(t *testing.T) {
	e := withTails(t)
	srv := httptest.NewServer(e.s)
	t.Cleanup(srv.Close)
	viewer, admin := e.login("viewer"), e.login("admin")
	stream := e.newStream(viewer)

	for _, tt := range []struct {
		body string
		want int
	}{
		{`{"connection":"emqx","topic":"test/#"}`, 201},
		{`{"connection":"secret","topic":"x"}`, 404}, // min_role_read: editor
		{`{"connection":"nope","topic":"x"}`, 404},
		{`{"connection":"emqx","topic":""}`, 400},
		{`{"connection":"emqx","topic":"a","from":"yesterday"}`, 400},
	} {
		if w := e.request(viewer, "POST", stream+"/tails", tt.body); w.Code != tt.want {
			t.Errorf("%s: %d %s", tt.body, w.Code, w.Body)
		}
	}
	// Another user cannot use the stream, even an admin.
	for _, call := range [][2]string{{"GET", stream + "/events"}, {"DELETE", stream}, {"DELETE", stream + "/tails/1"}, {"POST", stream + "/tails"}} {
		if w := e.request(admin, call[0], call[1], ""); w.Code != 404 {
			t.Errorf("admin %v: %d", call, w.Code)
		}
	}
	if w := e.request(nil, "GET", stream+"/events", ""); w.Code != 401 {
		t.Error("signed out:", w.Code)
	}

	next := listen(t, srv.URL+stream+"/events", viewer, "")
	if got := next(); !strings.Contains(got, "id: 1\nevent: state\n") || !strings.Contains(got, `"status":"ready"`) {
		t.Fatal(got)
	}
	got := next()
	// One data line, whatever the payload holds.
	if !strings.Contains(got, "id: 2\nevent: message\ndata: {") || strings.Count(got, "\n") != 3 || !strings.Contains(got, `\nline two`) {
		t.Fatal(got)
	}
	again := listen(t, srv.URL+stream+"/events", viewer, "1")
	if got := again(); !strings.Contains(got, "id: 2\n") {
		t.Error("resume:", got)
	}
	if got := next(); !strings.Contains(got, "event: end") {
		t.Error("the replaced reader:", got)
	}

	// A change of the user ends the stream at once.
	users, _ := e.auth.List(t.Context())
	var id string
	for _, u := range users {
		if u.Username == "viewer" {
			id = strconv.FormatInt(u.ID, 10)
		}
	}
	if w := e.request(admin, "PATCH", "/api/users/"+id, `{"role":"editor"}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if got := again(); !strings.Contains(got, "event: end") {
		t.Error("after a role change:", got)
	}

	// So does signing out; and the sources are counted over all tabs.
	c := e.login("editor")
	a, b := e.newStream(c), e.newStream(c)
	for i := range 9 { // one more than the eight allowed
		path, want := a, 201
		if i%2 == 1 {
			path = b
		}
		if i == 8 {
			want = 429
		}
		if w := e.request(c, "POST", path+"/tails", `{"connection":"secret","topic":"x"}`); w.Code != want {
			t.Fatalf("tail %d: %d %s", i, w.Code, w.Body)
		}
	}
	if w := e.request(c, "DELETE", a+"/tails/1", ""); w.Code != 204 {
		t.Error("remove:", w.Code, w.Body)
	}
	events := listen(t, srv.URL+b+"/events", c, "")
	events()
	e.request(c, "POST", "/api/auth/logout", "")
	for {
		if got := events(); strings.Contains(got, "event: end") {
			break
		} else if got == "EOF" {
			t.Fatal("no end event")
		}
	}
}

func TestStreamHeartbeat(t *testing.T) {
	e := withTails(t)
	e.s.heartbeat = 10 * time.Millisecond
	srv := httptest.NewServer(e.s)
	t.Cleanup(srv.Close)
	admin := e.login("admin")
	if got := listen(t, srv.URL+e.newStream(admin)+"/events", admin, "")(); got != ": ping\n" {
		t.Errorf("heartbeat: %q", got)
	}
}
