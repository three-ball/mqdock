package flow

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// fake is every broker of a test. Publishing runs route, which plays the pipeline under
// test by calling deliver.
type fake struct {
	mu     sync.Mutex
	subs   map[string]map[chan broker.Event]context.Context // by connection and topic
	log    []string
	closed int

	route        func(f *fake, m broker.Message)
	onSubscribe  func(f *fake, topic string) // runs right after Ready
	subscribeErr map[string]error            // by topic
	publishErr   error
	neverReady   bool
}

type fakeDriver struct {
	f    *fake
	conn string
}

func (d fakeDriver) Publish(ctx context.Context, m broker.Message, _ broker.PublishOpts) error {
	d.f.mu.Lock()
	d.f.log = append(d.f.log, "publish "+m.Topic)
	d.f.mu.Unlock()
	if d.f.publishErr != nil {
		return d.f.publishErr
	}
	if d.f.route != nil {
		d.f.route(d.f, m)
	}
	return nil
}

func (d fakeDriver) Subscribe(ctx context.Context, sel broker.Selector) (<-chan broker.Event, error) {
	if err := d.f.subscribeErr[sel.Topic]; err != nil {
		return nil, err
	}
	if !sel.SkipRetained || sel.From != broker.Latest {
		return nil, errors.New("a flow must skip retained messages and start at the latest")
	}
	ch := make(chan broker.Event, 16)
	d.f.mu.Lock()
	d.f.log = append(d.f.log, "subscribe "+sel.Topic)
	if !d.f.neverReady {
		ch <- broker.Event{State: &broker.StateChange{Status: broker.Ready}}
	}
	d.f.subs[sel.Topic] = map[chan broker.Event]context.Context{ch: ctx}
	d.f.mu.Unlock()
	if d.f.onSubscribe != nil {
		d.f.onSubscribe(d.f, sel.Topic)
	}
	return ch, nil
}

func (d fakeDriver) Close() error {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	d.f.closed++
	return nil
}

func (f *fake) emit(topic string, e broker.Event) {
	f.mu.Lock()
	subs := f.subs[topic]
	f.mu.Unlock()
	for ch, ctx := range subs {
		select {
		case ch <- e:
		case <-ctx.Done():
		}
	}
}

func (f *fake) deliver(topic, key, value string) {
	f.emit(topic, broker.Event{Message: &broker.Message{Topic: topic, Key: []byte(key), Value: []byte(value), ReceivedAt: time.Now()}})
}

// forward plays a working rule: what arrives on "in" leaves on "out" with the same payload.
func forward(f *fake, m broker.Message) { f.deliver("out", "d1", string(m.Value)) }

func conns() []*config.Connection {
	return []*config.Connection{
		{Name: "src", Kind: config.MQTT, MQTTVersion: "3.1.1", Mode: config.ReadWrite, MinRoleRead: config.Viewer, PublishAllowlist: []string{"in"}},
		{Name: "dst", Kind: config.Kafka, Mode: config.ReadOnly, MinRoleRead: config.Viewer},
	}
}

func runFlow(t *testing.T, ctx context.Context, f *fake, steps string) *Result {
	t.Helper()
	f.subs = map[string]map[chan broker.Event]context.Context{}
	flow, err := Load(write(t, "name: f\ntimeout: 2s\nsteps:\n"+steps))
	if err != nil {
		t.Fatal(err)
	}
	run, err := flow.Render()
	if err != nil {
		t.Fatal(err)
	}
	engine := &Engine{Connections: conns(), Open: func(c *config.Connection) (broker.Driver, error) { return fakeDriver{f, c.Name}, nil }}
	return engine.Run(ctx, run)
}

const (
	send  = "- {id: send, publish: {conn: src, topic: in, payload: '{\"n\":1}'}}\n"
	check = "- {id: check, expect: {conn: dst, topic: out, match: {key: d1}, assert: [{jsonpath: $.n, equals: 1}], within: 200ms}}\n"
)

// want lists one "status" or "status: part of the error" per step.
func assertSteps(t *testing.T, r *Result, want ...string) {
	t.Helper()
	passed := true
	for i, w := range want {
		status, text, _ := strings.Cut(w, ": ")
		s := r.Steps[i]
		if string(s.Status) != status || !strings.Contains(s.Error, text) || (text == "" && s.Error != "") {
			t.Errorf("step %s: %s %q, want %q", s.ID, s.Status, s.Error, w)
		}
		passed = passed && status == "passed"
	}
	if len(r.Steps) != len(want) || r.Passed != passed {
		t.Errorf("passed=%v with %d steps", r.Passed, len(r.Steps))
	}
}

func TestEngine(t *testing.T) {
	later := func(d time.Duration) func(*fake, broker.Message) {
		return func(f *fake, m broker.Message) { time.AfterFunc(d, func() { forward(f, m) }) }
	}
	for name, tt := range map[string]struct {
		f     *fake
		steps string
		want  []string
	}{
		"message before Publish returns": {&fake{route: forward}, send + check, []string{"passed", "passed"}},
		"message a bit later":            {&fake{route: later(30 * time.Millisecond)}, send + check, []string{"passed", "passed"}},
		"message too late":               {&fake{route: later(400 * time.Millisecond)}, send + check, []string{"passed", "failed: no message within 200ms"}},
		"no message":                     {&fake{}, send + check, []string{"passed", "failed: no message within 200ms"}},
		"other device only": {&fake{route: func(f *fake, _ broker.Message) { f.deliver("out", "d2", `{"n":1}`) }}, send + check,
			[]string{"passed", "failed: (1 other did not match)"}},
		"wrong content": {&fake{route: func(f *fake, _ broker.Message) {
			f.deliver("out", "d2", `{"n":1}`)
			f.deliver("out", "d1", `{"n":2}`)
			f.deliver("out", "d1", `{"n":1}`) // the first match decides
		}}, send + check, []string{"passed", "failed: got 2, want 1"}},
		"message from before the publish": {&fake{onSubscribe: func(f *fake, topic string) { f.deliver("out", "d1", `{"n":1}`) }},
			send + check, []string{"passed", "failed: no message within"}},
		"connection lost": {&fake{route: func(f *fake, _ broker.Message) {
			f.emit("out", broker.Event{State: &broker.StateChange{Status: broker.Disconnected, Err: errors.New("EOF"), At: time.Now()}})
		}}, send + check, []string{"passed", "failed: lost at"}},
		"subscribe fails": {&fake{subscribeErr: map[string]error{"out": errors.New("bad password")}}, send + check,
			[]string{"skipped", "failed: subscribe: bad password"}},
		"never ready": {&fake{neverReady: true}, send + check, []string{"skipped", "failed: timed out"}},
		"publish fails": {&fake{publishErr: errors.New("refused")}, send + check + "- {id: again, publish: {conn: src, topic: in}}\n",
			[]string{"failed: refused", "skipped", "skipped"}},
		"not allowed to publish": {&fake{}, check + "- {id: bad, publish: {conn: src, topic: prod}}\n", []string{"skipped", "failed: publish_allowlist"}},
		"read-only":              {&fake{}, "- {id: bad, publish: {conn: dst, topic: in}}\n", []string{"failed: read-only"}},
		"unknown connection":     {&fake{}, "- {id: bad, expect: {conn: nope, topic: out}}\n", []string{"failed: no connection"}},
		"key on MQTT":            {&fake{}, "- {id: bad, expect: {conn: src, topic: out, match: {key: k}}}\n", []string{"failed: no key"}},
		"header on 3.1.1":        {&fake{}, "- {id: bad, expect: {conn: src, topic: out, assert: [{header: h, exists: true}]}}\n", []string{"failed: no user properties"}},
		"flow timeout": {&fake{}, "- {id: e, expect: {conn: dst, topic: out}}\n- {id: w, wait: 5s}\n",
			[]string{"failed: timed out", "failed: timed out"}},
		"matched, then the after step times out": {&fake{route: func(f *fake, _ broker.Message) { f.deliver("out2", "", "{}") }},
			send + "- {id: e1, expect: {conn: dst, topic: out}}\n- {id: e2, after: e1, expect: {conn: dst, topic: out2}}\n",
			[]string{"passed", "failed: timed out", "skipped"}},
		"listen only": {&fake{onSubscribe: func(f *fake, topic string) { f.deliver("out", "d1", `{}`) }},
			"- {id: e, expect: {conn: dst, topic: out}}\n", []string{"passed"}},
		"after waits for the expect": {&fake{route: forward},
			send + check + "- {id: second, after: check, publish: {conn: src, topic: in}}\n", []string{"passed", "passed", "passed"}},
		"after a failed step": {&fake{},
			send + check + "- {id: second, after: check, publish: {conn: src, topic: in}}\n- {id: third, after: second, expect: {conn: dst, topic: other}}\n",
			[]string{"passed", "failed: no message", "skipped", "skipped"}},
		"expect after expect": {&fake{route: forward},
			send + check + "- {id: e2, after: check, expect: {conn: dst, topic: out2, within: 100ms}}\n",
			[]string{"passed", "passed", "failed: no message within 100ms"}},
	} {
		t.Run(name, func(t *testing.T) {
			before := runtime.NumGoroutine()
			start := time.Now()
			r := runFlow(t, t.Context(), tt.f, tt.steps)
			assertSteps(t, r, tt.want...)
			if time.Since(start) > 3*time.Second {
				t.Error("too slow")
			}
			if name == "not allowed to publish" && len(tt.f.log) != 0 {
				t.Errorf("touched the brokers: %v", tt.f.log)
			}
			for i, line := range tt.f.log {
				if strings.HasPrefix(line, "subscribe") && i > 0 && strings.HasPrefix(tt.f.log[i-1], "publish") {
					t.Errorf("published before subscribing: %v", tt.f.log)
				}
			}
			// Late deliveries of the fake finish first.
			for deadline := time.Now().Add(2 * time.Second); runtime.NumGoroutine() > before; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("%d goroutines left over", runtime.NumGoroutine()-before)
				}
			}
		})
	}
}

func TestEngineResultAndCancel(t *testing.T) {
	f := &fake{route: func(f *fake, m broker.Message) { time.AfterFunc(50*time.Millisecond, func() { forward(f, m) }) }}
	r := runFlow(t, t.Context(), f, send+"- {id: w, wait: 10ms}\n"+check)
	assertSteps(t, r, "passed", "passed", "passed")
	got := r.Steps[2]
	if got.Kind != "expect" || got.Latency < 40*time.Millisecond || got.Latency > 180*time.Millisecond || string(got.Message.Value) != `{"n":1}` || f.closed != 2 {
		t.Errorf("%+v, closed %d", got, f.closed)
	}

	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	r = runFlow(t, ctx, &fake{}, send+"- {id: e, expect: {conn: dst, topic: out}}\n")
	assertSteps(t, r, "passed", "failed: context canceled")
}

// The sample pipeline on real brokers: the EMQX rule of the testing stack and of the demo
// forwards test/device/<id>/telemetry to the Kafka topic device.telemetry.
func TestEngineOnBrokers(t *testing.T) {
	file := os.Getenv("MQDOCK_TEST_CONFIG")
	if file == "" {
		t.Skip("set MQDOCK_TEST_CONFIG to run against real brokers")
	}
	all, err := config.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	sample, err := os.ReadFile("../../examples/telemetry.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"mqtt-userpass", "mqtt-mtls"} {
		t.Run(version, func(t *testing.T) {
			// The testing stack has no rule that writes to Redis: the demo covers that step.
			two, _, found := strings.Cut(string(sample), "  - id: last_seen")
			if !found {
				t.Fatal("the sample has no last_seen step")
			}
			text := strings.NewReplacer("conn: emqx", "conn: "+version, "conn: kafka", "conn: kafka-userpass",
				"within: 2s", "within: 10s").Replace(two + "timeout: 30s\n")
			f, err := Load(write(t, text))
			if err != nil {
				t.Fatal(err)
			}
			run, err := f.Render()
			if err != nil {
				t.Fatal(err)
			}
			r := (&Engine{Connections: all, Open: broker.Open}).Run(t.Context(), run)
			for _, s := range r.Steps {
				t.Logf("%s %s %v %s", s.ID, s.Status, s.Latency.Round(time.Microsecond), s.Error)
			}
			if !r.Passed {
				t.Fatal("the sample flow failed")
			}
		})
	}
}
