package broker

// The tests every driver must pass against a real broker. MQDOCK_TEST_CONFIG names a
// connections.yaml; each of its connections is tested. Without it these tests are skipped.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/config"
)

type suite struct {
	open     func(t *testing.T) Driver // a working driver
	badLogin func(t *testing.T) Driver // wrong password
	topic    func(t *testing.T) string // a fresh topic
	// ackQoS makes a publish wait for the broker. MQTT QoS 0 is sent and forgotten, so it
	// can "succeed" on a connection that has just died.
	ackQoS byte
	// cuttable returns a driver whose network the test can cut and restore.
	cuttable func(t *testing.T) (Driver, func(cut bool))
}

func testConfig(t *testing.T) []*config.Connection {
	t.Helper()
	file := os.Getenv("MQDOCK_TEST_CONFIG")
	if file == "" {
		t.Skip("set MQDOCK_TEST_CONFIG to run against real brokers")
	}
	conns, err := config.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	return conns
}

func testNames(t *testing.T, kind string) (names []string) {
	for _, c := range testConfig(t) {
		if c.Kind == kind {
			names = append(names, c.Name)
		}
	}
	return names
}

// testConn loads the file again each time, so a test may change the result.
func testConn(t *testing.T, name string) *config.Connection {
	t.Helper()
	for _, c := range testConfig(t) {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no connection %q in MQDOCK_TEST_CONFIG", name)
	return nil
}

// wrongPassword loads the connection with every password environment variable changed.
func wrongPassword(t *testing.T, name string) *config.Connection {
	t.Helper()
	testConfig(t)
	for _, v := range []string{"KAFKA_PASSWORD", "MQTT_PASSWORD", "REDIS_PASSWORD"} {
		t.Setenv(v, "wrong")
	}
	return testConn(t, name)
}

// testRefusedTLS checks that a TLS connection fails when a certificate is not the right one.
// It expects rogue-ca.crt, rogue.crt and rogue.key, from an untrusted CA, next to ca_file.
func testRefusedTLS(t *testing.T, c *config.Connection, open func(*config.Connection) (Driver, error)) {
	if c.TLS == nil {
		return
	}
	dir := filepath.Dir(c.TLS.CAFile)
	good := *c.TLS
	cases := map[string]config.TLS{
		"untrusted broker certificate": {CAFile: filepath.Join(dir, "rogue-ca.crt"), CertFile: good.CertFile, KeyFile: good.KeyFile},
	}
	if good.CertFile != "" {
		cases["no client certificate"] = config.TLS{CAFile: good.CAFile}
		cases["untrusted client certificate"] = config.TLS{CAFile: good.CAFile, CertFile: filepath.Join(dir, "rogue.crt"), KeyFile: filepath.Join(dir, "rogue.key")}
	}
	for name, tls := range cases {
		t.Run(name+" is refused", func(t *testing.T) {
			bad := *c
			bad.TLS = &tls
			d, err := open(&bad)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			start := time.Now()
			err = d.Publish(t.Context(), Message{Topic: "mqdock-test/tls", Value: []byte("x")}, PublishOpts{})
			if err == nil {
				t.Fatal("publish succeeded")
			}
			t.Log(err)
			if d := time.Since(start); d > 15*time.Second {
				t.Errorf("took %v", d)
			}
		})
	}
}

func next(t *testing.T, events <-chan Event) Event {
	t.Helper()
	select {
	case e, ok := <-events:
		if !ok {
			t.Fatal("channel closed")
		}
		return e
	case <-time.After(20 * time.Second):
		t.Fatal("no event within 20s")
		return Event{}
	}
}

func wantState(t *testing.T, events <-chan Event, want Status) {
	t.Helper()
	if e := next(t, events); e.State == nil || e.State.Status != want {
		t.Fatalf("got %+v %+v, want state %d", e.Message, e.State, want)
	}
}

func wantValue(t *testing.T, events <-chan Event, want string) *Message {
	t.Helper()
	e := next(t, events)
	if e.Message == nil || string(e.Message.Value) != want {
		t.Fatalf("got %+v %+v, want message %q", e.Message, e.State, want)
	}
	return e.Message
}

func publish(t *testing.T, d Driver, topic, value string) {
	t.Helper()
	if err := d.Publish(t.Context(), Message{Topic: topic, Value: []byte(value)}, PublishOpts{}); err != nil {
		t.Fatal(err)
	}
}

// subscribe returns a subscription that is already Ready.
func subscribe(t *testing.T, d Driver, sel Selector) <-chan Event {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	events, err := d.Subscribe(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, events, Ready)
	return events
}

func waitClosed(t *testing.T, events <-chan Event) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("channel not closed")
		}
	}
}

func testDriver(t *testing.T, s suite) {
	t.Run("publish right after Ready is received", func(t *testing.T) {
		d, topic := s.open(t), s.topic(t)
		publish(t, d, topic, "before")
		for i := range 5 {
			events := subscribe(t, d, Selector{Topic: topic, SkipRetained: true})
			want := fmt.Sprint("after-", i)
			publish(t, d, topic, want)
			wantValue(t, events, want)
		}
	})

	t.Run("cancel closes the channel and leaks nothing", func(t *testing.T) {
		d, topic := s.open(t), s.topic(t)
		publish(t, d, topic, "warm up")
		before := runtime.NumGoroutine()
		for i := range 2 {
			ctx, cancel := context.WithCancel(t.Context())
			events, err := d.Subscribe(ctx, Selector{Topic: topic})
			if err != nil {
				t.Fatal(err)
			}
			wantState(t, events, Ready)
			if i == 1 { // nobody reads: the buffer fills up
				for range 100 {
					publish(t, d, topic, "x")
				}
			}
			cancel()
			waitClosed(t, events)
		}
		for deadline := time.Now().Add(10 * time.Second); runtime.NumGoroutine() > before; {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<16)
				t.Fatalf("%d goroutines left over:\n%s", runtime.NumGoroutine()-before, buf[:runtime.Stack(buf, true)])
			}
			time.Sleep(50 * time.Millisecond)
		}
	})

	t.Run("close ends subscriptions", func(t *testing.T) {
		d, topic := s.open(t), s.topic(t)
		events := subscribe(t, d, Selector{Topic: topic})
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		waitClosed(t, events)
		if err := d.Publish(t.Context(), Message{Topic: topic}, PublishOpts{}); err == nil {
			t.Error("publish after Close succeeded")
		}
	})

	t.Run("wrong password fails at once", func(t *testing.T) {
		if s.badLogin == nil {
			t.Skip("no password on this connection")
		}
		topic := s.topic(t) // before badLogin changes the password environment
		d := s.badLogin(t)
		start := time.Now()
		if _, err := d.Subscribe(t.Context(), Selector{Topic: topic}); err == nil {
			t.Error("subscribe succeeded")
		} else {
			t.Log(err)
		}
		if err := d.Publish(t.Context(), Message{Topic: topic}, PublishOpts{}); err == nil {
			t.Error("publish succeeded")
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("took %v", d)
		}
	})

	t.Run("outage is reported and the subscription recovers", func(t *testing.T) {
		if s.cuttable == nil {
			t.Skip("cannot cut this connection")
		}
		d, cut := s.cuttable(t)
		direct, topic := s.open(t), s.topic(t)
		events := subscribe(t, d, Selector{Topic: topic})
		publish(t, direct, topic, "one")
		wantValue(t, events, "one")
		cut(true)
		wantState(t, events, Disconnected)
		cut(false)
		wantState(t, events, Reconnected)
		publish(t, direct, topic, "two")
		wantValue(t, events, "two")
	})

	t.Run("publish gives up when its context ends", func(t *testing.T) {
		if s.cuttable == nil {
			t.Skip("cannot cut this connection")
		}
		d, cut := s.cuttable(t)
		topic := s.topic(t)
		publish(t, d, topic, "connect first")
		cut(true)
		defer cut(false)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- d.Publish(ctx, Message{Topic: topic, Value: []byte("late"), QoS: s.ackQoS}, PublishOpts{})
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Error("publish succeeded with the network cut")
			}
		case <-time.After(5 * time.Second):
			t.Error("publish ignored its deadline")
		}
	})
}

// cutter is a dialer that can drop all its connections and refuse new ones.
type cutter struct {
	mu    sync.Mutex
	isCut bool
	conns []net.Conn
}

func (c *cutter) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isCut {
		return nil, errors.New("network is cut")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err == nil {
		c.conns = append(c.conns, conn)
	}
	return conn, err
}

func (c *cutter) cut(cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.isCut = cut
	if cut {
		for _, conn := range c.conns {
			conn.Close()
		}
		c.conns = nil
	}
}
