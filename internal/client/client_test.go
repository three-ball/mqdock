package client

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
)

var (
	editor = &policy.User{Role: policy.Editor}
	viewer = &policy.User{Role: policy.Viewer}
	open_  = &config.Connection{Name: "k", Kind: config.Kafka, MinRoleRead: config.Viewer}
	closed = &config.Connection{Name: "s", Kind: config.Kafka, MinRoleRead: config.Editor}
)

// fake subscriptions are fed by the test.
type fake struct {
	mu   sync.Mutex
	subs []chan broker.Event
	shut int
	err  error
}

func (f *fake) open(*config.Connection) (broker.Driver, error) { return &fakeDriver{f: f}, nil }

type fakeDriver struct{ f *fake }

func (d *fakeDriver) Publish(context.Context, broker.Message, broker.PublishOpts) error { return nil }

func (d *fakeDriver) Subscribe(ctx context.Context, _ broker.Selector) (<-chan broker.Event, error) {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	if d.f.err != nil {
		return nil, d.f.err
	}
	in, out := make(chan broker.Event), make(chan broker.Event)
	d.f.subs = append(d.f.subs, in)
	go func() {
		defer close(out)
		for {
			select {
			case e, ok := <-in:
				if !ok {
					return
				}
				out <- e
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func (d *fakeDriver) Close() error {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	d.f.shut++
	return nil
}

func (f *fake) send(i int, value string) {
	f.subs[i] <- broker.Event{Message: &broker.Message{Topic: "t", Value: []byte(value)}}
}

func owner(id int64, session string) Owner {
	return Owner{UserID: id, Session: session, Expires: time.Now().Add(time.Hour)}
}

func next(t *testing.T, r *Reader) []Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	events, err := r.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func TestStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		m := New(f.open)
		defer m.Close()
		s, err := m.NewStream(owner(1, "a"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Stream(s.ID, 2); !errors.Is(err, ErrNotFound) {
			t.Error("another user's stream:", err)
		}
		ctx := context.Background()
		if _, err := s.AddTail(ctx, viewer, closed, broker.Selector{}); !errors.Is(err, policy.ErrDenied) {
			t.Error("CanRead:", err)
		}
		id, err := s.AddTail(ctx, viewer, open_, broker.Selector{Topic: "t"})
		if err != nil {
			t.Fatal(err)
		}
		f.subs[0] <- broker.Event{State: &broker.StateChange{Status: broker.Ready}}
		f.send(0, "one")
		f.send(0, strings.Repeat("x", maxValue+1))
		synctest.Wait()
		r, err := s.Attach(0)
		if err != nil {
			t.Fatal(err)
		}
		got := next(t, r)
		if len(got) != 3 || got[0].Type != "state" || got[2].ID != 3 || !strings.Contains(string(got[1].Data), `"text":"one"`) {
			t.Fatalf("%d events: %.300v", len(got), got)
		}
		var big messageEvent
		json.Unmarshal(got[2].Data, &big)
		if big.Tail != id || !big.Truncated || big.Size != maxValue+1 || len(*big.Message.Value.Text) != maxValue || big.Message.Partition == nil {
			t.Errorf("cut: %v %d", big.Truncated, big.Size)
		}

		// A reader that comes back gets the rest; one that fell behind is told how much.
		for range maxEvents + 10 {
			f.send(0, "n")
		}
		synctest.Wait()
		second, _ := s.Attach(3)
		if _, err := r.Next(ctx); !errors.Is(err, ErrReplaced) {
			t.Error("old reader:", err)
		}
		got = next(t, second)
		if got[0].Type != "dropped" || string(got[0].Data) != `{"count":10}` || got[1].Type != "state" || len(got) != maxEvents+2 || got[len(got)-1].ID != maxEvents+13 {
			t.Errorf("%d %s %s", len(got), got[0].Type, got[0].Data)
		}

		// Large payloads are limited by size too.
		for range 40 {
			f.send(0, strings.Repeat("y", maxValue))
		}
		synctest.Wait()
		if s.bytes > maxBytes || len(s.events) >= 40 {
			t.Errorf("buffer holds %d bytes in %d events", s.bytes, len(s.events))
		}

		// The broker ending a subscription is reported and frees the slot.
		next(t, second)
		close(f.subs[0])
		synctest.Wait()
		got = next(t, second)
		if len(got) != 1 || !strings.Contains(string(got[0].Data), `"closed"`) || len(m.tails) != 0 || f.shut != 1 {
			t.Errorf("%s %v shut %d", got[0].Data, m.tails, f.shut)
		}
	})
}

func TestLimitsAndEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		m := New(f.open)
		defer m.Close()
		ctx := context.Background()
		a, _ := m.NewStream(owner(1, "a"))
		b, _ := m.NewStream(owner(1, "b"))
		add := func(s *Stream) error {
			_, err := s.AddTail(ctx, editor, closed, broker.Selector{Topic: "t"})
			return err
		}
		f.err = errors.New("wrong password")
		if err := add(a); err == nil || len(m.tails) != 0 {
			t.Fatal("a failed subscribe kept a slot:", err)
		}
		f.err = nil
		for i := range maxTails {
			if err := add([]*Stream{a, b}[i%2]); err != nil {
				t.Fatal(err)
			}
		}
		if err := add(b); !errors.Is(err, ErrTooManyTails) {
			t.Fatal("over the limit:", err)
		}
		if err := a.RemoveTail(2); err != nil || !errors.Is(a.RemoveTail(2), ErrNotFound) || add(b) != nil {
			t.Fatal("remove:", err)
		}

		m.CloseSession("b")
		synctest.Wait()
		left := (maxTails+1)/2 - 1                                                                      // of a
		if _, err := m.Stream(b.ID, 1); err == nil || m.tails[1] != left || f.shut != 2+maxTails-left { // 1 failed, 1 removed, the rest of b
			t.Errorf("after sign-out: %v %d %d", err, m.tails[1], f.shut)
		}
		r, _ := a.Attach(0)
		done := make(chan error)
		go func() {
			for {
				if _, err := r.Next(ctx); err != nil {
					done <- err
					return
				}
			}
		}()
		time.Sleep(10 * grace) // a stream with a reader stays
		if _, err := m.Stream(a.ID, 1); err != nil {
			t.Fatal(err)
		}
		m.CloseUser(1)
		if err := <-done; !errors.Is(err, ErrNotFound) {
			t.Error(err)
		}
		synctest.Wait()
		if len(m.tails) != 0 || f.shut != 2+maxTails {
			t.Errorf("after CloseUser: %v %d", m.tails, f.shut)
		}

		// Without a reader a stream goes after the grace time, and with its session in any case.
		c, _ := m.NewStream(owner(2, "c"))
		cr, _ := c.Attach(0)
		cr.Close()
		time.Sleep(grace - time.Second)
		if _, err := m.Stream(c.ID, 2); err != nil {
			t.Fatal("closed too early")
		}
		time.Sleep(2 * time.Second)
		if _, err := m.Stream(c.ID, 2); err == nil {
			t.Error("an abandoned stream stayed")
		}
		d, _ := m.NewStream(Owner{UserID: 2, Session: "d", Expires: time.Now().Add(time.Minute)})
		d.Attach(0)
		time.Sleep(time.Minute + time.Second)
		if _, err := m.Stream(d.ID, 2); err == nil {
			t.Error("a stream outlived its session")
		}
		for range maxStreams {
			m.NewStream(owner(3, "e"))
		}
		if _, err := m.NewStream(owner(3, "e")); !errors.Is(err, ErrTooManyStreams) {
			t.Error(err)
		}
	})
}

func TestCloseConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		m := New(f.open)
		defer m.Close()
		s, err := m.NewStream(owner(1, "a"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.AddTail(context.Background(), viewer, open_, broker.Selector{Topic: "t"}); err != nil {
			t.Fatal(err)
		}
		r, err := s.Attach(0)
		if err != nil {
			t.Fatal(err)
		}
		m.CloseConnection("another")
		m.CloseConnection(open_.Name)
		events := next(t, r)
		if len(events) != 1 || !strings.Contains(string(events[0].Data), `"closed"`) {
			t.Fatalf("%+v", events)
		}
		synctest.Wait()
		if f.shut != 1 || len(m.tails) != 0 {
			t.Error("the tail lives on:", f.shut, m.tails)
		}
	})
}
