// Package client keeps the live views of the web UI. Each browser tab has one stream of
// events, fed by up to five subscriptions ("tails") per user.
package client

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/wire"
)

const (
	maxTails   = 8  // per user, over all tabs
	maxStreams = 10 // per user
	maxEvents  = 5000
	maxBytes   = 32 << 20 // of one stream's buffer; 5,000 large payloads would not fit in memory
	maxValue   = 1 << 20  // of one payload shown
	grace      = 30 * time.Second
)

var (
	ErrNotFound       = errors.New("no such stream or tail")
	ErrTooManyTails   = fmt.Errorf("you already watch %d sources, the most allowed: close one", maxTails)
	ErrTooManyStreams = errors.New("too many open tabs")
	// ErrReplaced ends a reader when another one takes over its stream.
	ErrReplaced = errors.New("the stream was opened elsewhere")
)

// Owner is the signed-in session a stream belongs to. The stream ends with it.
type Owner struct {
	UserID  int64
	Session string
	Expires time.Time
}

// Manager holds all streams.
type Manager struct {
	open  func(*config.Connection) (broker.Driver, error)
	grace time.Duration // how long a stream may go without a reader

	mu      sync.Mutex // guards the maps and every Stream field marked so
	streams map[string]*Stream
	tails   map[int64]int // per user, including ones still connecting
	closed  bool
}

// New returns a Manager that reaches brokers with open.
func New(open func(*config.Connection) (broker.Driver, error)) *Manager {
	return &Manager{open: open, grace: grace, streams: map[string]*Stream{}, tails: map[int64]int{}}
}

// Event for the browser. IDs count up by one within a stream.
type Event struct {
	ID   uint64
	Type string // message, state or dropped
	Data []byte // JSON
}

// Stream is one tab's events.
type Stream struct {
	ID    string
	owner Owner
	m     *Manager
	ctx   context.Context
	stop  context.CancelFunc

	// All guarded by m.mu.
	events    []Event // the newest ones, IDs contiguous
	bytes     int
	lastID    uint64
	changed   chan struct{} // closed and replaced when there is something new
	reader    *Reader
	idle      *time.Timer
	expiry    *time.Timer
	tails     map[int]*tail
	lastTail  int
	cancelled bool
}

type tail struct {
	conn   string
	cancel context.CancelFunc
	state  []byte // the last state event, sent again after a gap
}

// NewStream makes a stream, which closes unless a Reader comes within the grace time.
func (m *Manager) NewStream(o Owner) (*Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, s := range m.streams {
		if s.owner.UserID == o.UserID {
			n++
		}
	}
	if m.closed || n >= maxStreams {
		return nil, ErrTooManyStreams
	}
	ctx, stop := context.WithCancel(context.Background())
	s := &Stream{ID: rand.Text(), owner: o, m: m, ctx: ctx, stop: stop, changed: make(chan struct{}), tails: map[int]*tail{}}
	m.streams[s.ID] = s
	s.idle = time.AfterFunc(m.grace, s.Close)
	s.expiry = time.AfterFunc(time.Until(o.Expires), s.Close)
	return s, nil
}

// Stream returns a stream of that user. Another user's stream is not found.
func (m *Manager) Stream(id string, userID int64) (*Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.streams[id]; s != nil && s.owner.UserID == userID {
		return s, nil
	}
	return nil, ErrNotFound
}

func (m *Manager) closeWhere(match func(Owner) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.streams {
		if match(s.owner) {
			s.close()
		}
	}
}

// CloseUser ends everything a user is watching, for a change of role or a disabled account.
func (m *Manager) CloseUser(id int64) { m.closeWhere(func(o Owner) bool { return o.UserID == id }) }

// CloseSession ends what one session is watching, for a sign-out.
func (m *Manager) CloseSession(session string) {
	m.closeWhere(func(o Owner) bool { return o.Session == session })
}

// CloseConnection ends every tail of a connection, which was changed or removed.
func (m *Manager) CloseConnection(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.streams {
		for id, t := range s.tails {
			if t.conn != name {
				continue
			}
			data, err := json.Marshal(stateEvent{Tail: id, Status: "closed", Error: "the connection was changed or removed", At: time.Now()})
			if err == nil {
				s.push(t, "state", data)
			}
			s.drop(id)
		}
	}
}

// Close ends all streams and refuses new ones.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.closeWhere(func(Owner) bool { return true })
}

// Close ends the stream and its tails.
func (s *Stream) Close() {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	s.close()
}

func (s *Stream) close() {
	if s.cancelled {
		return
	}
	s.cancelled = true
	s.stop() // every tail's context comes from s.ctx
	s.idle.Stop()
	s.expiry.Stop()
	for id := range s.tails {
		s.drop(id)
	}
	s.events, s.bytes = nil, 0
	delete(s.m.streams, s.ID)
	s.wake()
}

// drop forgets a tail and frees its slot. It does nothing the second time.
func (s *Stream) drop(id int) bool {
	t := s.tails[id]
	if t == nil {
		return false
	}
	t.cancel()
	delete(s.tails, id)
	s.m.release(s.owner.UserID)
	return true
}

func (m *Manager) release(user int64) {
	if m.tails[user]--; m.tails[user] <= 0 {
		delete(m.tails, user)
	}
}

// AddTail subscribes and returns the tail's ID. ctx bounds the connecting only.
func (s *Stream) AddTail(ctx context.Context, u *policy.User, conn *config.Connection, sel broker.Selector) (int, error) {
	if err := policy.CanRead(u, conn); err != nil {
		return 0, err
	}
	// Take a slot before the slow connect, so that parallel requests cannot go over the limit.
	s.m.mu.Lock()
	if s.cancelled {
		s.m.mu.Unlock()
		return 0, ErrNotFound
	}
	if s.m.tails[s.owner.UserID] >= maxTails {
		s.m.mu.Unlock()
		return 0, ErrTooManyTails
	}
	s.m.tails[s.owner.UserID]++
	s.lastTail++
	id := s.lastTail
	s.m.mu.Unlock()

	tctx, cancel := context.WithCancel(s.ctx)
	stopWatching := context.AfterFunc(ctx, cancel)
	d, err := s.m.open(conn)
	var events <-chan broker.Event
	if err == nil {
		events, err = d.Subscribe(tctx, sel)
	}
	if !stopWatching() && err == nil {
		err = ctx.Err()
	}

	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if err == nil && s.cancelled {
		err = ErrNotFound
	}
	if err != nil {
		cancel()
		s.m.release(s.owner.UserID)
		if d != nil {
			go d.Close() // may wait for the network
		}
		return 0, err
	}
	s.tails[id] = &tail{conn: conn.Name, cancel: cancel}
	go s.pump(id, conn.Kind, d, events)
	return id, nil
}

// RemoveTail stops a tail.
func (s *Stream) RemoveTail(id int) error {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if !s.drop(id) {
		return ErrNotFound
	}
	return nil
}

type messageEvent struct {
	Tail      int          `json:"tail"`
	Size      int          `json:"size"` // of the payload, before any cut
	Truncated bool         `json:"truncated,omitempty"`
	Message   wire.Message `json:"message"`
}

type stateEvent struct {
	Tail   int       `json:"tail"`
	Status string    `json:"status"` // ready, disconnected, reconnected or closed
	Error  string    `json:"error,omitempty"`
	At     time.Time `json:"at"`
}

var statuses = map[broker.Status]string{broker.Ready: "ready", broker.Disconnected: "disconnected", broker.Reconnected: "reconnected"}

// pump moves a subscription into the stream until it ends.
func (s *Stream) pump(id int, kind string, d broker.Driver, events <-chan broker.Event) {
	defer d.Close()
	for e := range events {
		switch {
		case e.Message != nil:
			m, cut := wire.Shorten(e.Message, maxValue)
			s.add(id, "message", messageEvent{id, len(e.Message.Value), cut, wire.FromBroker(m, kind)})
		case e.State != nil:
			out := stateEvent{Tail: id, Status: statuses[e.State.Status], At: e.State.At}
			if e.State.Err != nil {
				out.Error = e.State.Err.Error()
			}
			s.add(id, "state", out)
		}
	}
	// The broker side ended it, unless it was removed, when the tail is gone already.
	s.add(id, "state", stateEvent{Tail: id, Status: "closed", At: time.Now()})
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	s.drop(id)
}

// add appends an event of a tail that still exists, dropping the oldest ones over the limits.
func (s *Stream) add(tailID int, kind string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		return // cannot happen: every field is marshalable
	}
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if t := s.tails[tailID]; t != nil {
		s.push(t, kind, data)
	}
}

// push is add with m.mu held.
func (s *Stream) push(t *tail, kind string, data []byte) {
	if kind == "state" {
		t.state = data
	}
	s.lastID++
	s.events = append(s.events, Event{s.lastID, kind, data})
	s.bytes += len(data)
	for len(s.events) > maxEvents || (s.bytes > maxBytes && len(s.events) > 1) {
		s.bytes -= len(s.events[0].Data)
		s.events[0] = Event{} // let the payload go
		s.events = s.events[1:]
	}
	s.wake()
}

func (s *Stream) wake() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// Reader takes the events of a stream. A stream has one at a time.
type Reader struct {
	s      *Stream
	cursor uint64 // the last ID given out
}

// Attach returns a Reader of the events after that ID, taking over from any other.
func (s *Stream) Attach(after uint64) (*Reader, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if s.cancelled {
		return nil, ErrNotFound
	}
	s.idle.Stop()
	s.reader = &Reader{s, min(after, s.lastID)}
	s.wake()
	return s.reader, nil
}

// Close detaches the reader and starts the grace time.
func (r *Reader) Close() {
	s := r.s
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if s.reader == r && !s.cancelled {
		s.reader = nil
		s.idle.Reset(s.m.grace)
	}
}

// Next waits for events after the last ones it returned. Events that were dropped before the
// reader got to them are reported by one "dropped" event, followed by the state of each tail.
func (r *Reader) Next(ctx context.Context) ([]Event, error) {
	s := r.s
	for {
		s.m.mu.Lock()
		switch {
		case s.cancelled:
			s.m.mu.Unlock()
			return nil, ErrNotFound
		case s.reader != r:
			s.m.mu.Unlock()
			return nil, ErrReplaced
		case r.cursor < s.lastID:
			out := s.since(r.cursor)
			r.cursor = s.lastID
			s.m.mu.Unlock()
			return out, nil
		}
		changed := s.changed
		s.m.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// since copies the events after an ID. Call with m.mu held and at least one such event.
func (s *Stream) since(after uint64) []Event {
	first := s.lastID - uint64(len(s.events)) + 1
	if after+1 >= first {
		return slices.Clone(s.events[after+1-first:])
	}
	data, _ := json.Marshal(map[string]uint64{"count": first - 1 - after})
	out := []Event{{first - 1, "dropped", data}}
	for _, t := range s.tails {
		if t.state != nil {
			out = append(out, Event{first - 1, "state", t.state})
		}
	}
	return append(out, s.events...)
}
