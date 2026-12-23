package flow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
)

// Status of a step. A step that never ran stays Skipped.
type Status string

// The three outcomes of a step.
const (
	Passed  Status = "passed"
	Failed  Status = "failed"
	Skipped Status = "skipped"
)

// Result of one run.
type Result struct {
	RunID     string
	Flow      string
	StartedAt time.Time
	Duration  time.Duration
	Passed    bool // every step passed
	Steps     []StepResult
}

// StepResult is the outcome of one step.
type StepResult struct {
	ID     string
	Kind   string // publish, expect or wait
	Status Status
	// Latency of an expect is the time from the publish to the message; of a publish, the
	// time until the broker accepted it.
	Latency time.Duration
	Message *broker.Message // what an expect received and judged
	Error   string
}

// Engine runs flows. It depends on nothing of the CLI or a server.
type Engine struct {
	Connections []*config.Connection
	User        *policy.User // nil on the command line
	Open        func(*config.Connection) (broker.Driver, error)
	// Guard, when set, is asked before every publish; an error stops the message.
	Guard func(c *config.Connection, m broker.Message) error
	// Progress, when set, hears of each step that has its result. It is called from several
	// goroutines, one call at a time.
	Progress func(step int, r StepResult)
}

// execution is the state of one Run.
type execution struct {
	guard    func(*config.Connection, broker.Message) error
	progress func(int, StepResult)
	progMu   sync.Mutex
	run      *Run
	result   *Result
	conns    []*config.Connection // by step, nil for wait
	drivers  map[string]broker.Driver
	index    map[string]int  // step id to position
	done     []chan struct{} // closed when the step has its result
	sent     []chan struct{} // closed when a publish step has returned or was skipped

	mu        sync.Mutex
	sentAt    []time.Time // when each publish started
	published []bool      // whether it succeeded
}

// Run executes a rendered flow. The order is fixed: check every permission, subscribe for
// every expect and wait until all are ready, then publish. Failures are in the result.
func (e *Engine) Run(ctx context.Context, run *Run) *Result {
	n := len(run.Steps)
	x := &execution{
		run:       run,
		result:    &Result{RunID: run.ID, Flow: run.Name, StartedAt: time.Now(), Steps: make([]StepResult, n)},
		conns:     make([]*config.Connection, n),
		drivers:   map[string]broker.Driver{},
		index:     map[string]int{},
		done:      make([]chan struct{}, n),
		sent:      make([]chan struct{}, n),
		sentAt:    make([]time.Time, n),
		published: make([]bool, n),
		guard:     e.Guard,
		progress:  e.Progress,
	}
	for i, s := range run.Steps {
		kind := "wait"
		switch {
		case s.Publish != nil:
			kind = "publish"
		case s.Expect != nil:
			kind = "expect"
		}
		x.result.Steps[i] = StepResult{ID: s.ID, Kind: kind, Status: Skipped}
		x.index[s.ID], x.done[i], x.sent[i] = i, make(chan struct{}), make(chan struct{})
	}
	ctx, cancel := context.WithTimeoutCause(ctx, run.Timeout, fmt.Errorf("the flow timed out after %v", run.Timeout))
	defer cancel()
	defer func() {
		for _, d := range x.drivers {
			d.Close()
		}
	}()
	if e.prepare(x) {
		x.execute(ctx)
	}
	x.result.Duration = time.Since(x.result.StartedAt)
	x.result.Passed = !slices.ContainsFunc(x.result.Steps, func(s StepResult) bool { return s.Status != Passed })
	return x.result
}

// prepare checks every step before anything touches a broker, then opens the drivers.
func (e *Engine) prepare(x *execution) bool {
	ok := true
	for i, s := range x.run.Steps {
		conn, err := e.check(s)
		if err != nil {
			x.fail(i, err)
			ok = false
		}
		x.conns[i] = conn
	}
	if !ok {
		return false
	}
	for i, c := range x.conns {
		if c == nil || x.drivers[c.Name] != nil {
			continue
		}
		d, err := e.Open(c)
		if err != nil {
			x.fail(i, err)
			return false
		}
		x.drivers[c.Name] = d
	}
	return true
}

func (e *Engine) check(s *Step) (*config.Connection, error) {
	var name string
	switch {
	case s.Publish != nil:
		name = s.Publish.Conn
	case s.Expect != nil:
		name = s.Expect.Conn
	default:
		return nil, nil
	}
	i := slices.IndexFunc(e.Connections, func(c *config.Connection) bool { return c.Name == name })
	if i < 0 {
		return nil, fmt.Errorf("no connection %q", name)
	}
	c := e.Connections[i]
	if s.Publish != nil {
		return c, policy.CanWrite(e.User, c, s.Publish.Topic)
	}
	if s.Expect.Key != "" {
		headers := slices.ContainsFunc(s.Expect.Assert, func(a *Assert) bool { return a.Header != "" })
		switch {
		case c.Kind != config.Redis:
			return c, errors.New("key: only redis has keys")
		case headers:
			return c, errors.New("header: a redis key has no headers")
		}
		return c, policy.CanRead(e.User, c)
	}
	// A match the protocol cannot satisfy would only show up as a timeout.
	headers := len(s.Expect.Match.Header) > 0 || slices.ContainsFunc(s.Expect.Assert, func(a *Assert) bool { return a.Header != "" })
	switch {
	case c.Kind == config.MQTT && s.Expect.Match.Key != nil:
		return c, errors.New("match.key: MQTT messages have no key")
	case c.Kind == config.Redis && (s.Expect.Match.Key != nil || headers):
		return c, errors.New("redis messages have no key or headers")
	case c.Kind == config.MQTT && c.MQTTVersion == "3.1.1" && headers:
		return c, errors.New("header: MQTT 3.1.1 has no user properties")
	}
	return c, policy.CanRead(e.User, c)
}

// subscription of one expect step.
type listener struct {
	events <-chan broker.Event
	cancel context.CancelFunc
	err    error
}

func (x *execution) execute(ctx context.Context) {
	// Subscribe for every expect at once, before the first publish.
	listeners := make([]*listener, len(x.run.Steps))
	var ready sync.WaitGroup
	for i, s := range x.run.Steps {
		if s.Expect == nil || s.Expect.Key != "" {
			continue // a key is polled, not subscribed to
		}
		sub, cancel := context.WithCancel(ctx)
		l := &listener{cancel: cancel}
		listeners[i] = l
		defer cancel()
		ready.Add(1)
		go func() {
			defer ready.Done()
			l.events, l.err = x.drivers[x.conns[i].Name].Subscribe(sub,
				broker.Selector{Topic: s.Expect.Topic, From: broker.Latest, SkipRetained: true})
			if l.err != nil {
				return
			}
			select {
			case ev, ok := <-l.events:
				if !ok || ev.State == nil || ev.State.Status != broker.Ready {
					l.err = errors.New("the subscription ended before it was ready")
				}
			case <-sub.Done():
				l.err = context.Cause(sub)
			}
		}()
	}
	ready.Wait()
	failed := false
	for i, l := range listeners {
		if l != nil && l.err != nil {
			err := l.err
			if ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			x.fail(i, fmt.Errorf("subscribe: %w", err))
			failed = true
		}
	}
	if failed {
		return // publishing without all listeners would only leave test traffic behind
	}

	var expects sync.WaitGroup
	for i, l := range listeners {
		if l == nil {
			continue
		}
		expects.Add(1)
		go func() {
			defer expects.Done()
			defer close(x.done[i])
			defer l.cancel()
			x.expect(ctx, i, l.events)
			x.report(i)
		}()
	}

	for i, s := range x.run.Steps {
		if s.Expect == nil || s.Expect.Key == "" {
			continue
		}
		expects.Add(1)
		go func() {
			defer expects.Done()
			defer close(x.done[i])
			x.expectKey(ctx, i)
			x.report(i)
		}()
	}

	// Publish and wait steps run in file order.
	aborted := false
	for i, s := range x.run.Steps {
		if s.Expect != nil {
			continue
		}
		if !aborted && x.dependencyPassed(s) {
			if s.Publish != nil {
				// After a failed publish, the rest of the flow makes no sense.
				aborted = !x.publish(ctx, i)
			} else {
				aborted = !x.sleep(ctx, i)
			}
		}
		x.report(i)
		close(x.sent[i])
		close(x.done[i])
	}
	expects.Wait()
}

func (x *execution) report(i int) {
	if x.progress == nil {
		return
	}
	x.progMu.Lock()
	defer x.progMu.Unlock()
	x.progress(i, x.result.Steps[i])
}

// dependencyPassed waits for the step named by after.
func (x *execution) dependencyPassed(s *Step) bool {
	if s.After == "" {
		return true
	}
	i := x.index[s.After]
	<-x.done[i]
	return x.result.Steps[i].Status == Passed
}

func (x *execution) fail(i int, err error) {
	x.result.Steps[i].Status, x.result.Steps[i].Error = Failed, err.Error()
}

func (x *execution) publish(ctx context.Context, i int) bool {
	p := x.run.Steps[i].Publish
	if ctx.Err() != nil {
		x.fail(i, context.Cause(ctx))
		return false
	}
	m, opt := p.Message()
	if p.QoS == nil && x.conns[i].Kind == config.MQTT {
		m.QoS = 1 // wait for the broker
	}
	if x.guard != nil {
		if err := x.guard(x.conns[i], m); err != nil {
			x.fail(i, err)
			return false
		}
	}
	start := time.Now()
	x.mu.Lock()
	x.sentAt[i] = start // before Publish: the message may arrive before it returns
	x.mu.Unlock()
	if err := x.drivers[x.conns[i].Name].Publish(ctx, m, opt); err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
		}
		x.fail(i, err)
		return false
	}
	x.mu.Lock()
	x.published[i] = true
	x.mu.Unlock()
	x.result.Steps[i].Status, x.result.Steps[i].Latency = Passed, time.Since(start)
	return true
}

func (x *execution) sleep(ctx context.Context, i int) bool {
	select {
	case <-time.After(x.run.Steps[i].Wait):
		x.result.Steps[i].Status = Passed
		return true
	case <-ctx.Done():
		x.fail(i, context.Cause(ctx))
		return false
	}
}

// publishAbove returns the closest publish step before i, or -1.
func (x *execution) publishAbove(i int) int {
	for i--; i >= 0; i-- {
		if x.run.Steps[i].Publish != nil {
			return i
		}
	}
	return -1
}

// since says how long after a publish above step i the message arrived. ok is false for a
// message from before the run published anything: the run cannot have caused it.
func (x *execution) since(i int, at time.Time) (latency time.Duration, ok bool) {
	if x.publishAbove(i) < 0 { // the flow only listens
		return at.Sub(x.result.StartedAt), true
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for j := x.publishAbove(i); j >= 0; j = x.publishAbove(j) {
		if !x.sentAt[j].IsZero() && !at.Before(x.sentAt[j]) {
			return at.Sub(x.sentAt[j]), true
		}
	}
	return 0, false
}

// expect consumes one subscription until the step has its result. The first message that
// matches decides it.
func (x *execution) expect(ctx context.Context, i int, events <-chan broker.Event) {
	step := x.run.Steps[i]
	e, r := step.Expect, &x.result.Steps[i]
	tied := x.publishAbove(i)

	// The clock of within starts at the publish above, or when the after step has passed.
	var armed, dependency <-chan struct{}
	start := time.Now()
	if tied >= 0 {
		armed = x.sent[tied]
	}
	if step.After != "" {
		dependency = x.done[x.index[step.After]]
	}

	var (
		verdict error
		decided bool
		others  int
		timer   <-chan time.Time
		expired = ctx.Done()
	)
	for {
		if decided {
			// Only armed and dependency are left to wait for, and both always close.
			events, expired = nil, nil
		}
		if armed == nil && dependency == nil {
			if decided {
				break
			}
			if timer == nil && e.Within > 0 {
				timer = time.After(time.Until(start.Add(e.Within)))
			}
		}
		select {
		case <-armed:
			armed = nil
			x.mu.Lock()
			ok, at := x.published[tied], x.sentAt[tied]
			x.mu.Unlock()
			if !ok {
				r.Message, r.Latency = nil, 0
				return // skipped
			}
			if step.After == "" {
				start = at
			}
		case <-dependency:
			dependency = nil
			if x.result.Steps[x.index[step.After]].Status != Passed {
				r.Message, r.Latency = nil, 0
				return // skipped
			}
			start = time.Now()
		case ev, ok := <-events:
			switch {
			case !ok:
				if ctx.Err() != nil {
					verdict = context.Cause(ctx)
				} else {
					verdict = errors.New("the subscription ended")
				}
				decided = true
			case ev.State != nil:
				if ev.State.Status == broker.Disconnected {
					// Messages may be lost from here on, so a pass or fail would be a guess.
					verdict = fmt.Errorf("connection to the broker lost at %s: %v", ev.State.At.Format("15:04:05.000"), ev.State.Err)
					decided = true
				}
			default:
				latency, caused := x.since(i, ev.Message.ReceivedAt)
				switch {
				case !caused:
				case !e.Matches(ev.Message):
					others++
				default:
					r.Message, r.Latency = ev.Message, latency
					verdict = e.Check(ev.Message)
					decided = true
				}
			}
		case <-timer:
			x.fail(i, noMatch(fmt.Sprintf("within %v", e.Within), others))
			return
		case <-expired:
			x.fail(i, noMatch("before "+context.Cause(ctx).Error(), others))
			return
		}
	}
	// A message can be read after its deadline but before the timer fires.
	if verdict == nil && e.Within > 0 && step.After == "" && r.Message.ReceivedAt.Sub(start) > e.Within {
		verdict = fmt.Errorf("the message arrived after %v, within is %v", r.Message.ReceivedAt.Sub(start).Round(time.Millisecond), e.Within)
	}
	if verdict != nil {
		x.fail(i, verdict)
		return
	}
	r.Status = Passed
}

const pollEvery = 100 * time.Millisecond

// expectKey polls a Redis key until it exists and passes the asserts, or time runs out. Its
// latency is therefore up to 100 ms more than the truth.
func (x *execution) expectKey(ctx context.Context, i int) {
	step := x.run.Steps[i]
	e, r := step.Expect, &x.result.Steps[i]
	start := time.Now()
	if tied := x.publishAbove(i); tied >= 0 {
		<-x.sent[tied]
		x.mu.Lock()
		ok, at := x.published[tied], x.sentAt[tied]
		x.mu.Unlock()
		if !ok {
			return // skipped
		}
		start = at
	}
	if step.After != "" {
		if !x.dependencyPassed(step) {
			return
		}
		start = time.Now()
	}
	reader, ok := x.drivers[x.conns[i].Name].(broker.KeyReader)
	if !ok {
		x.fail(i, errors.New("this connection has no keys"))
		return
	}
	if e.Within > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadlineCause(ctx, start.Add(e.Within), fmt.Errorf("within %v", e.Within))
		defer cancel()
	}
	problem := errors.New("the key does not exist")
	for {
		kv, err := reader.ReadKey(ctx, e.Key)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			problem = err
		case kv.Exists:
			m := &broker.Message{Topic: e.Key, Value: kv.Value, ReceivedAt: time.Now()}
			r.Message, r.Latency = m, m.ReceivedAt.Sub(start)
			if problem = e.Check(m); problem == nil {
				r.Status = Passed
				return
			}
		}
		select {
		case <-time.After(pollEvery):
		case <-ctx.Done():
			x.fail(i, fmt.Errorf("%v: %w", context.Cause(ctx), problem))
			return
		}
	}
}

func noMatch(when string, others int) error {
	if others > 0 {
		noun := "others"
		if others == 1 {
			noun = "other"
		}
		return fmt.Errorf("no matching message %s (%d %s did not match)", when, others, noun)
	}
	return fmt.Errorf("no message %s", when)
}
