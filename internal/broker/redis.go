package broker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"

	"github.com/three-ball/mqdock/internal/config"
)

// The library logs reconnects on its own; we report them as events.
func init() { logging.Disable() }

const (
	// The subscription is pinged this often, and counts as lost after silence three times as long.
	redisPing = 2 * time.Second
	maxKey    = 1 << 20 // of a key's value that is read
	maxFields = 1000    // of a hash
)

// Redis is the Driver for one Redis server: pub/sub and reading keys. PUBLISH is the only
// command it sends that changes anything.
type Redis struct {
	conn *config.Connection
	opts redis.Options

	ctx    context.Context // ends on Close
	cancel context.CancelFunc
	cl     *redis.Client // connects on first use
}

// NewRedis does not connect yet.
func NewRedis(c *config.Connection) (*Redis, error) {
	u, err := url.Parse(c.URL)
	if err != nil {
		return nil, fmt.Errorf("connection %q: bad url", c.Name)
	}
	t, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, fmt.Errorf("connection %q: %w", c.Name, err)
	}
	if u.Scheme == "rediss" && t == nil {
		t = &tls.Config{MinVersion: tls.VersionTLS12} // the system's certificates
	}
	acceptCommonName(t, u.Hostname())
	db := 0
	if p := strings.Trim(u.Path, "/"); p != "" {
		if db, err = strconv.Atoi(p); err != nil {
			return nil, fmt.Errorf("connection %q: bad database number", c.Name)
		}
	}
	r := &Redis{conn: c, opts: redis.Options{
		Addr: u.Host, DB: db, Username: c.Username, Password: c.Password.Reveal(), TLSConfig: t,
		ClientName: "mqdock", DisableIdentity: true,
		DialTimeout: connectTimeout, ContextTimeoutEnabled: true,
		// A publish that may have reached the server is not sent again.
		MaxRetries: -1,
	}}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	r.cl = redis.NewClient(&r.opts)
	return r, nil
}

func (r *Redis) wrap(err error) error { return fmt.Errorf("connection %q: %w", r.conn.Name, err) }

// check reaches the server and logs in.
func (r *Redis) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := r.cl.Ping(ctx).Err(); err != nil {
		return r.wrap(err)
	}
	return nil
}

// Publish sends the payload to a channel. Redis messages have nothing else.
func (r *Redis) Publish(ctx context.Context, m Message, opt PublishOpts) error {
	if m.Key != nil || len(m.Headers) > 0 || m.QoS > 0 || m.Retained || m.ContentType != "" || m.CorrelationData != nil || opt.Partition != nil {
		return r.wrap(errors.New("redis messages have a payload only: no key, headers, QoS, retain or partition"))
	}
	if err := r.cl.Publish(ctx, m.Topic, m.Value).Err(); err != nil {
		return r.wrap(err)
	}
	return nil
}

// subscribe returns a subscription the server has confirmed. A channel with *, ? or [ is a pattern.
func (r *Redis) subscribe(ctx context.Context, channel string) (*redis.PubSub, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	var ps *redis.PubSub
	if strings.ContainsAny(channel, "*?[") {
		ps = r.cl.PSubscribe(ctx, channel)
	} else {
		ps = r.cl.Subscribe(ctx, channel)
	}
	got, err := ps.ReceiveTimeout(ctx, connectTimeout)
	if err == nil {
		if _, ok := got.(*redis.Subscription); !ok {
			err = fmt.Errorf("unexpected answer to subscribe: %T", got)
		}
	}
	if err != nil {
		ps.Close()
		return nil, r.wrap(err)
	}
	return ps, nil
}

// Subscribe follows a channel or a pattern. A lost connection is reported and made again.
func (r *Redis) Subscribe(ctx context.Context, sel Selector) (<-chan Event, error) {
	if r.ctx.Err() != nil {
		return nil, r.wrap(errors.New("closed"))
	}
	ps, err := r.subscribe(ctx, sel.Topic)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	events := make(chan Event, 16)
	events <- Event{State: &StateChange{Status: Ready, At: time.Now()}}
	go func() {
		defer close(events)
		defer stop()
		defer cancel()
		r.follow(ctx, sel.Topic, ps, events)
	}()
	return events, nil
}

// follow owns ps, and replaces it after a failure, until ctx ends.
func (r *Redis) follow(ctx context.Context, channel string, ps *redis.PubSub, events chan<- Event) {
	send := func(e Event) bool {
		select {
		case events <- e:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		err := receive(ctx, ps, send)
		ps.Close()
		if ctx.Err() != nil {
			return
		}
		if !send(Event{State: &StateChange{Status: Disconnected, Err: r.wrap(err), At: time.Now()}}) {
			return
		}
		for {
			select {
			case <-time.After(retryEvery):
			case <-ctx.Done():
				return
			}
			if ps, err = r.subscribe(ctx, channel); err == nil {
				break
			}
		}
		if !send(Event{State: &StateChange{Status: Reconnected, At: time.Now()}}) {
			ps.Close()
			return
		}
	}
}

// receive hands messages to send until the connection fails or ctx ends.
func receive(ctx context.Context, ps *redis.PubSub, send func(Event) bool) error {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	// Pings, so that silence can be told from a dead connection; and the close that
	// unblocks a read when ctx ends.
	go func() {
		defer wg.Done()
		tick := time.NewTicker(redisPing)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				ping, cancel := context.WithTimeout(ctx, redisPing)
				_ = ps.Ping(ping) // a failure shows up in the read
				cancel()
			case <-ctx.Done():
				ps.Close()
				return
			case <-done:
				return
			}
		}
	}()
	defer wg.Wait()
	defer close(done)
	for {
		got, err := ps.ReceiveTimeout(ctx, 3*redisPing)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return errors.New("the server stopped answering")
			}
			return err
		}
		if m, ok := got.(*redis.Message); ok {
			if !send(Event{Message: &Message{Topic: m.Channel, Value: []byte(m.Payload), ReceivedAt: time.Now()}}) {
				return ctx.Err()
			}
		}
	}
}

// ReadKey returns what a key holds: the value of a string, the fields of a hash, and of
// other types only the type. Large values are cut.
func (r *Redis) ReadKey(ctx context.Context, key string) (KeyValue, error) {
	kv := KeyValue{}
	typ, err := r.cl.Type(ctx, key).Result()
	if err != nil {
		return kv, r.wrap(err)
	}
	if typ == "none" {
		return kv, nil
	}
	kv.Exists, kv.Type = true, typ
	ttl, err := r.cl.PTTL(ctx, key).Result()
	if err != nil {
		return kv, r.wrap(err)
	}
	if ttl > 0 {
		kv.TTL = ttl
	}
	switch typ {
	case "string":
		// One byte more than is kept, to know whether there was more.
		v, err := r.cl.GetRange(ctx, key, 0, maxKey).Result()
		if err != nil {
			return kv, r.wrap(err)
		}
		if len(v) > maxKey {
			v, kv.Truncated = v[:maxKey], true
		}
		kv.Value = []byte(v)
	case "hash":
		// HSCAN, so that a huge hash is not fetched whole.
		size, cursor := 0, uint64(0)
		for {
			page, next, err := r.cl.HScan(ctx, key, cursor, "", 100).Result()
			if err != nil {
				return kv, r.wrap(err)
			}
			for i := 0; i+1 < len(page); i += 2 {
				if size += len(page[i]) + len(page[i+1]); size > maxKey || len(kv.Fields) >= maxFields {
					kv.Truncated = true
					return kv, nil
				}
				kv.Fields = append(kv.Fields, Header{page[i], []byte(page[i+1])})
			}
			if cursor = next; cursor == 0 {
				break
			}
		}
	}
	return kv, nil
}

// Close ends every subscription and the client.
func (r *Redis) Close() error {
	r.cancel()
	err := r.cl.Close()
	if errors.Is(err, redis.ErrClosed) {
		return nil
	}
	return err
}
