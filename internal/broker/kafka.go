package broker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/three-ball/mqdock/internal/config"
)

const (
	connectTimeout = 10 * time.Second
	pingEvery      = 2 * time.Second
	pingTimeout    = 3 * time.Second
)

// Kafka is the Driver for a Kafka cluster. It never joins a consumer group or commits offsets.
type Kafka struct {
	conn *config.Connection
	tls  *tls.Config
	// dial replaces the network dialer in tests. It is not combined with TLS.
	dial func(ctx context.Context, network, addr string) (net.Conn, error)

	ctx    context.Context // ends on Close
	cancel context.CancelFunc

	mu       sync.Mutex
	producer *kgo.Client // shared by all publishes, created on first use
}

// NewKafka does not connect yet.
func NewKafka(c *config.Connection) (*Kafka, error) {
	t, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, fmt.Errorf("connection %q: %w", c.Name, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Kafka{conn: c, tls: t, ctx: ctx, cancel: cancel}, nil
}

// connect returns a client that has reached the cluster and logged in.
func (k *Kafka) connect(ctx context.Context, extra ...kgo.Opt) (*kgo.Client, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(k.conn.Brokers...), kgo.ClientID("mqdock")}
	switch {
	case k.dial != nil:
		opts = append(opts, kgo.Dialer(k.dial))
	case k.tls != nil:
		opts = append(opts, kgo.DialTLSConfig(k.tls))
	}
	if s := k.conn.SASL; s != nil {
		opts = append(opts, kgo.SASL(mechanism(s)))
	}
	cl, err := kgo.NewClient(append(opts, extra...)...)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("connection %q: %w", k.conn.Name, err)
	}
	return cl, nil
}

func mechanism(s *config.SASL) sasl.Mechanism {
	user, pass := s.Username, s.Password.Reveal()
	switch s.Mechanism {
	case "scram-sha-256":
		return scram.Auth{User: user, Pass: pass}.AsSha256Mechanism()
	case "scram-sha-512":
		return scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()
	}
	return plain.Auth{User: user, Pass: pass}.AsMechanism()
}

// partitioner honours an explicit partition (>= 0). Otherwise a key is hashed like the Java
// client does, and records without a key are spread at random.
func partitioner() kgo.Partitioner {
	return kgo.BasicConsistentPartitioner(func(topic string) func(*kgo.Record, int) int {
		hashed := kgo.StickyKeyPartitioner(nil).ForTopic(topic)
		return func(r *kgo.Record, n int) int {
			switch {
			case r.Partition >= 0:
				return int(r.Partition)
			case r.Key != nil:
				return hashed.Partition(r, n)
			}
			return rand.IntN(n)
		}
	})
}

func (k *Kafka) client(ctx context.Context) (*kgo.Client, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ctx.Err() != nil {
		return nil, errors.New("driver is closed")
	}
	if k.producer == nil {
		cl, err := k.connect(ctx, kgo.RecordPartitioner(partitioner()), kgo.RecordDeliveryTimeout(30*time.Second))
		if err != nil {
			return nil, err
		}
		k.producer = cl
	}
	return k.producer, nil
}

// Publish waits until all in-sync replicas have the record.
func (k *Kafka) Publish(ctx context.Context, m Message, opt PublishOpts) error {
	if m.QoS != 0 || m.Retained || m.ContentType != "" || m.CorrelationData != nil {
		return errors.New("qos, retain, content type and correlation data are MQTT settings")
	}
	cl, err := k.client(ctx)
	if err != nil {
		return err
	}
	r := &kgo.Record{Topic: m.Topic, Key: m.Key, Value: m.Value, Partition: -1}
	if opt.Partition != nil {
		if *opt.Partition < 0 {
			return fmt.Errorf("partition %d does not exist", *opt.Partition)
		}
		r.Partition = *opt.Partition
	}
	for _, h := range m.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}
	// Not ProduceSync: the idempotent producer cannot cancel a record that is already in
	// flight, so it would keep waiting after ctx ends.
	done := make(chan error, 1)
	cl.Produce(ctx, r, func(_ *kgo.Record, err error) { done <- err })
	select {
	case err = <-done:
	case <-ctx.Done():
		err = fmt.Errorf("%w (the record may still be delivered)", ctx.Err())
	}
	if err != nil {
		return fmt.Errorf("publish to %q: %w", m.Topic, err)
	}
	return nil
}

// Subscribe reads the partitions directly, with a client of its own.
// shortcut: partitions added after Subscribe are not read; subscribe again to see them.
func (k *Kafka) Subscribe(ctx context.Context, sel Selector) (<-chan Event, error) {
	if k.ctx.Err() != nil {
		return nil, errors.New("driver is closed")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(k.ctx, cancel)
	cl, err := k.connect(ctx, kgo.FetchMaxWait(time.Second))
	if err == nil {
		err = assign(ctx, cl, sel)
		if err != nil {
			cl.Close()
		}
	}
	if err != nil {
		stop()
		cancel()
		return nil, err
	}
	events := make(chan Event, 64)
	events <- Event{State: &StateChange{Status: Ready, At: time.Now()}}
	go func() {
		defer close(events)
		defer cancel()
		defer stop()
		defer cl.Close()
		consume(ctx, cl, events)
	}()
	return events, nil
}

// assign resolves the start of every partition to a fixed offset before Ready, so that a
// record published after Ready cannot fall before it.
func assign(ctx context.Context, cl *kgo.Client, sel Selector) error {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	adm := kadm.NewClient(cl) // not closed: that would close cl
	list := func(f func(context.Context, ...string) (kadm.ListedOffsets, error)) (map[int32]int64, error) {
		offsets, err := f(ctx, sel.Topic)
		if err == nil {
			err = offsets.Error()
		}
		if err != nil {
			return nil, fmt.Errorf("topic %q: %w", sel.Topic, err)
		}
		out := map[int32]int64{}
		for p, o := range offsets[sel.Topic] {
			out[p] = o.Offset
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("topic %q has no partitions", sel.Topic)
		}
		return out, nil
	}

	end, err := list(adm.ListEndOffsets)
	if err != nil {
		return err
	}
	from := end
	switch sel.From {
	case Latest:
	case Earliest:
		from, err = list(adm.ListStartOffsets)
	case AtTime:
		from, err = list(func(ctx context.Context, t ...string) (kadm.ListedOffsets, error) {
			return adm.ListOffsetsAfterMilli(ctx, sel.Time.UnixMilli(), t...)
		})
	case AtOffset:
		// Clamp: an offset outside the log would make the client reset and replay the topic.
		var first map[int32]int64
		first, err = list(adm.ListStartOffsets)
		from = map[int32]int64{}
		for p, last := range end {
			from[p] = min(max(sel.Offset, first[p]), last)
		}
	default:
		return fmt.Errorf("unknown start %d", sel.From)
	}
	if err != nil {
		return err
	}
	partitions := map[int32]kgo.Offset{}
	for p, o := range from {
		partitions[p] = kgo.NewOffset().At(o)
	}
	cl.AddConsumePartitions(map[string]map[int32]kgo.Offset{sel.Topic: partitions})
	return nil
}

// consume forwards records until ctx ends. franz-go reconnects on its own and says nothing,
// so the cluster is pinged to report Disconnected and Reconnected. One node going down is not
// reported while another still answers.
func consume(ctx context.Context, cl *kgo.Client, events chan<- Event) {
	send := func(e Event) bool {
		select {
		case events <- e:
			return true
		case <-ctx.Done():
			return false
		}
	}
	down := false
	state := func(s Status, err error) bool {
		down = s == Disconnected
		return send(Event{State: &StateChange{Status: s, Err: err, At: time.Now()}})
	}
	nextPing := time.Now().Add(pingEvery)
	for ctx.Err() == nil {
		if time.Now().After(nextPing) {
			pctx, cancel := context.WithTimeout(ctx, pingTimeout)
			err := cl.Ping(pctx)
			cancel()
			switch {
			case ctx.Err() != nil:
				return
			case err != nil && !down:
				if !state(Disconnected, err) {
					return
				}
			case err == nil && down:
				if !state(Reconnected, nil) {
					return
				}
			}
			nextPing = time.Now().Add(pingEvery)
		}

		pctx, cancel := context.WithTimeout(ctx, pingEvery)
		fetches := cl.PollFetches(pctx)
		cancel()
		now := time.Now()
		if down && fetches.NumRecords() > 0 && !state(Reconnected, nil) {
			return
		}
		for _, r := range fetches.Records() {
			m := &Message{
				Topic: r.Topic, Key: r.Key, Value: r.Value,
				Partition: r.Partition, Offset: r.Offset,
				BrokerTime: r.Timestamp, ReceivedAt: now,
			}
			for _, h := range r.Headers {
				m.Headers = append(m.Headers, Header{Key: h.Key, Value: h.Value})
			}
			if !send(Event{Message: m}) {
				return
			}
		}
		// Retriable errors and context timeouts are handled by the client and the ping.
		for _, fe := range fetches.Errors() {
			var ke *kerr.Error
			if errors.As(fe.Err, &ke) && !ke.Retriable {
				state(Disconnected, fmt.Errorf("topic %q: %w", fe.Topic, fe.Err))
				return
			}
		}
	}
}

// Close ends every subscription and the shared producer.
func (k *Kafka) Close() error {
	k.cancel()
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.producer != nil {
		k.producer.Close()
		k.producer = nil
	}
	return nil
}
