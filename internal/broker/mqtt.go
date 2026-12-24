package broker

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	v3 "github.com/eclipse/paho.mqtt.golang"

	"github.com/three-ball/mqdock/internal/config"
)

const (
	keepAlive  = 30 * time.Second
	retryEvery = 2 * time.Second
	subQoS     = 2 // the highest, so messages arrive with the QoS they were published with
)

// MQTT is the Driver for an MQTT broker, in version 5 or 3.1.1 as the connection says.
// Sessions are never kept on the broker.
type MQTT struct {
	conn *config.Connection
	url  *url.URL
	tls  *tls.Config // nil for mqtt://

	ctx    context.Context // ends on Close
	cancel context.CancelFunc
	subs   sync.WaitGroup

	mu        sync.Mutex
	publisher mqttClient // shared by all publishes, created on first use
}

// mqttClient is one network client of either protocol version.
type mqttClient interface {
	publish(ctx context.Context, m Message) error
	close()
}

// NewMQTT does not connect yet.
func NewMQTT(c *config.Connection) (*MQTT, error) {
	u, err := url.Parse(c.URL)
	if err != nil {
		return nil, fmt.Errorf("connection %q: bad url", c.Name)
	}
	t, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, fmt.Errorf("connection %q: %w", c.Name, err)
	}
	if u.Scheme == "mqtts" && t == nil {
		t = &tls.Config{MinVersion: tls.VersionTLS12} // system CAs
	}
	acceptCommonName(t, u.Hostname())
	ctx, cancel := context.WithCancel(context.Background())
	return &MQTT{conn: c, url: u, tls: t, ctx: ctx, cancel: cancel}, nil
}

// open starts a client. With a subscription it returns once the broker has accepted it.
// The client lives until ctx ends or close is called.
func (d *MQTT) open(ctx context.Context, sub *subscription) (mqttClient, error) {
	id := "mqdock-" + strings.ToLower(rand.Text()[:12])
	var (
		cl  mqttClient
		err error
	)
	if d.conn.MQTTVersion == "3.1.1" {
		cl, err = d.open3(ctx, id, sub)
	} else {
		cl, err = d.open5(ctx, id, sub)
	}
	if err != nil {
		return nil, fmt.Errorf("connection %q (MQTT %s): %w", d.conn.Name, d.conn.MQTTVersion, err)
	}
	return cl, nil
}

// subscription collects what the client callbacks report.
type subscription struct {
	ctx    context.Context
	cancel context.CancelFunc
	filter string
	skip   bool       // SkipRetained
	in     chan Event // never closed; a zero Event means stop
}

func (s *subscription) push(e Event) {
	select {
	case s.in <- e:
	case <-s.ctx.Done():
	}
}

func (s *subscription) state(st Status, err error) {
	s.push(Event{State: &StateChange{Status: st, Err: err, At: time.Now()}})
}

// fail ends the subscription for an error that reconnecting cannot fix.
func (s *subscription) fail(err error) {
	s.state(Disconnected, err)
	s.push(Event{})
}

// Subscribe opens a client of its own, so closing one subscription never affects another.
func (d *MQTT) Subscribe(ctx context.Context, sel Selector) (<-chan Event, error) {
	if sel.From != Latest {
		return nil, errors.New("mqtt has no history: it can only start at the latest message")
	}
	d.mu.Lock()
	if d.ctx.Err() != nil {
		d.mu.Unlock()
		return nil, errors.New("driver is closed")
	}
	d.subs.Add(1)
	d.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(d.ctx, cancel)
	s := &subscription{ctx: ctx, cancel: cancel, filter: sel.Topic, skip: sel.SkipRetained, in: make(chan Event, 64)}
	events := make(chan Event, 64)
	ready := make(chan struct{})
	ended := make(chan struct{})

	// The pump reads from the start: retained messages may arrive before the SUBACK is
	// handled, and a callback that blocked then would never let it be handled.
	go func() {
		defer close(ended)
		defer close(events)
		var held []Event
		for waiting := true; waiting; {
			select {
			case e := <-s.in:
				held = append(held, e)
			case <-ready:
				waiting = false
			case <-ctx.Done():
				return
			}
		}
		held = append([]Event{{State: &StateChange{Status: Ready, At: time.Now()}}}, held...)
		for {
			var e Event
			if len(held) > 0 {
				e, held = held[0], held[1:]
			} else {
				select {
				case e = <-s.in:
				case <-ctx.Done():
					return
				}
			}
			if e == (Event{}) {
				return
			}
			select {
			case events <- e:
			case <-ctx.Done():
				return
			}
		}
	}()

	cl, err := d.open(ctx, s)
	cleanup := func() {
		if cl != nil {
			cl.close()
		}
		stop()
		d.subs.Done()
	}
	if err != nil {
		cancel()
		<-ended
		cleanup()
		return nil, err
	}
	close(ready)
	go func() {
		<-ended
		cancel()
		cleanup()
	}()
	return events, nil
}

// Publish sends one message and, above QoS 0, waits for the broker to acknowledge it.
func (d *MQTT) Publish(ctx context.Context, m Message, opt PublishOpts) error {
	if err := d.checkPublish(m, opt); err != nil {
		return err
	}
	cl, err := d.client(ctx)
	if err != nil {
		return err
	}
	if err := cl.publish(ctx, m); err != nil {
		return fmt.Errorf("publish to %q: %w", m.Topic, err)
	}
	return nil
}

// checkPublish refuses what MQTT cannot carry, instead of dropping it silently.
func (d *MQTT) checkPublish(m Message, opt PublishOpts) error {
	switch {
	case m.Key != nil || opt.Partition != nil:
		return errors.New("key and partition are Kafka settings")
	case m.QoS > 2:
		return errors.New("qos must be 0, 1 or 2")
	case m.Topic == "" || strings.ContainsAny(m.Topic, "+#\x00"):
		return fmt.Errorf("%q is not a topic you can publish to", m.Topic)
	case d.conn.MQTTVersion == "3.1.1" && (len(m.Headers) > 0 || m.ContentType != "" || m.CorrelationData != nil):
		return errors.New("user properties, content type and correlation data need MQTT 5")
	}
	for _, h := range m.Headers {
		if !utf8.ValidString(h.Key) || !utf8.Valid(h.Value) {
			return fmt.Errorf("user property %q must be UTF-8 text", h.Key)
		}
	}
	return nil
}

func (d *MQTT) client(ctx context.Context) (mqttClient, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx.Err() != nil {
		return nil, errors.New("driver is closed")
	}
	if d.publisher == nil {
		// The publisher outlives ctx, which only bounds the first connection.
		cctx, cancel := context.WithCancel(d.ctx)
		stop := context.AfterFunc(ctx, cancel)
		cl, err := d.open(cctx, nil)
		if !stop() && err == nil {
			cl.close()
			err = ctx.Err()
		}
		if err != nil {
			cancel()
			return nil, err
		}
		d.publisher = cl
	}
	return d.publisher, nil
}

// Close ends every subscription and the shared publisher.
func (d *MQTT) Close() error {
	d.mu.Lock()
	d.cancel()
	if d.publisher != nil {
		d.publisher.close()
		d.publisher = nil
	}
	d.mu.Unlock()
	d.subs.Wait()
	return nil
}

// --- MQTT 5 ---

type client5 struct {
	cm     *autopaho.ConnectionManager
	cancel context.CancelFunc
}

func (d *MQTT) open5(ctx context.Context, id string, sub *subscription) (mqttClient, error) {
	ctx, cancel := context.WithCancel(ctx)
	first := make(chan error, 1) // the result of the first connection
	report := func(err error) {
		select {
		case first <- err:
		default:
		}
	}
	var subscribed atomic.Bool
	cfg := autopaho.ClientConfig{
		ServerUrls: []*url.URL{d.url},
		TlsCfg:     d.tls,
		AttemptConnection: func(ctx context.Context, _ autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, connectTimeout)
			defer cancel()
			conn, err := dialMQTT(ctx, environmentProxy(), u, d.tls)
			if err != nil {
				return nil, err
			}
			return packets.NewThreadSafeConn(conn), nil
		},
		KeepAlive:                     uint16(keepAlive / time.Second),
		CleanStartOnInitialConnection: true,
		ConnectUsername:               d.conn.Username,
		ConnectPassword:               []byte(d.conn.Password.Reveal()),
		ReconnectBackoff: func(attempt int) time.Duration {
			if attempt == 0 {
				return 0
			}
			return retryEvery
		},
		// autopaho retries forever: the first failure must reach the caller instead.
		OnConnectError: report,
		ClientConfig:   paho.ClientConfig{ClientID: id},
	}
	if sub == nil {
		cfg.OnConnectionUp = func(*autopaho.ConnectionManager, *paho.Connack) { report(nil) }
	} else {
		cfg.OnPublishReceived = []func(paho.PublishReceived) (bool, error){func(p paho.PublishReceived) (bool, error) {
			sub.push(Event{Message: message5(p.Packet)})
			return true, nil
		}}
		cfg.OnConnectionUp = func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
			go func() { // this callback must not block
				opts := paho.SubscribeOptions{Topic: sub.filter, QoS: subQoS}
				if sub.skip {
					opts.RetainHandling = 2 // the broker sends no retained messages
				}
				_, err := cm.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{opts}})
				if err != nil {
					err = fmt.Errorf("subscribe to %q: %w", sub.filter, err)
				}
				switch {
				case subscribed.CompareAndSwap(false, true):
					report(err)
				case err == nil:
					sub.state(Reconnected, nil)
				case ctx.Err() == nil && !errors.Is(err, autopaho.ConnectionDownError):
					sub.fail(err)
				}
			}()
		}
		cfg.OnConnectionDown = func() bool {
			sub.state(Disconnected, errors.New("connection to the broker lost"))
			return true
		}
	}

	cm, err := autopaho.NewConnection(ctx, cfg)
	if err != nil {
		cancel()
		return nil, err
	}
	cl := client5{cm, cancel}
	select {
	case err = <-first:
	case <-time.After(connectTimeout):
		err = errors.New("timed out")
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		cancel()
		<-cm.Done()
		return nil, err
	}
	return cl, nil
}

func (c client5) publish(ctx context.Context, m Message) error {
	p := &paho.Publish{Topic: m.Topic, Payload: m.Value, QoS: m.QoS, Retain: m.Retained}
	if len(m.Headers) > 0 || m.ContentType != "" || m.CorrelationData != nil {
		p.Properties = &paho.PublishProperties{ContentType: m.ContentType, CorrelationData: m.CorrelationData}
		for _, h := range m.Headers {
			p.Properties.User.Add(h.Key, string(h.Value))
		}
	}
	_, err := c.cm.Publish(ctx, p)
	return err
}

func (c client5) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = c.cm.Disconnect(ctx) // also waits for the connection manager to stop
	c.cancel()
}

func message5(p *paho.Publish) *Message {
	m := &Message{Topic: p.Topic, Value: p.Payload, QoS: p.QoS, Retained: p.Retain, ReceivedAt: time.Now()}
	if props := p.Properties; props != nil {
		m.ContentType, m.CorrelationData = props.ContentType, props.CorrelationData
		for _, u := range props.User {
			m.Headers = append(m.Headers, Header{Key: u.Key, Value: []byte(u.Value)})
		}
	}
	return m
}

// --- MQTT 3.1.1 ---

type client3 struct{ c v3.Client }

func (d *MQTT) open3(ctx context.Context, id string, sub *subscription) (mqttClient, error) {
	server := *d.url
	server.Scheme = "tcp"
	if d.tls != nil {
		server.Scheme = "ssl"
	}
	opts := v3.NewClientOptions().
		AddBroker(server.String()).
		SetClientID(id).
		SetProtocolVersion(4).
		SetCleanSession(true).
		SetUsername(d.conn.Username).
		SetPassword(d.conn.Password.Reveal()).
		SetTLSConfig(d.tls).
		SetKeepAlive(keepAlive).
		SetConnectTimeout(connectTimeout).
		SetCustomOpenConnectionFn(func(_ *url.URL, _ v3.ClientOptions) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, connectTimeout)
			defer cancel()
			return dialMQTT(ctx, environmentProxy(), d.url, d.tls)
		}).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(retryEvery)
	first := make(chan error, 1)
	if sub != nil {
		var subscribed atomic.Bool
		opts.SetDefaultPublishHandler(func(_ v3.Client, p v3.Message) {
			// 3.1.1 cannot ask the broker to hold retained messages back.
			if sub.skip && p.Retained() {
				return
			}
			sub.push(Event{Message: &Message{
				Topic: p.Topic(), Value: p.Payload(), QoS: p.Qos(), Retained: p.Retained(), ReceivedAt: time.Now(),
			}})
		})
		opts.SetOnConnectHandler(func(c v3.Client) {
			t := c.Subscribe(sub.filter, subQoS, nil)
			err := wait(ctx, t)
			if st, ok := t.(*v3.SubscribeToken); ok && err == nil && st.Result()[sub.filter] == 0x80 {
				err = errors.New("refused by the broker")
			}
			if err != nil {
				err = fmt.Errorf("subscribe to %q: %w", sub.filter, err)
			}
			switch {
			case subscribed.CompareAndSwap(false, true):
				first <- err
			case err == nil:
				sub.state(Reconnected, nil)
			case ctx.Err() == nil && c.IsConnectionOpen():
				sub.fail(err)
			}
		})
		opts.SetConnectionLostHandler(func(_ v3.Client, err error) { sub.state(Disconnected, err) })
	}

	c := v3.NewClient(opts)
	err := wait(ctx, c.Connect()) // fails at once: ConnectRetry is off
	if err == nil && sub != nil {
		select {
		case err = <-first:
		case <-time.After(connectTimeout):
			err = errors.New("timed out waiting for the subscription")
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err != nil {
		c.Disconnect(0)
		return nil, err
	}
	return client3{c}, nil
}

// wait returns the result of a paho token, or earlier if ctx ends.
func wait(ctx context.Context, t v3.Token) error {
	select {
	case <-t.Done():
		return t.Error()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c client3) publish(ctx context.Context, m Message) error {
	// While reconnecting, paho accepts a QoS 0 message and drops it without an error.
	if !c.c.IsConnectionOpen() {
		return errors.New("not connected to the broker")
	}
	err := wait(ctx, c.c.Publish(m.Topic, m.QoS, m.Retained, m.Value))
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("%w (the message may still be delivered)", err)
	}
	return err
}

func (c client3) close() { c.c.Disconnect(250) }
