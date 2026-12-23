package broker

import (
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/config"
)

const mainMQTT = "mqtt-userpass"

var mqttVersions = []string{"5", "3.1.1"}

func openMQTT(t *testing.T, c *config.Connection, version string) *MQTT {
	t.Helper()
	c.MQTTVersion = version
	d, err := NewMQTT(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func mqttTopic(*testing.T) string { return "mqdock-test/" + rand.Text()[:10] }

// proxy forwards to the broker, and can drop every connection and refuse new ones.
func proxy(t *testing.T, c *config.Connection) func(cut bool) {
	t.Helper()
	u, err := url.Parse(c.URL)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	target, cut := u.Host, &cutter{}
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			broker, err := cut.dial(context.Background(), "tcp", target)
			if err != nil {
				client.Close()
				continue
			}
			go func() { _, _ = io.Copy(broker, client); broker.Close() }()
			go func() { _, _ = io.Copy(client, broker); client.Close() }()
		}
	}()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	u.Host = "localhost:" + port // the broker certificate names localhost
	c.URL = u.String()
	return cut.cut
}

func TestMQTTDriver(t *testing.T) {
	for _, name := range testNames(t, config.MQTT) {
		for _, version := range mqttVersions {
			t.Run(name+"/"+version, func(t *testing.T) {
				conn := testConn(t, name)
				s := suite{
					open:   func(t *testing.T) Driver { return openMQTT(t, testConn(t, name), version) },
					topic:  mqttTopic,
					ackQoS: 1,
					cuttable: func(t *testing.T) (Driver, func(bool)) {
						c := testConn(t, name)
						cut := proxy(t, c)
						return openMQTT(t, c, version), cut
					},
				}
				if conn.Username != "" {
					s.badLogin = func(t *testing.T) Driver { return openMQTT(t, wrongPassword(t, name), version) }
				}
				testDriver(t, s)
				testRefusedTLS(t, conn, func(c *config.Connection) (Driver, error) {
					c.MQTTVersion = version
					return NewMQTT(c)
				})
			})
		}
	}
}

func TestMQTTRetainedWildcardQoS(t *testing.T) {
	for _, version := range mqttVersions {
		t.Run(version, func(t *testing.T) {
			d := openMQTT(t, testConn(t, mainMQTT), version)
			root := mqttTopic(t)
			retain := func(value []byte) {
				if err := d.Publish(context.Background(), Message{Topic: root + "/r", Value: value, QoS: 1, Retained: true}, PublishOpts{}); err != nil {
					t.Fatal(err)
				}
			}
			retain([]byte("old"))
			t.Cleanup(func() { retain(nil) }) // an empty retained message removes it

			m := wantValue(t, subscribe(t, d, Selector{Topic: root + "/r"}), "old")
			if !m.Retained || m.QoS != 1 {
				t.Errorf("retained=%v qos=%d", m.Retained, m.QoS)
			}

			events := subscribe(t, d, Selector{Topic: root + "/#", SkipRetained: true})
			for qos := range byte(3) {
				value := string('a' + rune(qos))
				if err := d.Publish(t.Context(), Message{Topic: root + "/x/y", Value: []byte(value), QoS: qos}, PublishOpts{}); err != nil {
					t.Fatal(err)
				}
				// The retained "old" would come first if it were not skipped.
				if m := wantValue(t, events, value); m.QoS != qos || m.Topic != root+"/x/y" || m.Retained {
					t.Errorf("got %+v, want qos %d", m, qos)
				}
			}

			if _, err := d.Subscribe(t.Context(), Selector{Topic: root + "/#/bad"}); err == nil {
				t.Error("subscribe to a bad filter succeeded")
			}
			if _, err := d.Subscribe(t.Context(), Selector{Topic: root, From: Earliest}); err == nil {
				t.Error("subscribe from earliest succeeded")
			}
		})
	}
}

func TestMQTTProperties(t *testing.T) {
	d5 := openMQTT(t, testConn(t, mainMQTT), "5")
	topic := mqttTopic(t)
	events := subscribe(t, d5, Selector{Topic: topic})
	m := Message{
		Topic: topic, Value: []byte("v"), ContentType: "application/json", CorrelationData: []byte{0, 7},
		Headers: []Header{{"k", []byte("1")}, {"k", []byte("2")}},
	}
	if err := d5.Publish(t.Context(), m, PublishOpts{}); err != nil {
		t.Fatal(err)
	}
	got := wantValue(t, events, "v")
	if got.ContentType != m.ContentType || string(got.CorrelationData) != "\x00\x07" || len(got.Headers) != 2 ||
		string(got.Headers[1].Value) != "2" || got.ReceivedAt.IsZero() {
		t.Errorf("got %+v", got)
	}
}

// What the protocol cannot carry is refused before anything is sent: no broker needed.
func TestPublishRefusals(t *testing.T) {
	zero := int32(0)
	for _, tt := range []struct {
		version string
		m       Message
		opt     PublishOpts
	}{
		{"3.1.1", Message{Topic: "t", ContentType: "x"}, PublishOpts{}},
		{"3.1.1", Message{Topic: "t", Headers: []Header{{Key: "k"}}}, PublishOpts{}},
		{"3.1.1", Message{Topic: "t", CorrelationData: []byte("c")}, PublishOpts{}},
		{"5", Message{Topic: "t", Headers: []Header{{"k", []byte{0xff}}}}, PublishOpts{}},
		{"5", Message{Topic: "t", Key: []byte("k")}, PublishOpts{}},
		{"5", Message{Topic: "t"}, PublishOpts{Partition: &zero}},
		{"5", Message{Topic: "t", QoS: 3}, PublishOpts{}},
		{"5", Message{Topic: "a/+"}, PublishOpts{}},
		{"5", Message{}, PublishOpts{}},
	} {
		d, err := NewMQTT(&config.Connection{Name: "m", URL: "mqtt://127.0.0.1:1", MQTTVersion: tt.version})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Publish(t.Context(), tt.m, tt.opt); err == nil {
			t.Errorf("%s accepted %+v %+v", tt.version, tt.m, tt.opt)
		}
		d.Close()
	}
	k, err := NewKafka(&config.Connection{Name: "k", Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []Message{{Topic: "t", QoS: 1}, {Topic: "t", Retained: true}, {Topic: "t", ContentType: "x"}} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		if err := k.Publish(ctx, m, PublishOpts{}); err == nil || ctx.Err() != nil {
			t.Errorf("kafka: %+v: %v", m, err)
		}
		cancel()
	}
	k.Close()
}
