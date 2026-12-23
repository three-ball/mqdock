package broker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/three-ball/mqdock/internal/config"
)

// The connection most tests use; TestKafkaDriver runs on every Kafka connection.
const mainKafka = "kafka-userpass"

func openKafka(t *testing.T, c *config.Connection) *Kafka {
	t.Helper()
	k, err := NewKafka(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { k.Close() })
	return k
}

func admin(t *testing.T) *kadm.Client {
	t.Helper()
	cl, err := openKafka(t, testConn(t, mainKafka)).connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

func kafkaTopic(t *testing.T, partitions int32) string {
	t.Helper()
	adm := admin(t)
	topic := fmt.Sprintf("mqdock-test-%d", time.Now().UnixNano())
	if _, err := adm.CreateTopic(t.Context(), partitions, -1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := adm.DeleteTopics(ctx, topic); err != nil {
			t.Error(err)
		}
	})
	// Metadata reaches the other brokers a moment after the create call returns.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		offsets, err := adm.ListEndOffsets(t.Context(), topic)
		if err == nil && offsets.Error() == nil && len(offsets[topic]) == int(partitions) {
			return topic
		}
		if time.Now().After(deadline) {
			t.Fatal("topic did not appear:", err, offsets.Error())
		}
	}
}

func TestKafkaDriver(t *testing.T) {
	for _, name := range testNames(t, config.Kafka) {
		t.Run(name, func(t *testing.T) {
			conn := testConn(t, name)
			s := suite{
				open:  func(t *testing.T) Driver { return openKafka(t, testConn(t, name)) },
				topic: func(t *testing.T) string { return kafkaTopic(t, 1) },
			}
			if conn.SASL != nil {
				s.badLogin = func(t *testing.T) Driver { return openKafka(t, wrongPassword(t, name)) }
			}
			// The cutting dialer replaces the TLS dialer, and losing the network looks the
			// same with or without TLS.
			if conn.TLS == nil {
				s.cuttable = func(t *testing.T) (Driver, func(bool)) {
					k, c := openKafka(t, testConn(t, name)), &cutter{}
					k.dial = c.dial
					return k, c.cut
				}
			}
			testDriver(t, s)
			testRefusedTLS(t, conn, func(c *config.Connection) (Driver, error) { return NewKafka(c) })
		})
	}
}

func TestKafkaStartAndRecordFields(t *testing.T) {
	k := openKafka(t, testConn(t, mainKafka))
	topic := kafkaTopic(t, 3)
	two := int32(2)
	send := func(value string) {
		t.Helper()
		err := k.Publish(t.Context(), Message{
			Topic: topic, Key: []byte("key"), Value: []byte(value),
			Headers: []Header{{"h", []byte{0, 1}}, {"h", []byte("again")}},
		}, PublishOpts{Partition: &two})
		if err != nil {
			t.Fatal(err)
		}
	}
	send("a")
	time.Sleep(20 * time.Millisecond)
	middle := time.Now()
	send("b")
	send("c")

	m := wantValue(t, subscribe(t, k, Selector{Topic: topic, From: Earliest}), "a")
	if m.Partition != 2 || m.Offset != 0 || string(m.Key) != "key" || len(m.Headers) != 2 ||
		string(m.Headers[0].Value) != "\x00\x01" || m.BrokerTime.IsZero() || m.ReceivedAt.IsZero() {
		t.Errorf("fields: %+v", m)
	}
	wantValue(t, subscribe(t, k, Selector{Topic: topic, From: AtOffset, Offset: 2}), "c")
	wantValue(t, subscribe(t, k, Selector{Topic: topic, From: AtOffset, Offset: -5}), "a")
	wantValue(t, subscribe(t, k, Selector{Topic: topic, From: AtTime, Time: middle}), "b")
	// Past the end: only new records, never a replay.
	for _, sel := range []Selector{{Topic: topic, From: AtOffset, Offset: 999}, {Topic: topic, From: AtTime, Time: time.Now().Add(time.Hour)}} {
		events := subscribe(t, k, sel)
		send("new")
		wantValue(t, events, "new")
	}

	bad := int32(9)
	if err := k.Publish(t.Context(), Message{Topic: topic}, PublishOpts{Partition: &bad}); err == nil {
		t.Error("publish to a missing partition succeeded")
	}
}

func TestKafkaUnknownTopicAndNoGroups(t *testing.T) {
	k := openKafka(t, testConn(t, mainKafka))
	adm := admin(t)
	groups := func() []string {
		g, err := adm.ListGroups(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		names := g.Groups()
		slices.Sort(names)
		return names
	}
	before := groups()
	if _, err := k.Subscribe(t.Context(), Selector{Topic: "mqdock-test-missing"}); err == nil {
		t.Error("subscribe to a missing topic succeeded")
	} else {
		t.Log(err)
	}
	topic := kafkaTopic(t, 3)
	events := subscribe(t, k, Selector{Topic: topic, From: Earliest})
	publish(t, k, topic, "v")
	wantValue(t, events, "v")
	for _, g := range groups() {
		if !slices.Contains(before, g) {
			t.Errorf("new consumer group %q", g)
		}
	}
}

func TestKafkaBadTLSFiles(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(bad, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tls := range []*config.TLS{{CAFile: bad}, {CAFile: bad + ".none"}, {CertFile: bad, KeyFile: bad}} {
		if _, err := NewKafka(&config.Connection{Name: "k", TLS: tls}); err == nil {
			t.Errorf("accepted %+v", tls)
		}
	}
}
