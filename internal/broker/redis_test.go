package broker

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/three-ball/mqdock/internal/config"
)

func openRedis(t *testing.T, c *config.Connection) *Redis {
	t.Helper()
	r, err := NewRedis(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func redisName() string { return fmt.Sprintf("mqdock-test-%d", time.Now().UnixNano()) }

func TestRedisDriver(t *testing.T) {
	for _, name := range testNames(t, config.Redis) {
		t.Run(name, func(t *testing.T) {
			conn := testConn(t, name)
			s := suite{
				open:  func(t *testing.T) Driver { return openRedis(t, testConn(t, name)) },
				topic: func(t *testing.T) string { return redisName() },
			}
			if conn.Password != nil {
				s.badLogin = func(t *testing.T) Driver { return openRedis(t, wrongPassword(t, name)) }
			}
			if conn.TLS == nil { // the replacement dialer does not do TLS
				s.cuttable = func(t *testing.T) (Driver, func(bool)) {
					r, cut := openRedis(t, testConn(t, name)), &cutter{}
					r.cl.Close()
					r.opts.Dialer = cut.dial
					r.cl = redis.NewClient(&r.opts)
					return r, cut.cut
				}
			}
			testDriver(t, s)
			testRefusedTLS(t, conn, func(c *config.Connection) (Driver, error) { return NewRedis(c) })

			t.Run("a pattern follows several channels", func(t *testing.T) {
				d, prefix := openRedis(t, testConn(t, name)), redisName()
				events := subscribe(t, d, Selector{Topic: prefix + ":*"})
				publish(t, d, prefix+":a", "one")
				if m := wantValue(t, events, "one"); m.Topic != prefix+":a" {
					t.Error(m.Topic)
				}
			})

			t.Run("keys", func(t *testing.T) {
				d, ctx, key := openRedis(t, testConn(t, name)), context.Background(), redisName()
				// Only the test writes keys; the driver never does.
				t.Cleanup(func() { d.cl.Del(context.Background(), key, key+":h", key+":l", key+":big") })
				for _, err := range []error{
					d.cl.Set(ctx, key, "hello", time.Minute).Err(),
					d.cl.HSet(ctx, key+":h", "a", "1", "b", "2").Err(),
					d.cl.RPush(ctx, key+":l", "x").Err(),
					d.cl.Set(ctx, key+":big", strings.Repeat("x", maxKey+10), time.Minute).Err(),
				} {
					if err != nil {
						t.Fatal(err)
					}
				}
				read := func(k string) KeyValue {
					kv, err := d.ReadKey(ctx, k)
					if err != nil {
						t.Fatal(err)
					}
					return kv
				}
				if kv := read(key); !kv.Exists || kv.Type != "string" || string(kv.Value) != "hello" || kv.TTL <= 50*time.Second || kv.Truncated {
					t.Errorf("string: %+v", kv)
				}
				if kv := read(key + ":h"); kv.Type != "hash" || len(kv.Fields) != 2 || kv.TTL != 0 {
					t.Errorf("hash: %+v", kv)
				}
				if kv := read(key + ":l"); kv.Type != "list" || kv.Value != nil || kv.Fields != nil {
					t.Errorf("list: %+v", kv)
				}
				if kv := read(key + ":big"); len(kv.Value) != maxKey || !kv.Truncated {
					t.Errorf("big: %d %v", len(kv.Value), kv.Truncated)
				}
				if kv := read(key + ":none"); kv.Exists {
					t.Errorf("missing: %+v", kv)
				}
			})
		})
	}
}
