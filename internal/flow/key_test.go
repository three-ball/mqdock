package flow

import (
	"context"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

// keys is a Redis whose keys appear some time after it is opened.
type keys struct {
	fakeDriver
	from  time.Time
	value string
}

func (k keys) ReadKey(context.Context, string) (broker.KeyValue, error) {
	if time.Now().Before(k.from) {
		return broker.KeyValue{}, nil
	}
	return broker.KeyValue{Exists: true, Type: "string", Value: []byte(k.value)}, nil
}

func TestExpectKey(t *testing.T) {
	redis := &config.Connection{Name: "r", Kind: config.Redis, Mode: config.ReadOnly, MinRoleRead: config.Viewer}
	for name, c := range map[string]struct {
		after time.Duration
		value string
		want  []string
	}{
		"appears in time":   {150 * time.Millisecond, `{"n":1}`, []string{"passed"}},
		"never appears":     {time.Hour, "", []string{"failed: the key does not exist"}},
		"appears but wrong": {0, `{"n":2}`, []string{"failed: within 400ms"}},
	} {
		t.Run(name, func(t *testing.T) {
			flow, err := Load(write(t, "name: f\ntimeout: 2s\nsteps:\n- {id: seen, expect: {conn: r, key: 'd:1', assert: [{jsonpath: $.n, equals: 1}], within: 400ms}}\n"))
			if err != nil {
				t.Fatal(err)
			}
			run, err := flow.Render()
			if err != nil {
				t.Fatal(err)
			}
			d := keys{fakeDriver{&fake{}, "r"}, time.Now().Add(c.after), c.value}
			engine := &Engine{Connections: []*config.Connection{redis}, Open: func(*config.Connection) (broker.Driver, error) { return d, nil }}
			assertSteps(t, engine.Run(t.Context(), run), c.want...)
		})
	}
}
