package policy

import (
	"errors"
	"testing"

	"github.com/three-ball/mqdock/internal/config"
)

func TestCanWrite(t *testing.T) {
	mqtt := func(mode string, allow ...string) *config.Connection {
		return &config.Connection{Name: "m", Kind: config.MQTT, Mode: mode, MinRoleRead: config.Viewer, PublishAllowlist: allow}
	}
	kafka := &config.Connection{Name: "k", Kind: config.Kafka, Mode: config.ReadWrite, MinRoleRead: config.Viewer, PublishAllowlist: []string{"test.*", "exact"}}
	restricted := mqtt(config.ReadWrite, "#")
	restricted.MinRoleRead = config.Editor
	rw := config.ReadWrite
	viewer, editor, admin := &User{Viewer}, &User{Editor}, &User{Admin}

	tests := []struct {
		name  string
		user  *User
		conn  *config.Connection
		topic string
		ok    bool
	}{
		{"cli", nil, mqtt(rw, "test/#"), "test/a/b", true},
		{"editor", editor, mqtt(rw, "test/#"), "test/a", true},
		{"admin", admin, mqtt(rw, "test/#"), "test/a", true},
		{"editor on restricted", editor, restricted, "x", true},
		{"viewer", viewer, mqtt(rw, "test/#"), "test/a", false},
		{"no role", &User{}, mqtt(rw, "test/#"), "test/a", false},
		{"read-only", admin, mqtt(config.ReadOnly, "#"), "test/a", false},
		{"read-only cli", nil, mqtt(config.ReadOnly, "#"), "test/a", false},
		{"unset mode", nil, mqtt("", "#"), "test/a", false},
		{"empty allowlist", nil, mqtt(rw), "test/a", false},
		{"outside allowlist", nil, mqtt(rw, "test/#"), "prod/a", false},
		{"prefix is not a level", nil, mqtt(rw, "test/#"), "testing/a", false},
		{"hash matches parent", nil, mqtt(rw, "test/#"), "test", true},
		{"plus one level", nil, mqtt(rw, "test/+/up"), "test/d1/up", true},
		{"redis glob", editor, &config.Connection{Name: "r", Kind: config.Redis, Mode: rw, MinRoleRead: config.Viewer, PublishAllowlist: []string{"test:*"}}, "test:a", true},
		{"redis star stops at a slash", editor, &config.Connection{Name: "r", Kind: config.Redis, Mode: rw, MinRoleRead: config.Viewer, PublishAllowlist: []string{"test:*"}}, "test:a/b", false},
		{"plus not two levels", nil, mqtt(rw, "test/+/up"), "test/d1/x/up", false},
		{"exact not child", nil, mqtt(rw, "test/a"), "test/a/b", false},
		{"wildcard topic", nil, mqtt(rw, "#"), "test/#", false},
		{"plus topic", nil, mqtt(rw, "#"), "test/+", false},
		{"empty topic", nil, mqtt(rw, "#"), "", false},
		{"sys by hash", nil, mqtt(rw, "#"), "$SYS/x", false},
		{"sys by plus", nil, mqtt(rw, "+/x"), "$SYS/x", false},
		{"sys named", nil, mqtt(rw, "$SYS/#"), "$SYS/x", true},
		{"kafka glob", nil, kafka, "test.a.b", true},
		{"kafka exact", nil, kafka, "exact", true},
		{"kafka outside", nil, kafka, "prod.a", false},
		{"kafka dot is literal", nil, kafka, "testXa", false},
		{"kafka slash", nil, kafka, "test.a/b", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CanWrite(tt.user, tt.conn, tt.topic)
			if tt.ok && err != nil || !tt.ok && !errors.Is(err, ErrDenied) {
				t.Errorf("CanWrite(%q) = %v, want allowed=%v", tt.topic, err, tt.ok)
			}
		})
	}
}

func TestCanRead(t *testing.T) {
	conn := func(min string) *config.Connection { return &config.Connection{Name: "c", MinRoleRead: min} }
	tests := []struct {
		name string
		user *User
		min  string
		ok   bool
	}{
		{"cli", nil, config.Editor, true},
		{"viewer", &User{Viewer}, config.Viewer, true},
		{"viewer on restricted", &User{Viewer}, config.Editor, false},
		{"editor on restricted", &User{Editor}, config.Editor, true},
		{"no role", &User{}, config.Viewer, false},
		{"unset min role", &User{Admin}, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CanRead(tt.user, conn(tt.min))
			if tt.ok && err != nil || !tt.ok && !errors.Is(err, ErrDenied) {
				t.Errorf("CanRead = %v, want allowed=%v", err, tt.ok)
			}
		})
	}
}
