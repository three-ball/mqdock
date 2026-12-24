// Package policy decides who may publish and who may read. The client and the flow engine
// both go through it.
package policy

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/three-ball/mqdock/internal/config"
)

// ErrDenied matches every refusal with errors.Is.
var ErrDenied = errors.New("denied")

// Role of a signed-in user. The zero value has no rights.
type Role int

// Roles, each including the rights of the one before.
const (
	Viewer Role = iota + 1
	Editor
	Admin
)

// User is the caller. A nil *User is the CLI, which has no users: role checks are skipped,
// mode and allowlist still apply.
type User struct{ Role Role }

// CanRead reports whether the user may see messages of the connection.
func CanRead(u *User, c *config.Connection) error {
	if u == nil {
		return nil
	}
	need := Viewer
	switch c.MinRoleRead {
	case config.Viewer:
	case config.Editor:
		need = Editor
	default:
		return deny(c, "unknown min_role_read")
	}
	if u.Role < need {
		return deny(c, "your role cannot read it")
	}
	return nil
}

// CanWrite reports whether the user may publish to the topic of the connection.
func CanWrite(u *User, c *config.Connection, topic string) error {
	if u != nil {
		if u.Role < Editor {
			return deny(c, "publishing needs the editor role")
		}
		// No publishing on a connection the user cannot even see.
		if err := CanRead(u, c); err != nil {
			return err
		}
	}
	if c.Mode != config.ReadWrite {
		return deny(c, "the connection is read-only")
	}
	if topic == "" || strings.ContainsRune(topic, 0) || (c.Kind == config.MQTT && strings.ContainsAny(topic, "+#")) {
		return deny(c, fmt.Sprintf("%q is not a topic you can publish to", topic))
	}
	for _, pattern := range c.PublishAllowlist {
		if MatchTopic(c.Kind, pattern, topic) {
			return nil
		}
	}
	return deny(c, fmt.Sprintf("topic %q is not in publish_allowlist", topic))
}

// MatchTopic matches a topic against a pattern, as the kind of connection writes them.
func MatchTopic(kind, pattern, topic string) bool {
	if kind == config.MQTT {
		return matchFilter(pattern, topic)
	}
	// Kafka topic names have no '/', so '*' matches any run of characters.
	if kind == config.Kafka && strings.ContainsRune(topic, '/') {
		return false
	}
	ok, err := path.Match(pattern, topic)
	return ok && err == nil
}

// matchFilter matches a topic against an MQTT topic filter.
func matchFilter(filter, topic string) bool {
	f, t := strings.Split(filter, "/"), strings.Split(topic, "/")
	// MQTT: a wildcard at the first level does not match $SYS and other '$' topics.
	if strings.HasPrefix(topic, "$") && (f[0] == "+" || f[0] == "#") {
		return false
	}
	for i, level := range f {
		if level == "#" {
			return true // also matches the parent level: "a/#" matches "a"
		}
		if i >= len(t) || (level != "+" && level != t[i]) {
			return false
		}
	}
	return len(f) == len(t)
}

func deny(c *config.Connection, reason string) error {
	return fmt.Errorf("connection %q: %w: %s", c.Name, ErrDenied, reason)
}
