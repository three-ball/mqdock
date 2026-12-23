package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestLoadExample(t *testing.T) {
	t.Setenv("MQDOCK_TEST_MQTT_PASSWORD", "env-secret-value")
	conns, err := Load("testdata/connections.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m, k := conns[0], conns[1]
	if m.Password.Reveal() != "env-secret-value" || m.MQTTVersion != "3.1.1" || m.Mode != ReadWrite || m.MinRoleRead != Viewer {
		t.Errorf("mqtt: %+v", m)
	}
	if k.SASL.Password.Reveal() != "file-secret-value" || k.Mode != ReadOnly || k.MinRoleRead != Editor {
		t.Errorf("kafka: %+v", k)
	}

	var out bytes.Buffer
	for _, v := range []any{conns, m, *m, k.SASL, *k.SASL, *m.Password, m.Password} {
		fmt.Fprintf(&out, "%v %+v %#v %s\n", v, v, v, v)
		slog.New(slog.NewTextHandler(&out, nil)).Info("x", "v", v)
		slog.New(slog.NewJSONHandler(&out, nil)).Info("x", "v", v)
		j, _ := json.Marshal(v)
		y, _ := yaml.Marshal(v)
		out.Write(j)
		out.Write(y)
	}
	if s := out.String(); strings.Contains(s, "secret-value") {
		t.Errorf("secret leaked:\n%s", s)
	}
}

func TestLoadErrors(t *testing.T) {
	const mqtt = "connections:\n- name: a\n  kind: mqtt\n  url: mqtt://h:1883\n"  // next line is 5
	const kafka = "connections:\n- name: a\n  kind: kafka\n  brokers: [h:9092]\n" // next line is 5
	tests := []struct{ name, yaml, want string }{
		{"empty file", "", "no connections"},
		{"unknown field", mqtt + "  pasword: {env: X}\n", "line 5"},
		{"plain password", mqtt + "  username: u\n  password: hunter2\n", "line 6"},
		{"plain password in sasl", kafka + "  sasl:\n    mechanism: plain\n    username: u\n    password: hunter2\n", "line 8"},
		{"wrong type", kafka + "  sasl: hunter2\n", "line 5"},
		{"backtick in value", kafka + "  sasl: a`hunter2\n", "line 5"},
		{"merged root", "<<: {connections: [{name: a}]}\n", "kind must be"},
		{"password in url", "connections:\n- name: a\n  kind: mqtt\n  url: mqtt://u:hunter2@h:1883\n", "line 4: connection 1: put the login"},
		{"bad scheme", "connections:\n- name: a\n  kind: mqtt\n  url: http://u:hunter2@h:1\n", "line 4"},
		{"no port", "connections:\n- name: a\n  kind: mqtt\n  url: mqtt://h\n", "line 4"},
		{"tls without mqtts", mqtt + "  tls: {}\n", "line 5"},
		{"cert without key", kafka + "  tls: {cert_file: c}\n", "cert_file and key_file"},
		{"env not set", mqtt + "  username: u\n  password: {env: MQDOCK_NOPE}\n", "line 6: connection 1: environment variable MQDOCK_NOPE"},
		{"missing secret file", mqtt + "  username: u\n  password: {file: nope}\n", "line 6"},
		{"bad mode", mqtt + "  mode: rw\n", "line 5: connection 1: mode"},
		{"bad role", mqtt + "  min_role_read: admin\n", "line 5"},
		{"bad version", mqtt + "  mqtt_version: \"4\"\n", "line 5"},
		{"hash not last", mqtt + "  publish_allowlist: [\"a/#/b\"]\n", "line 5"},
		{"plus inside level", mqtt + "  publish_allowlist: [\"a+\"]\n", "bad topic filter"},
		{"bad glob", kafka + "  publish_allowlist: [\"a[\"]\n", "line 5"},
		{"kafka with username", kafka + "  username: u\n", "line 5"},
		{"mqtt with brokers", mqtt + "  brokers: [h:1]\n", "line 5"},
		{"bad broker", "connections:\n- name: a\n  kind: kafka\n  brokers: [h]\n", "line 4"},
		{"bad sasl", kafka + "  sasl: {mechanism: md5}\n", "line 5"},
		{"redis with brokers", "connections:\n- name: a\n  kind: redis\n  url: redis://h:1\n  brokers: [h:1]\n", "line 5: connection 1: brokers is for kafka"},
		{"redis login in url", "connections:\n- name: a\n  kind: redis\n  url: redis://u:p@h:1\n", "line 4: connection 1: put the login"},
		{"no name", "connections:\n- kind: mqtt\n", "line 2: connection 1: name"},
		{"null entry", "connections:\n- ~\n", "line 2: connection 1: is empty"},
		{"duplicate", mqtt + "- name: a\n  kind: mqtt\n  url: mqtt://h:1\n", "line 5: connection 2: duplicate"},
		{"two documents", mqtt + "---\nconnections: []\n", "one YAML document"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parse([]byte(tt.yaml), "testdata")
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
			if strings.Contains(err.Error(), "hunter") {
				t.Errorf("error leaks the password: %v", err)
			}
		})
	}
}
