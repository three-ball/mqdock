package server

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/registry"
	"github.com/three-ball/mqdock/internal/secret"
	"github.com/three-ball/mqdock/internal/store"
)

func TestManageConnections(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	file := filepath.Join(t.TempDir(), "key")
	os.WriteFile(file, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600)
	key, err := secret.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := registry.New(context.Background(), registry.Options{DB: db, Key: key, File: testConnections(t)})
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeBroker{}
	e := newEnv(t, func(o *Options) { o.Registry, o.Open, o.Audit = reg, f.open, audit.New(db) })
	admin, editor := e.login("admin"), e.login("editor")

	body := `{"name":"mine","kind":"mqtt","address":["broker.test:1883"],"username":"app","password":"typed-secret","mode":"read-write","publish_allowlist":["test/#"]}`
	for _, call := range [][2]string{{"POST", "/api/connections"}, {"PUT", "/api/connections/mine"}, {"DELETE", "/api/connections/mine"}, {"POST", "/api/connection-test"}} {
		if w := e.request(editor, call[0], call[1], body); w.Code != 403 {
			t.Error("an editor:", call, w.Code)
		}
	}
	w := e.request(admin, "POST", "/api/connections", body)
	if w.Code != 201 || strings.Contains(w.Body.String(), "typed-secret") {
		t.Fatal(w.Code, w.Body)
	}
	if c := decode[connectionJSON](t, w); c.Source != "ui" || c.Address[0] != "broker.test:1883" || !c.PasswordSet {
		t.Errorf("%+v", c)
	}
	publish := func() int {
		return e.request(editor, "POST", "/api/connections/mine/publish", `{"topic":"test/a","value":"x"}`).Code
	}
	if code := publish(); code != 204 {
		t.Fatal("publish:", code)
	}

	// After a change the old broker client is closed and the new rules hold.
	changed := strings.Replace(body, `"read-write"`, `"read-only"`, 1)
	if w := e.request(admin, "PUT", "/api/connections/mine", changed); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if code := publish(); code != 403 {
		t.Error("published on a connection made read-only:", code)
	}
	if w := e.request(admin, "PUT", "/api/connections/emqx", body); w.Code != 409 {
		t.Error("changed a file connection:", w.Code)
	}
	if w := e.request(admin, "DELETE", "/api/connections/mine", ""); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	if code := publish(); code != 404 {
		t.Error("published on a deleted connection:", code)
	}
	log := e.request(admin, "GET", "/api/audit", "").Body.String()
	if !strings.Contains(log, "connection.create") || !strings.Contains(log, "connection.delete") || strings.Contains(log, "typed-secret") {
		t.Error("audit:", log)
	}
}
