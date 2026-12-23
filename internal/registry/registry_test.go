package registry

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/secret"
	"github.com/three-ball/mqdock/internal/store"
)

func key(t *testing.T, fill byte) *secret.Key {
	t.Helper()
	file := filepath.Join(t.TempDir(), "key")
	data := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{fill}, 32))
	if err := os.WriteFile(file, []byte(data+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	k, err := secret.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func ptr(s string) *string { return &s }

func input() Input {
	return Input{Spec: Spec{Name: "events", Kind: config.Kafka, Address: []string{"broker.test:9092"},
		Username: "app", SASLMechanism: "scram-sha-256"}, Password: ptr("s3cret-value")}
}

func TestSaveAndReload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	file := []*config.Connection{{Name: "from-file", Kind: config.Kafka, Brokers: []string{"a:1"}}}
	open := func(k *secret.Key) *Registry {
		r, err := New(ctx, Options{DB: db, File: file, Key: k, NoKey: "no key"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := open(key(t, 1))
	c, err := r.Create(ctx, input())
	if err != nil || c.Source != UI || c.Mode != config.ReadOnly || c.SASL.Password.Reveal() != "s3cret-value" {
		t.Fatal(c, err)
	}
	for _, name := range []string{"events", "EVENTS", "From-File"} {
		in := input()
		in.Name = name
		if _, err := r.Create(ctx, in); !errors.Is(err, ErrExists) {
			t.Error(name, err)
		}
	}
	if _, err := r.Update(ctx, "from-file", input()); !errors.Is(err, ErrFromFile) {
		t.Error(err)
	}

	// Nothing secret lies in the database in clear.
	var spec string
	var sealed []byte
	if err := db.QueryRow(`SELECT config, secret FROM connections`).Scan(&spec, &sealed); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(spec, "s3cret") || bytes.Contains(sealed, []byte("s3cret")) {
		t.Fatal("the password is stored in clear")
	}

	// An update without a password keeps it, but not for another address.
	in := input()
	in.Password, in.Mode, in.PublishAllowlist = nil, config.ReadWrite, []string{"test.*"}
	if c, err = r.Update(ctx, "events", in); err != nil || c.SASL.Password.Reveal() != "s3cret-value" || c.Mode != config.ReadWrite {
		t.Fatal(c, err)
	}
	for name, move := range map[string]func(*Input){
		"address": func(i *Input) { i.Address = []string{"attacker.test:9092"} },
		"tls":     func(i *Input) { i.TLS = true },
	} {
		moved := in
		move(&moved)
		var bad InvalidError
		if _, err := r.Update(ctx, "events", moved); !errors.As(err, &bad) {
			t.Error(name, "kept the password:", err)
		}
		if _, err := r.Draft("events", moved); !errors.As(err, &bad) {
			t.Error(name, "tested with the password:", err)
		}
	}

	// After a restart it is there; with another key or none it is not, and nothing can be saved.
	if c := open(key(t, 1)).Get("events"); c == nil || c.SASL.Password.Reveal() != "s3cret-value" {
		t.Fatal("lost after a restart")
	}
	for name, k := range map[string]*secret.Key{"wrong": key(t, 2), "none": nil} {
		r := open(k)
		if r.Get("events") != nil || r.Get("from-file") == nil || len(r.Problems()) != 1 || r.Disabled() == "" {
			t.Error(name, "key:", r.Problems())
		}
	}

	// Changing the stored address makes the secrets unreadable.
	if _, err := db.Exec(`UPDATE connections SET config = replace(config, 'broker.test', 'attacker.test')`); err != nil {
		t.Fatal(err)
	}
	if open(key(t, 1)).Get("events") != nil {
		t.Error("opened secrets for an address changed in the database")
	}
	if _, err := db.Exec(`UPDATE connections SET config = replace(config, 'attacker.test', 'broker.test')`); err != nil {
		t.Fatal(err)
	}

	if n, err := Rotate(ctx, db, key(t, 1), key(t, 2)); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if open(key(t, 2)).Get("events") == nil || open(key(t, 1)).Get("events") != nil {
		t.Error("rotation did not move to the new key")
	}
	r = open(key(t, 2))
	if err := r.Delete(ctx, "events"); err != nil || r.Get("events") != nil {
		t.Error(err)
	}
}

func TestRefused(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r, err := New(context.Background(), Options{DB: db, Key: key(t, 1), Hosts: []string{"*.test", "10.0.0.0/8"}})
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Input){
		"host not allowed":      func(i *Input) { i.Address = []string{"example.com:9092"} },
		"ip not allowed":        func(i *Input) { i.Address = []string{"127.0.0.1:9092"} },
		"a url":                 func(i *Input) { i.Address = []string{"kafka://broker.test:9092"} },
		"bad name":              func(i *Input) { i.Name = "a b" },
		"bad certificate":       func(i *Input) { i.TLS, i.CA = true, ptr("not a certificate") },
		"key without cert":      func(i *Input) { i.TLS, i.Key = true, ptr("x") },
		"user without password": func(i *Input) { i.Password = nil },
	} {
		in := input()
		change(&in)
		var bad InvalidError
		if _, err := r.Create(context.Background(), in); !errors.As(err, &bad) {
			t.Error(name, err)
		}
	}
	in := input()
	in.Address = []string{"10.1.2.3:9092"}
	if _, err := r.Create(context.Background(), in); err != nil {
		t.Error(err)
	}
}
