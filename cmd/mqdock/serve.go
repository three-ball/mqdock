package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/library"
	"github.com/three-ball/mqdock/internal/registry"
	"github.com/three-ball/mqdock/internal/runner"
	"github.com/three-ball/mqdock/internal/schema"
	"github.com/three-ball/mqdock/internal/secret"
	"github.com/three-ball/mqdock/internal/server"
	"github.com/three-ball/mqdock/internal/store"
	"github.com/three-ball/mqdock/web"
)

const defaultListen = "127.0.0.1:8080"

func listenDefault() string { return cmp.Or(os.Getenv("MQDOCK_LISTEN_ADDR"), defaultListen) }

func dataDirFlag(fs *flag.FlagSet) *string {
	return fs.String("data-dir", cmp.Or(os.Getenv("MQDOCK_DATA_DIR"), "mqdock-data"), "`directory` of the database; the default can be set with MQDOCK_DATA_DIR")
}

func serve(ctx context.Context, args []string, stderr io.Writer) error {
	cmd := newCommand("serve", "", stderr)
	listen := cmd.flags.String("listen", listenDefault(), "`address` of the web UI; the default can be set with MQDOCK_LISTEN_ADDR")
	dataDir := dataDirFlag(cmd.flags)
	if _, err := cmd.arguments(args, 0); err != nil {
		return err
	}
	conns, err := serveConnections(cmd)
	if err != nil {
		return err
	}
	key, noKey, err := masterKey()
	if err != nil {
		return err
	}
	db, err := store.FromEnv(*dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	log := slog.New(slog.NewTextHandler(stderr, nil))
	users := auth.New(db)
	if err := bootstrap(ctx, users, log); err != nil {
		return err
	}
	registry, err := registry.New(ctx, registry.Options{
		DB: db, File: conns, Key: key, NoKey: noKey,
		Hosts: strings.FieldsFunc(os.Getenv("MQDOCK_CONNECTION_HOST_ALLOWLIST"), func(r rune) bool { return r == ',' || r == ' ' }),
	})
	if err != nil {
		return err
	}
	for _, problem := range registry.Problems() {
		log.Error("a saved connection is left out", "reason", problem)
	}
	keep, err := runRetention()
	if err != nil {
		return err
	}
	schemas, err := schema.Load(db)
	if err != nil {
		return fmt.Errorf("protobuf schemas: %w", err)
	}
	runs, err := runner.New(db, keep, log)
	if err != nil {
		return err
	}
	ui, err := fs.Sub(web.Dist, "dist")
	if err != nil {
		return err
	}
	app := server.New(server.Options{
		UI:   ui,
		Auth: users, Audit: audit.New(db), Registry: registry,
		DB: db, Templates: library.Templates(db), Flows: library.Flows(db), Runner: runs, Schemas: schemas,
		// Only variables named for this: editors can read them through a template.
		Env:          func(name string) (string, bool) { return os.LookupEnv("MQDOCK_VAR_" + name) },
		SecureCookie: os.Getenv("MQDOCK_SECURE_COOKIE") != "", Log: log,
	})
	defer app.Close()
	return server.Serve(ctx, *listen, os.Getenv("MQDOCK_TLS_CERT_FILE"), os.Getenv("MQDOCK_TLS_KEY_FILE"), app, log)
}

// serveConnections reads the config file. The server can do without one, since connections
// can also be made in the UI, but not without a file that was asked for.
func serveConnections(cmd command) ([]*config.Connection, error) {
	conns, err := cmd.connections()
	asked := os.Getenv("MQDOCK_CONFIG") != ""
	cmd.flags.Visit(func(f *flag.Flag) { asked = asked || f.Name == "config" })
	if errors.Is(err, fs.ErrNotExist) && !asked {
		return nil, nil
	}
	return conns, err
}

// masterKey reads the key that encrypts saved secrets, or says why there is none.
func masterKey() (*secret.Key, string, error) {
	file := os.Getenv("MQDOCK_MASTER_KEY_FILE")
	if file == "" {
		return nil, "set MQDOCK_MASTER_KEY_FILE on the server to save connections here", nil
	}
	key, err := secret.Load(file)
	if err != nil {
		return nil, "", fmt.Errorf("MQDOCK_MASTER_KEY_FILE: %w", err)
	}
	return key, "", nil
}

// rotateKey encrypts the saved secrets under a new key.
func rotateKey(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cmd := newCommand("rotate-key", "", stderr)
	next := cmd.flags.String("new-key-file", "", "`file` with the new master key; the old one is read from MQDOCK_MASTER_KEY_FILE")
	dataDir := dataDirFlag(cmd.flags)
	if _, err := cmd.arguments(args, 0); err != nil {
		return err
	}
	old, noKey, err := masterKey()
	if err != nil {
		return err
	}
	if old == nil {
		return errors.New(noKey)
	}
	to, err := secret.Load(*next)
	if err != nil {
		return fmt.Errorf("-new-key-file: %w", err)
	}
	db, err := store.FromEnv(*dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	n, err := registry.Rotate(ctx, db, old, to)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "encrypted %d connections with the new key; start the server with MQDOCK_MASTER_KEY_FILE=%s\n", n, *next)
	return nil
}

// runRetention reads how long the history of runs is kept, as a number of days.
func runRetention() (time.Duration, error) {
	v := os.Getenv("MQDOCK_RUN_RETENTION")
	if v == "" {
		return runner.Keep, nil
	}
	days, err := strconv.Atoi(strings.TrimSuffix(v, "d"))
	if err != nil || days < 1 {
		return 0, fmt.Errorf("MQDOCK_RUN_RETENTION: %q is not a number of days such as 30d", v)
	}
	return time.Duration(days) * 24 * time.Hour, nil
}

// bootstrap makes the first admin from the environment, on a database without users.
func bootstrap(ctx context.Context, users *auth.Service, log *slog.Logger) error {
	n, err := users.Count(ctx)
	if err != nil || n > 0 {
		return err
	}
	name, file := os.Getenv("MQDOCK_ADMIN_USER"), os.Getenv("MQDOCK_ADMIN_PASSWORD_FILE")
	if name == "" || file == "" {
		log.Warn("nobody can sign in yet: run \"mqdock user create <name> -role admin\", or set MQDOCK_ADMIN_USER and MQDOCK_ADMIN_PASSWORD_FILE")
		return nil
	}
	password, err := os.ReadFile(file)
	if err != nil {
		return fmt.Errorf("MQDOCK_ADMIN_PASSWORD_FILE: %w", err)
	}
	if _, err := users.Bootstrap(ctx, name, strings.TrimRight(string(password), "\r\n")); err != nil {
		return fmt.Errorf("first admin: %w", err)
	}
	log.Info("created the first admin", "username", name)
	return nil
}

// healthcheck is for the container image, which has no shell and no curl.
func healthcheck(ctx context.Context, stderr io.Writer) error {
	host, port, err := net.SplitHostPort(listenDefault())
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	scheme, client := "http", &http.Client{Timeout: 3 * time.Second}
	if os.Getenv("MQDOCK_TLS_CERT_FILE") != "" {
		scheme = "https"
		// The certificate names the public host, not this address, and nothing secret is sent.
		client.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+net.JoinHostPort(host, port)+"/healthz", nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz: %s", res.Status)
	}
	return nil
}
