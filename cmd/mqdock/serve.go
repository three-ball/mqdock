package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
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
	conns, err := cmd.connections()
	if err != nil {
		return err
	}
	db, err := store.Open(*dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	log := slog.New(slog.NewTextHandler(stderr, nil))
	users := auth.New(db)
	if err := bootstrap(ctx, users, log); err != nil {
		return err
	}
	ui, err := fs.Sub(web.Dist, "dist")
	if err != nil {
		return err
	}
	app := server.New(server.Options{
		UI:   ui,
		Auth: users, Audit: audit.New(db), Connections: conns,
		SecureCookie: os.Getenv("MQDOCK_SECURE_COOKIE") != "", Log: log,
	})
	defer app.Close()
	return server.Serve(ctx, *listen, os.Getenv("MQDOCK_TLS_CERT_FILE"), os.Getenv("MQDOCK_TLS_KEY_FILE"), app, log)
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
