package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/three-ball/mqdock/internal/server"
	"github.com/three-ball/mqdock/internal/store"
)

const defaultListen = "127.0.0.1:8080"

func listenDefault() string { return cmp.Or(os.Getenv("MQDOCK_LISTEN_ADDR"), defaultListen) }

func serve(ctx context.Context, args []string, stderr io.Writer) error {
	cmd := newCommand("serve", "", stderr)
	listen := cmd.flags.String("listen", listenDefault(), "`address` of the web UI; the default can be set with MQDOCK_LISTEN_ADDR")
	dataDir := cmd.flags.String("data-dir", cmp.Or(os.Getenv("MQDOCK_DATA_DIR"), "mqdock-data"), "`directory` of the database; the default can be set with MQDOCK_DATA_DIR")
	if _, err := cmd.arguments(args, 0); err != nil {
		return err
	}
	if _, err := cmd.connections(); err != nil {
		return err
	}
	db, err := store.Open(*dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	log := slog.New(slog.NewTextHandler(stderr, nil))
	return server.Serve(ctx, *listen, os.Getenv("MQDOCK_TLS_CERT_FILE"), os.Getenv("MQDOCK_TLS_KEY_FILE"),
		server.New(server.Options{Log: log}), log)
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
