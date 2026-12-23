package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// startServer runs "mqdock serve" on a free port and returns its URL.
func startServer(t *testing.T, stderr *safeBuffer, args ...string) (url string, stop func() int) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	code := make(chan int, 1)
	go func() {
		code <- run(ctx, append([]string{"serve", "-listen", "127.0.0.1:0"}, args...), strings.NewReader(""), io.Discard, stderr)
	}()
	stop = func() int {
		cancel()
		select {
		case c := <-code:
			code <- c
			return c
		case <-time.After(10 * time.Second):
			t.Error("serve did not stop")
			return -1
		}
	}
	t.Cleanup(func() { stop() })
	found := regexp.MustCompile(`url=(http://\S+)`)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if m := found.FindStringSubmatch(stderr.String()); m != nil {
			return m[1], stop
		}
		if len(code) > 0 {
			break
		}
	}
	t.Fatalf("serve did not start: %s", stderr.String())
	return "", nil
}

func TestServe(t *testing.T) {
	dir := t.TempDir()
	stderr := &safeBuffer{}
	url, stop := startServer(t, stderr, "-config", "../../examples/connections.yaml", "-data-dir", filepath.Join(dir, "data"))
	res, err := http.Get(url + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Security-Policy") == "" {
		t.Errorf("healthz: %v %v", res.Status, res.Header)
	}
	t.Setenv("MQDOCK_LISTEN_ADDR", strings.TrimPrefix(url, "http://"))
	if code, _, errs := exec(t, "", "healthcheck"); code != 0 {
		t.Errorf("healthcheck: %d %s", code, errs)
	}
	if code := stop(); code != 0 {
		t.Errorf("exit %d: %s", code, stderr.String())
	}
	if code, _, _ := exec(t, "", "healthcheck"); code != 1 {
		t.Errorf("healthcheck of a stopped server: %d", code)
	}
}

func TestUserCreate(t *testing.T) {
	dir := t.TempDir()
	if code, out, errs := exec(t, "correct horse battery\n", "user", "create", "lan", "-role", "admin", "-data-dir", dir); code != 0 || out != "created admin \"lan\"\n" {
		t.Fatalf("%d %q %q", code, out, errs)
	}
	for _, tt := range []struct {
		stdin, want string
		code        int
		args        []string
	}{
		{"correct horse battery\n", "taken", 1, []string{"user", "create", "lan", "-data-dir", dir}},
		{"short\n", "10 characters", 1, []string{"user", "create", "an", "-data-dir", dir}},
		{"", "no password", 1, []string{"user", "create", "an", "-data-dir", dir}},
		{"", "Usage", 2, []string{"user", "delete", "lan"}},
		{"", "Usage", 2, []string{"user"}},
	} {
		if code, _, errs := exec(t, tt.stdin, tt.args...); code != tt.code || !strings.Contains(errs, tt.want) {
			t.Errorf("%q: %d %q", tt.args, code, errs)
		}
	}
}

func TestFirstAdmin(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "password")
	if err := os.WriteFile(file, []byte("correct horse battery\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MQDOCK_ADMIN_USER", "root")
	t.Setenv("MQDOCK_ADMIN_PASSWORD_FILE", file)
	stderr := &safeBuffer{}
	url, _ := startServer(t, stderr, "-config", "../../examples/connections.yaml", "-data-dir", dir)
	req, _ := http.NewRequest("POST", url+"/api/auth/login", strings.NewReader(`{"username":"root","password":"correct horse battery"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", url)
	req.Header.Set("X-MQDOCK-CSRF", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 || strings.Contains(stderr.String(), "horse") {
		t.Errorf("%s; log: %s", res.Status, stderr.String())
	}
}
