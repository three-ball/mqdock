package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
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

// With the testing stack: a publish through the API reaches a real broker.
func TestServePublish(t *testing.T) {
	file := os.Getenv("MQDOCK_TEST_CONFIG")
	if file == "" {
		t.Skip("set MQDOCK_TEST_CONFIG to run against real brokers")
	}
	stderr := &safeBuffer{}
	dir := t.TempDir()
	if code, _, errs := exec(t, "correct horse battery\n", "user", "create", "root", "-role", "admin", "-data-dir", dir); code != 0 {
		t.Fatal(errs)
	}
	url, _ := startServer(t, stderr, "-config", file, "-data-dir", dir)
	client := apiClient(t, url, "root", "correct horse battery")
	createTopic(t, file, "kafka-userpass", "mqdock-test-api")
	for conn, topic := range map[string]string{"kafka-mtls-userpass": "mqdock-test-api", "mqtt-mtls-userpass": "mqdock-test/api"} {
		if status, body := client("POST", "/api/connections/"+conn+"/test", ""); status != 200 || !strings.Contains(body, `"ok":true`) {
			t.Errorf("test %s: %d %s", conn, status, body)
		}
		if status, body := client("POST", "/api/connections/"+conn+"/publish", `{"topic":"`+topic+`","value":"hello"}`); status != 204 {
			t.Errorf("publish %s: %d %s", conn, status, body)
		}
	}
}

// apiClient signs in and returns a function that calls the API as that user.
func apiClient(t *testing.T, url, name, password string) func(method, path, body string) (int, string) {
	t.Helper()
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar, Timeout: 30 * time.Second}
	call := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, url+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", url)
		req.Header.Set("X-MQDOCK-CSRF", "1")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		out, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(out)
	}
	if status, body := call("POST", "/api/auth/login", `{"username":"`+name+`","password":"`+password+`"}`); status != 200 {
		t.Fatalf("login: %d %s", status, body)
	}
	return call
}

// With the testing stack: messages from real brokers arrive over the event stream.
func TestServeStream(t *testing.T) {
	file := os.Getenv("MQDOCK_TEST_CONFIG")
	if file == "" {
		t.Skip("set MQDOCK_TEST_CONFIG to run against real brokers")
	}
	stderr, dir := &safeBuffer{}, t.TempDir()
	if code, _, errs := exec(t, "correct horse battery\n", "user", "create", "root", "-role", "admin", "-data-dir", dir); code != 0 {
		t.Fatal(errs)
	}
	url, stop := startServer(t, stderr, "-config", file, "-data-dir", dir)
	call := apiClient(t, url, "root", "correct horse battery")
	createTopic(t, file, "kafka-userpass", "mqdock-test-sse")

	status, body := call("POST", "/api/streams", "")
	var stream struct{ ID string }
	if err := json.Unmarshal([]byte(body), &stream); status != 201 || err != nil {
		t.Fatal(status, body)
	}
	base := "/api/streams/" + stream.ID
	sources := map[string]string{"kafka-mtls-userpass": "mqdock-test-sse", "mqtt-mtls-userpass": "mqdock-test/sse"}
	for conn, topic := range sources {
		if status, body := call("POST", base+"/tails", `{"connection":"`+conn+`","topic":"`+topic+`"}`); status != 201 {
			t.Fatal(conn, status, body)
		}
		if status, body := call("POST", "/api/connections/"+conn+"/publish", `{"topic":"`+topic+`","value":"from `+conn+`"}`); status != 204 {
			t.Fatal(conn, status, body)
		}
	}
	events := follow(t, url, base+"/events", "root", "correct horse battery")
	deadline := time.Now().Add(20 * time.Second)
	for conn := range sources {
		for !strings.Contains(events.String(), `"text":"from `+conn+`"`) {
			if time.Now().After(deadline) {
				t.Fatalf("no message from %s: %s", conn, events.String())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if code := stop(); code != 0 {
		t.Errorf("stopping with a stream open: %d %s", code, stderr.String())
	}
}

// follow signs in again, since the stream belongs to the user and not to one session, and
// collects the event stream in the background.
func follow(t *testing.T, url, path, name, password string) *safeBuffer {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), "POST", url+"/api/auth/login", strings.NewReader(`{"username":"`+name+`","password":"`+password+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", url)
	req.Header.Set("X-MQDOCK-CSRF", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != 200 {
		t.Fatal(err)
	}
	res.Body.Close()
	get, _ := http.NewRequestWithContext(t.Context(), "GET", url+path, nil)
	get.AddCookie(res.Cookies()[0])
	stream, err := http.DefaultClient.Do(get)
	if err != nil || stream.StatusCode != 200 {
		t.Fatal(err)
	}
	out := &safeBuffer{}
	go func() {
		defer stream.Body.Close()
		io.Copy(out, stream.Body)
	}()
	return out
}
