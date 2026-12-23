package server

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestPages(t *testing.T) {
	ui := fstest.MapFS{
		"index.html":      {Data: []byte("<title>app</title>")},
		"assets/a-123.js": {Data: []byte("code")},
		".keep":           {Data: []byte("x")},
	}
	e := newEnv(t, func(o *Options) { o.UI = ui })
	for _, tt := range []struct {
		path, body, cache string
		status            int
	}{
		{"/", "<title>app", "no-store", 200},
		{"/users", "<title>app", "no-store", 200},
		{"/index.html", "<title>app", "no-store", 200},
		{"/assets/a-123.js", "code", "immutable", 200},
		{"/assets/old-9.js", "not found", "no-store", 404},
		{"/.keep", "not found", "no-store", 404},
		{"/assets", "<title>app", "no-store", 200},
		{"/api/nothing", "no such endpoint", "no-store", 404},
		{"/healthz", "ok", "no-store", 200},
	} {
		w := e.request(nil, "GET", tt.path, "")
		if w.Code != tt.status || !strings.Contains(w.Body.String(), tt.body) || !strings.Contains(w.Header().Get("Cache-Control"), tt.cache) {
			t.Errorf("%s: %d %q %.60s", tt.path, w.Code, w.Header().Get("Cache-Control"), w.Body)
		}
	}
	for _, path := range []string{"/../../etc/passwd", "/assets/%2e%2e/%2e%2e/go.mod"} {
		if w := e.request(nil, "GET", path, ""); strings.Contains(w.Body.String(), "module ") || strings.Contains(w.Body.String(), "root:") {
			t.Errorf("%s escaped: %d", path, w.Code)
		}
	}
	if w := newEnv(t, nil).request(nil, "GET", "/", ""); !strings.Contains(w.Body.String(), "without its web UI") {
		t.Error(w.Body)
	}
}
