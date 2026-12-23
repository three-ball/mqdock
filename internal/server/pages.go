package server

import (
	"io/fs"
	"net/http"
	"path"
	"strings"
)

const notBuilt = `<!doctype html><meta charset="utf-8"><title>mqdock</title>
<p>This mqdock was built without its web UI. The API works. To include the UI, run
<code>npm ci &amp;&amp; npm run build</code> in <code>web/</code>, then build mqdock again.</p>
`

// pages serves the web UI. The browser does the routing, so any path that is not a file
// gets index.html.
func pages(ui fs.FS) http.Handler {
	var files http.Handler
	if ui != nil {
		files = http.FileServerFS(ui)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			writeError(w, http.StatusNotFound, "no such endpoint")
			return
		}
		name := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if ui != nil && name != "" && name != "index.html" && !strings.HasPrefix(name, ".") {
			if info, err := fs.Stat(ui, name); err == nil && !info.IsDir() {
				// The build puts a hash of the content in these names.
				if strings.HasPrefix(name, "assets/") {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				}
				files.ServeHTTP(w, r)
				return
			}
		}
		// A missing file must not be answered with the page: it would be run as a script.
		if path.Ext(name) != "" && name != "index.html" {
			http.NotFound(w, r)
			return
		}
		var index []byte
		if ui != nil {
			index, _ = fs.ReadFile(ui, "index.html")
		}
		if index == nil {
			index = []byte(notBuilt)
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(index)
	})
}
