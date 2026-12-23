package server

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"sync"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/flow"
	"github.com/three-ball/mqdock/internal/library"
	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/runner"
)

func (s *Server) libraryRoutes() {
	s.handle("GET /api/templates", policy.Viewer, s.listTemplates)
	s.handle("POST /api/templates", policy.Editor, s.saveTemplate)
	s.handle("PUT /api/templates/{id}", policy.Editor, s.saveTemplate)
	s.handle("DELETE /api/templates/{id}", policy.Editor, s.deleteTemplate)
	s.handle("POST /api/render", policy.Editor, s.render)
	s.handle("GET /api/flows", policy.Viewer, s.listFlows)
	s.handle("GET /api/flows/{id}", policy.Viewer, s.getFlow)
	s.handle("GET /api/flows/{id}/export", policy.Viewer, s.exportFlow)
	s.handle("POST /api/flows", policy.Editor, s.saveFlow)
	s.handle("PUT /api/flows/{id}", policy.Editor, s.saveFlow)
	s.handle("DELETE /api/flows/{id}", policy.Editor, s.deleteFlow)
	s.handle("POST /api/flows/{id}/runs", policy.Editor, s.startRun)
	s.handle("GET /api/runs/{id}", policy.Viewer, s.getRun)
	s.handle("DELETE /api/runs/{id}", policy.Editor, s.cancelRun)
	// Counts only, so it is open like /healthz, for the scraper.
	s.mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.runner.Metrics(w)
		fmt.Fprintf(w, "# TYPE mqdock_broker_clients gauge\nmqdock_broker_clients %d\n", s.clients.Load())
	})
}

// countedDriver keeps the number of open broker clients for /metrics.
type countedDriver struct {
	broker.Driver
	once *sync.Once
	s    *Server
}

func (d countedDriver) Close() error {
	d.once.Do(func() { d.s.clients.Add(-1) })
	return d.Driver.Close()
}

// ReadKey passes on to a driver that reads keys, which the embedding would hide.
func (d countedDriver) ReadKey(ctx context.Context, key string) (broker.KeyValue, error) {
	kr, ok := d.Driver.(broker.KeyReader)
	if !ok {
		return broker.KeyValue{}, errors.New("this connection has no keys")
	}
	return kr.ReadKey(ctx, key)
}

func (s *Server) counted(open func(*config.Connection) (broker.Driver, error)) func(*config.Connection) (broker.Driver, error) {
	return func(c *config.Connection) (broker.Driver, error) {
		d, err := open(c)
		if err != nil {
			return nil, err
		}
		s.clients.Add(1)
		return countedDriver{d, new(sync.Once), s}, nil
	}
}

func (s *Server) libraryError(w http.ResponseWriter, r *http.Request, err error) {
	var invalid library.InvalidError
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, invalid.Error())
	case errors.Is(err, library.ErrNotFound), errors.Is(err, runner.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, library.ErrExists):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, runner.ErrBusy):
		writeError(w, http.StatusTooManyRequests, err.Error())
	default:
		s.fail(w, r, err)
	}
}

// pathID reads {id}; without one it is 0, a new item.
func pathID(r *http.Request) (int64, error) {
	v := r.PathValue("id")
	if v == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(v, 10, 64)
	if err != nil || id <= 0 {
		return 0, library.ErrNotFound
	}
	return id, nil
}

type templateJSON struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	Body string `json:"body"`
}

func (s *Server) listTemplates(w http.ResponseWriter, r *http.Request, _ session) {
	items, err := s.templates.List(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]templateJSON, len(items))
	for i, t := range items {
		out[i] = templateJSON{t.ID, t.Name, t.Text}
	}
	writeJSON(w, http.StatusOK, map[string]any{"templates": out})
}

func (s *Server) saveTemplate(w http.ResponseWriter, r *http.Request, sess session) {
	var in templateJSON
	if !readJSON(w, r, 8*library.MaxTemplate, &in) {
		return
	}
	id, err := pathID(r)
	var item library.Item
	if err == nil {
		item, err = s.templates.Save(r.Context(), library.Item{ID: id, Name: in.Name, Text: in.Body})
	}
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	s.record(r, sess.user, "template.save", item.Name, nil)
	writeJSON(w, http.StatusOK, templateJSON{item.ID, item.Name, item.Text})
}

func (s *Server) deleteTemplate(w http.ResponseWriter, r *http.Request, sess session) {
	s.deleteItem(w, r, sess, s.templates, "template.delete")
}

func (s *Server) deleteItem(w http.ResponseWriter, r *http.Request, sess session, shelf *library.Shelf, action string) {
	id, err := pathID(r)
	var item library.Item
	if err == nil {
		item, err = shelf.Get(r.Context(), id)
	}
	if err == nil {
		err = shelf.Delete(r.Context(), id)
	}
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	s.record(r, sess.user, action, item.Name, nil)
	w.WriteHeader(http.StatusNoContent)
}

// render fills the variables of a payload, for the preview and for publishing it.
func (s *Server) render(w http.ResponseWriter, r *http.Request, _ session) {
	var in struct {
		Body string `json:"body"`
	}
	if !readJSON(w, r, 8*library.MaxTemplate, &in) {
		return
	}
	if len(in.Body) > library.MaxTemplate {
		writeError(w, http.StatusBadRequest, "larger than 1 MiB")
		return
	}
	text, err := flow.Expand(in.Body, s.env)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"body": text})
}

func (s *Server) template(ctx context.Context) func(string) (string, bool) {
	return func(name string) (string, bool) {
		t, err := s.templates.Named(ctx, name)
		return t.Text, err == nil
	}
}

// parse reads a flow with what a flow on the server may reach: templates and, for
// {{env.X}}, only the variables meant for this.
func (s *Server) parse(ctx context.Context, data string) (*flow.Run, error) {
	f, err := flow.Parse("flow", []byte(data), flow.Options{Env: s.env, Template: s.template(ctx)})
	if err != nil {
		return nil, err
	}
	return f.Render()
}

type stepJSON struct {
	flow.Outline
	WithinMS int64 `json:"within_ms,omitempty"`
	WaitMS   int64 `json:"wait_ms,omitempty"`
}

type flowJSON struct {
	ID    int64            `json:"id"`
	Name  string           `json:"name"`
	YAML  string           `json:"yaml,omitempty"`
	Steps []stepJSON       `json:"steps"`
	Runs  []runner.Summary `json:"runs"` // newest first
}

func (s *Server) toFlow(ctx context.Context, item library.Item, runs int) (flowJSON, error) {
	out := flowJSON{ID: item.ID, Name: item.Name, Steps: []stepJSON{}}
	for _, o := range flow.Outlines([]byte(item.Text)) {
		out.Steps = append(out.Steps, stepJSON{o, o.Within.Milliseconds(), o.Wait.Milliseconds()})
	}
	var err error
	out.Runs, err = s.runner.Recent(ctx, item.ID, runs)
	return out, err
}

func (s *Server) listFlows(w http.ResponseWriter, r *http.Request, _ session) {
	items, err := s.flows.List(r.Context())
	out := []flowJSON{}
	for _, item := range items {
		var f flowJSON
		if f, err = s.toFlow(r.Context(), item, 20); err != nil {
			break
		}
		out = append(out, f)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flows": out})
}

// flowItem loads the flow of {id}; on failure the request has been answered.
func (s *Server) flowItem(w http.ResponseWriter, r *http.Request) (library.Item, bool) {
	id, err := pathID(r)
	var item library.Item
	if err == nil {
		item, err = s.flows.Get(r.Context(), id)
	}
	if err != nil {
		s.libraryError(w, r, err)
		return item, false
	}
	return item, true
}

func (s *Server) answerFlow(w http.ResponseWriter, r *http.Request, item library.Item) {
	f, err := s.toFlow(r.Context(), item, 50)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	f.YAML = item.Text
	writeJSON(w, http.StatusOK, f)
}

func (s *Server) getFlow(w http.ResponseWriter, r *http.Request, _ session) {
	if item, ok := s.flowItem(w, r); ok {
		s.answerFlow(w, r, item)
	}
}

func (s *Server) exportFlow(w http.ResponseWriter, r *http.Request, _ session) {
	item, ok := s.flowItem(w, r)
	if !ok {
		return
	}
	data, err := flow.Export([]byte(item.Text), s.template(r.Context()))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": item.Name + ".yaml"}))
	w.Write(data)
}

// saveFlow takes the YAML; the flow is named by it.
func (s *Server) saveFlow(w http.ResponseWriter, r *http.Request, sess session) {
	var in struct {
		YAML string `json:"yaml"`
	}
	if !readJSON(w, r, 8*library.MaxFlow, &in) {
		return
	}
	id, err := pathID(r)
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	if len(in.YAML) > library.MaxFlow {
		writeError(w, http.StatusBadRequest, "larger than 256 KiB")
		return
	}
	run, err := s.parse(r.Context(), in.YAML)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	// The name as written: one with a variable in it would change at every run.
	item, err := s.flows.Save(r.Context(), library.Item{ID: id, Name: run.Name, Text: in.YAML})
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	s.record(r, sess.user, "flow.save", item.Name, nil)
	s.answerFlow(w, r, item)
}

func (s *Server) deleteFlow(w http.ResponseWriter, r *http.Request, sess session) {
	s.deleteItem(w, r, sess, s.flows, "flow.delete")
}

// startRun checks the flow and the caller's rights, then leaves the run to the runner.
func (s *Server) startRun(w http.ResponseWriter, r *http.Request, sess session) {
	item, ok := s.flowItem(w, r)
	if !ok {
		return
	}
	run, err := s.parse(r.Context(), item.Text)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	u := sess.user.Policy()
	// Only the connections the caller can see: another is as good as missing.
	readable := slices.DeleteFunc(s.conns.List(), func(c *config.Connection) bool { return policy.CanRead(u, c) != nil })
	q := runner.Request{FlowID: item.ID, UserID: sess.user.ID, Username: sess.user.Username, Run: run}
	for _, step := range run.Steps {
		kind, name := "wait", ""
		switch {
		case step.Publish != nil:
			kind, name = "publish", step.Publish.Conn
		case step.Expect != nil:
			kind, name = "expect", step.Expect.Conn
		}
		q.Kinds, q.Conns = append(q.Kinds, kind), append(q.Conns, name)
		if name == "" {
			continue
		}
		i := slices.IndexFunc(readable, func(c *config.Connection) bool { return c.Name == name })
		if i < 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("step %q: no connection %q", step.ID, name))
			return
		}
		if step.Publish == nil {
			continue
		}
		if err := policy.CanWrite(u, readable[i], step.Publish.Topic); err != nil {
			s.record(r, sess.user, "publish.denied", name+" "+step.Publish.Topic, map[string]any{"flow": item.Name, "reason": err.Error()})
			writeError(w, http.StatusForbidden, fmt.Sprintf("step %q: %v", step.ID, err))
			return
		}
	}
	// The run outlives this request, and so must the record of what it sends.
	ctx := context.WithoutCancel(r.Context())
	q.Engine = &flow.Engine{Connections: readable, User: u, Open: s.open,
		Guard: func(c *config.Connection, m broker.Message) error {
			e := entry(sess.user, "publish", c.Name+" "+m.Topic, payloadDetail(m))
			e.Detail["flow"], e.Detail["run"] = item.Name, run.ID
			return s.audit.Append(ctx, e)
		}}
	if err := s.runner.Start(r.Context(), q); err != nil {
		s.libraryError(w, r, err)
		return
	}
	s.record(r, sess.user, "flow.run", item.Name, map[string]any{"run": run.ID})
	writeJSON(w, http.StatusAccepted, map[string]string{"id": run.ID})
}

type runJSON struct {
	runner.Summary
	Steps     []runner.Step `json:"steps"`
	CanCancel bool          `json:"can_cancel"`
}

// getRun shows a run. What a step received belongs to its connection: whoever may not read
// that connection now sees only how the step went.
func (s *Server) getRun(w http.ResponseWriter, r *http.Request, sess session) {
	summary, steps, err := s.runner.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	u := sess.user.Policy()
	for i, step := range steps {
		if step.Conn == "" {
			continue
		}
		c := s.conns.Get(step.Conn)
		if (c == nil && u.Role >= policy.Admin) || (c != nil && policy.CanRead(u, c) == nil) {
			continue
		}
		steps[i].Message = nil
		if step.Error != "" {
			steps[i].Error = "hidden: you cannot read this connection"
		}
	}
	mayCancel := summary.Status == "running" && u.Role >= policy.Editor && (summary.UserID == sess.user.ID || u.Role >= policy.Admin)
	writeJSON(w, http.StatusOK, runJSON{summary, steps, mayCancel})
}

func (s *Server) cancelRun(w http.ResponseWriter, r *http.Request, sess session) {
	summary, _, err := s.runner.Get(r.Context(), r.PathValue("id"))
	if err == nil && summary.UserID != sess.user.ID && sess.user.Policy().Role < policy.Admin {
		writeError(w, http.StatusForbidden, "only whoever started it or an admin can cancel a run")
		return
	}
	if err == nil {
		err = s.runner.Cancel(summary.ID)
	}
	if err != nil {
		s.libraryError(w, r, err)
		return
	}
	s.record(r, sess.user, "flow.cancel", summary.ID, nil)
	w.WriteHeader(http.StatusNoContent)
}
