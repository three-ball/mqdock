// Package runner runs saved flows in the background, keeps their history and counts them.
// A run does not depend on the request that started it.
package runner

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/three-ball/mqdock/internal/flow"
	"github.com/three-ball/mqdock/internal/store"
	"github.com/three-ball/mqdock/internal/wire"
)

const (
	maxPerUser = 2
	maxTotal   = 8
	maxTimeout = 5 * time.Minute
	maxPreview = 4 << 10 // of a received payload that is kept
	// Keep is how long history lasts unless said otherwise.
	Keep = 30 * 24 * time.Hour
)

// Errors the caller can act on.
var (
	ErrBusy     = errors.New("too many flows are running: wait for one to finish")
	ErrNotFound = errors.New("no such run")
)

// Request is one run to start.
type Request struct {
	FlowID   int64
	UserID   int64
	Username string
	Run      *flow.Run
	Engine   *flow.Engine // the runner sets its Progress
	// Kinds and Conns describe the steps, in order.
	Kinds []string
	Conns []string
}

type active struct {
	userID int64
	cancel context.CancelCauseFunc
}

// Runner is safe for concurrent use.
type Runner struct {
	db   *sql.DB
	log  *slog.Logger
	keep time.Duration

	mu      sync.Mutex
	active  map[string]active
	closed  bool
	wg      sync.WaitGroup
	stop    context.CancelFunc
	counts  map[string]int // finished runs by status, since start
	seconds float64        // their total duration
}

// New marks the runs a stopped server left behind as aborted and starts deleting old ones.
func New(db *sql.DB, keep time.Duration, log *slog.Logger) (*Runner, error) {
	if _, err := db.Exec(`UPDATE runs SET status = 'aborted' WHERE status = 'running'`); err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	r := &Runner{db: db, log: log, keep: keep, active: map[string]active{}, stop: stop, counts: map[string]int{}}
	r.prune()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		tick := time.NewTicker(24 * time.Hour)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				r.prune()
			case <-ctx.Done():
				return
			}
		}
	}()
	return r, nil
}

func (r *Runner) prune() {
	if _, err := r.db.Exec(`DELETE FROM runs WHERE started_at < $1 AND status != 'running'`, time.Now().Add(-r.keep).UnixMilli()); err != nil {
		r.log.Error("deleting old runs", "error", err)
	}
}

// Start records the run and returns; the flow goes on by itself.
func (r *Runner) Start(ctx context.Context, q Request) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	mine := 0
	for _, a := range r.active {
		if a.userID == q.UserID {
			mine++
		}
	}
	if r.closed || mine >= maxPerUser || len(r.active) >= maxTotal {
		return ErrBusy
	}
	q.Run.Timeout = min(q.Run.Timeout, maxTimeout)
	if err := r.record(ctx, q); err != nil {
		return err
	}
	run, cancel := context.WithCancelCause(context.Background())
	r.active[q.Run.ID] = active{q.UserID, cancel}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer cancel(nil)
		r.execute(run, q)
	}()
	return nil
}

func (r *Runner) record(ctx context.Context, q Request) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO runs (id, flow_id, user_id, username, status, started_at) VALUES ($1, $2, $3, $4, 'running', $5)`,
		q.Run.ID, q.FlowID, q.UserID, q.Username, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	for i, s := range q.Run.Steps {
		_, err = tx.ExecContext(ctx, `INSERT INTO run_steps (run_id, n, step_id, kind, conn, status) VALUES ($1, $2, $3, $4, $5, 'pending')`,
			q.Run.ID, i, s.ID, q.Kinds[i], q.Conns[i])
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r *Runner) save(runID string, n int, s flow.StepResult, kind string) {
	message := ""
	if s.Message != nil {
		m, cut := wire.Shorten(s.Message, maxPreview)
		data, err := json.Marshal(struct {
			wire.Message
			Truncated bool `json:"truncated,omitempty"`
		}{wire.FromBroker(m, kind), cut})
		if err == nil {
			message = string(data)
		}
	}
	_, err := r.db.Exec(`UPDATE run_steps SET status = $1, latency_us = $2, error = $3, message = $4 WHERE run_id = $5 AND n = $6`,
		s.Status, s.Latency.Microseconds(), store.Text(s.Error), message, runID, n)
	if err != nil {
		r.log.Error("saving a step", "run", runID, "error", err)
	}
}

func (r *Runner) execute(ctx context.Context, q Request) {
	conns := map[string]string{} // connection name to broker kind, for the messages
	for _, c := range q.Engine.Connections {
		conns[c.Name] = c.Kind
	}
	q.Engine.Progress = func(i int, s flow.StepResult) { r.save(q.Run.ID, i, s, conns[q.Conns[i]]) }
	result := q.Engine.Run(ctx, q.Run)
	// Again, for the steps that failed before anything ran.
	for i, s := range result.Steps {
		r.save(q.Run.ID, i, s, conns[q.Conns[i]])
	}
	status := "failed"
	switch {
	case result.Passed:
		status = "passed"
	case context.Cause(ctx) != nil:
		status = "cancelled"
	}
	_, err := r.db.Exec(`UPDATE runs SET status = $1, duration_ms = $2 WHERE id = $3`, status, result.Duration.Milliseconds(), q.Run.ID)
	if err != nil {
		r.log.Error("saving a run", "run", q.Run.ID, "error", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.active, q.Run.ID)
	r.counts[status]++
	r.seconds += result.Duration.Seconds()
}

var errCancelled = errors.New("the run was cancelled")

// Cancel stops one run.
func (r *Runner) Cancel(runID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.active[runID]
	if !ok {
		return ErrNotFound
	}
	a.cancel(errCancelled)
	return nil
}

// CancelUser stops everything a user runs, for a change of role or a disabled account.
func (r *Runner) CancelUser(userID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range r.active {
		if a.userID == userID {
			a.cancel(errCancelled)
		}
	}
}

// Close cancels all runs and waits for them to be saved.
func (r *Runner) Close() {
	r.mu.Lock()
	r.closed = true
	for _, a := range r.active {
		a.cancel(errors.New("the server is stopping"))
	}
	r.mu.Unlock()
	r.stop()
	r.wg.Wait()
}

// Metrics writes the counters in the Prometheus text format.
func (r *Runner) Metrics(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprint(w, "# TYPE mqdock_runs_total counter\n")
	total := 0
	for _, status := range []string{"passed", "failed", "cancelled"} {
		fmt.Fprintf(w, "mqdock_runs_total{status=%q} %d\n", status, r.counts[status])
		total += r.counts[status]
	}
	fmt.Fprintf(w, "# TYPE mqdock_run_duration_seconds summary\nmqdock_run_duration_seconds_sum %g\nmqdock_run_duration_seconds_count %d\n", r.seconds, total)
	fmt.Fprintf(w, "# TYPE mqdock_runs_active gauge\nmqdock_runs_active %d\n", len(r.active))
}

// Summary is a run without its steps.
type Summary struct {
	ID         string    `json:"id"`
	FlowID     int64     `json:"flow_id"`
	UserID     int64     `json:"-"`
	Username   string    `json:"username"`
	Status     string    `json:"status"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS int64     `json:"duration_ms"`
}

// Step of a stored run.
type Step struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Conn      string          `json:"conn,omitempty"`
	Status    string          `json:"status"`
	LatencyMS float64         `json:"latency_ms,omitempty"`
	Error     string          `json:"error,omitempty"`
	Message   json.RawMessage `json:"message,omitempty"`
}

const columns = `SELECT id, flow_id, user_id, username, status, started_at, duration_ms FROM runs`

func scan(row interface{ Scan(...any) error }) (s Summary, err error) {
	var at int64
	err = row.Scan(&s.ID, &s.FlowID, &s.UserID, &s.Username, &s.Status, &at, &s.DurationMS)
	s.StartedAt = time.UnixMilli(at).UTC()
	return s, err
}

// Recent returns the newest runs, at most limit of one flow.
func (r *Runner) Recent(ctx context.Context, flowID int64, limit int) ([]Summary, error) {
	rows, err := r.db.QueryContext(ctx, columns+` WHERE flow_id = $1 ORDER BY started_at DESC LIMIT $2`, flowID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Summary{}
	for rows.Next() {
		s, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Get returns one run with its steps. The caller decides what of them the reader may see.
func (r *Runner) Get(ctx context.Context, id string) (Summary, []Step, error) {
	s, err := scan(r.db.QueryRowContext(ctx, columns+` WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return s, nil, ErrNotFound
	}
	if err != nil {
		return s, nil, err
	}
	rows, err := r.db.QueryContext(ctx, `SELECT step_id, kind, conn, status, latency_us, error, message FROM run_steps WHERE run_id = $1 ORDER BY n`, id)
	if err != nil {
		return s, nil, err
	}
	defer rows.Close()
	steps := []Step{}
	for rows.Next() {
		var st Step
		var us int64
		var message string
		if err := rows.Scan(&st.ID, &st.Kind, &st.Conn, &st.Status, &us, &st.Error, &message); err != nil {
			return s, nil, err
		}
		st.LatencyMS = float64(us) / 1000
		if message != "" {
			st.Message = json.RawMessage(message)
		}
		steps = append(steps, st)
	}
	return s, steps, rows.Err()
}
