package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/flow"
)

// maxReportValue bounds the payload copied into a report.
const maxReportValue = 4 << 10

// errFlowFailed sets exit status 1 after the report has been written.
var errFlowFailed = errors.New("flow failed")

func runFlow(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cmd := newCommand("run", "<flow.yaml>", stderr)
	output := cmd.flags.String("o", "text", "report `format`: text, json or junit")
	positional, err := cmd.arguments(args, 1)
	if err != nil {
		return err
	}
	if *output != "text" && *output != "json" && *output != "junit" {
		return cmd.usageError("-o must be text, json or junit")
	}
	conns, err := cmd.connections()
	if err != nil {
		return err
	}
	f, err := flow.Load(positional[0])
	if err != nil {
		return err
	}
	run, err := f.Render()
	if err != nil {
		return err
	}
	result := (&flow.Engine{Connections: conns, Open: broker.Open}).Run(ctx, run)

	// The kind decides which message fields mean something.
	kinds := make([]string, len(run.Steps))
	for i, s := range run.Steps {
		if s.Expect != nil {
			if j := slices.IndexFunc(conns, func(c *config.Connection) bool { return c.Name == s.Expect.Conn }); j >= 0 {
				kinds[i] = conns[j].Kind
			}
		}
	}
	switch *output {
	case "text":
		err = reportText(stdout, result, kinds)
	case "json":
		err = reportJSON(stdout, result, kinds)
	case "junit":
		err = reportJUnit(stdout, result)
	}
	if err != nil {
		return err
	}
	if !result.Passed {
		return errFlowFailed
	}
	return nil
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func count(r *flow.Result, status flow.Status) (n int) {
	for _, s := range r.Steps {
		if s.Status == status {
			n++
		}
	}
	return n
}

func reportText(w io.Writer, r *flow.Result, kinds []string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "flow %s  run %s\n", printable(r.Flow), r.RunID)
	width := 0
	for _, s := range r.Steps {
		width = max(width, len(printable(s.ID)))
	}
	marks := map[flow.Status]string{flow.Passed: "ok  ", flow.Failed: "FAIL", flow.Skipped: "skip"}
	for i, s := range r.Steps {
		fmt.Fprintf(&b, "  %s  %-*s  %-7s", marks[s.Status], width, printable(s.ID), s.Kind)
		if s.Latency > 0 {
			fmt.Fprintf(&b, "  %.1f ms", millis(s.Latency))
		}
		b.WriteByte('\n')
		if s.Error != "" {
			for line := range strings.SplitSeq(s.Error, "\n") {
				b.WriteString("        " + printable(line) + "\n")
			}
		}
		if s.Status == flow.Failed && s.Message != nil {
			shortened, _ := shorten(s.Message)
			b.WriteString("        got: " + formatText(shortened, kinds[i]) + "\n")
		}
	}
	verdict := "PASSED"
	if !r.Passed {
		verdict = fmt.Sprintf("FAILED: %d failed, %d skipped", count(r, flow.Failed), count(r, flow.Skipped))
	}
	fmt.Fprintf(&b, "%s  (%d steps, %v)\n", verdict, len(r.Steps), r.Duration.Round(time.Millisecond))
	_, err := io.WriteString(w, b.String())
	return err
}

// shorten cuts a large payload, keeping text valid UTF-8.
func shorten(m *broker.Message) (*broker.Message, bool) {
	if len(m.Value) <= maxReportValue {
		return m, false
	}
	end := maxReportValue
	for i := 0; i < utf8.UTFMax && utf8.Valid(m.Value) && !utf8.RuneStart(m.Value[end]); i++ {
		end--
	}
	short := *m
	short.Value = m.Value[:end]
	return &short, true
}

type jsonStep struct {
	ID        string       `json:"id"`
	Kind      string       `json:"kind"`
	Status    flow.Status  `json:"status"`
	LatencyMS float64      `json:"latency_ms,omitempty"`
	Error     string       `json:"error,omitempty"`
	Message   *jsonMessage `json:"message,omitempty"`
	Truncated bool         `json:"message_truncated,omitempty"`
}

func reportJSON(w io.Writer, r *flow.Result, kinds []string) error {
	steps := make([]jsonStep, len(r.Steps))
	for i, s := range r.Steps {
		steps[i] = jsonStep{ID: s.ID, Kind: s.Kind, Status: s.Status, LatencyMS: millis(s.Latency), Error: s.Error}
		if s.Message != nil {
			m, cut := shorten(s.Message)
			j := toJSONMessage(m, kinds[i])
			steps[i].Message, steps[i].Truncated = &j, cut
		}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(struct {
		RunID      string     `json:"run_id"`
		Flow       string     `json:"flow"`
		StartedAt  time.Time  `json:"started_at"`
		DurationMS float64    `json:"duration_ms"`
		Passed     bool       `json:"passed"`
		Steps      []jsonStep `json:"steps"`
	}{r.RunID, r.Flow, r.StartedAt, millis(r.Duration), r.Passed, steps})
}

// The JUnit XML that CI systems read. Payloads are left out: these reports are widely shared.
type junitSuite struct {
	XMLName   xml.Name    `xml:"testsuite"`
	Name      string      `xml:"name,attr"`
	Tests     int         `xml:"tests,attr"`
	Failures  int         `xml:"failures,attr"`
	Skipped   int         `xml:"skipped,attr"`
	Time      string      `xml:"time,attr"`
	Timestamp string      `xml:"timestamp,attr"`
	Cases     []junitCase `xml:"testcase"`
}

type junitCase struct {
	Class   string        `xml:"classname,attr"`
	Name    string        `xml:"name,attr"`
	Time    string        `xml:"time,attr"`
	Failure *junitFailure `xml:"failure,omitempty"`
	Skipped *struct{}     `xml:"skipped,omitempty"`
}

type junitFailure struct {
	Message string `xml:"message,attr"`
	Text    string `xml:",chardata"`
}

func reportJUnit(w io.Writer, r *flow.Result) error {
	seconds := func(d time.Duration) string { return fmt.Sprintf("%.3f", d.Seconds()) }
	suite := junitSuite{
		Name: r.Flow, Tests: len(r.Steps), Failures: count(r, flow.Failed), Skipped: count(r, flow.Skipped),
		Time: seconds(r.Duration), Timestamp: r.StartedAt.UTC().Format("2006-01-02T15:04:05"),
	}
	for _, s := range r.Steps {
		c := junitCase{Class: r.Flow, Name: s.ID, Time: seconds(s.Latency)}
		switch s.Status {
		case flow.Failed:
			first, _, _ := strings.Cut(s.Error, "\n")
			c.Failure = &junitFailure{Message: first, Text: s.Error}
		case flow.Skipped:
			c.Skipped = &struct{}{}
		}
		suite.Cases = append(suite.Cases, c)
	}
	data, err := xml.MarshalIndent(suite, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s%s\n", xml.Header, data)
	return err
}
