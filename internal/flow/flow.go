// Package flow reads flow files: publish a message here, expect one there. It fills in the
// variables and decides whether a received message matches. Running a flow is the engine's job.
package flow

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/three-ball/mqdock/internal/broker"
)

const defaultTimeout = 60 * time.Second

// Limits that no sensible flow reaches, so that one cannot exhaust the server.
const (
	maxSteps = 50
	maxText  = 4 << 20 // of everything the variables expand to in one rendering
)

// Options say what a flow may reach outside itself.
type Options struct {
	// Env looks up {{env.NAME}}. Nil means there are no such variables.
	Env func(name string) (string, bool)
	// Files allows payload_file, relative to Dir.
	Files bool
	Dir   string
	// Template returns a saved payload by name. Nil means templates cannot be used.
	Template func(name string) (string, bool)
}

// Flow is a checked flow file whose variables are not filled in yet.
type Flow struct {
	name string // for errors
	data []byte
	opts Options
}

// Run is a flow with its variables filled in, for one execution.
type Run struct {
	ID      string
	Name    string
	Timeout time.Duration
	Steps   []*Step
}

// Step does exactly one of Publish, Expect or Wait.
type Step struct {
	ID      string        `yaml:"id"`
	After   string        `yaml:"after"` // id of an earlier step that must pass first
	Publish *Publish      `yaml:"publish"`
	Expect  *Expect       `yaml:"expect"`
	Wait    time.Duration `yaml:"wait"`
}

// Publish sends one message.
type Publish struct {
	Conn            string            `yaml:"conn"`
	Topic           string            `yaml:"topic"`
	Payload         string            `yaml:"payload"`
	PayloadFile     string            `yaml:"payload_file"` // relative to the flow file
	Template        string            `yaml:"template"`     // a saved payload, on the server
	Key             *string           `yaml:"key"`
	Headers         map[string]string `yaml:"headers"`
	Partition       *int32            `yaml:"partition"`
	QoS             *byte             `yaml:"qos"`
	Retain          bool              `yaml:"retain"`
	ContentType     string            `yaml:"content_type"`
	CorrelationData *string           `yaml:"correlation_data"`
}

// Message returns what to send. A nil QoS is left at 0 for the engine to decide.
func (p *Publish) Message() (broker.Message, broker.PublishOpts) {
	m := broker.Message{Topic: p.Topic, Value: []byte(p.Payload), Retained: p.Retain, ContentType: p.ContentType}
	if p.Key != nil {
		m.Key = []byte(*p.Key)
	}
	if p.QoS != nil {
		m.QoS = *p.QoS
	}
	if p.CorrelationData != nil {
		m.CorrelationData = []byte(*p.CorrelationData)
	}
	for _, name := range sortedKeys(p.Headers) {
		m.Headers = append(m.Headers, broker.Header{Key: name, Value: []byte(p.Headers[name])})
	}
	return m, broker.PublishOpts{Partition: p.Partition}
}

// Load reads and checks a flow file, with what the command line may reach: its files and
// the environment.
func Load(file string) (*Flow, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	return Parse(file, data, Options{Env: os.LookupEnv, Files: true, Dir: filepath.Dir(file)})
}

// Parse checks a flow. It fills the variables once, to report unknown ones, missing files
// and bad patterns before anything is published. name starts every error message.
func Parse(name string, data []byte, o Options) (*Flow, error) {
	f := &Flow{name: name, data: data, opts: o}
	if _, err := f.Render(); err != nil {
		return nil, err
	}
	return f, nil
}

// Render parses the file again and fills in fresh values, so two runs never share any.
func (f *Flow) Render() (*Run, error) {
	run, err := f.render()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", f.name, err)
	}
	return run, nil
}

func (f *Flow) render() (*Run, error) {
	var doc struct {
		Name    string        `yaml:"name"`
		Vars    yaml.Node     `yaml:"vars"`
		Steps   []*Step       `yaml:"steps"`
		Timeout time.Duration `yaml:"timeout"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(f.data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("only one YAML document is allowed")
	}
	switch {
	case doc.Name == "":
		return nil, errors.New("name is required")
	case len(doc.Steps) == 0:
		return nil, errors.New("no steps")
	case doc.Timeout < 0:
		return nil, errors.New("timeout must be positive")
	case doc.Timeout == 0:
		doc.Timeout = defaultTimeout
	}
	if len(doc.Steps) > maxSteps {
		return nil, fmt.Errorf("more than %d steps", maxSteps)
	}
	run := &Run{ID: newID(), Name: doc.Name, Timeout: doc.Timeout, Steps: doc.Steps}
	vars, err := resolveVars(&doc.Vars, run.ID, f.opts)
	if err != nil {
		return nil, err
	}

	// A second pass over the node tree, only to find line numbers.
	var root yaml.Node
	if err := yaml.Unmarshal(f.data, &root); err != nil {
		return nil, err
	}
	nodes := child(root.Content[0], "steps")
	seen := map[string]bool{}
	for i, s := range run.Steps {
		line := root.Content[0].Line
		if nodes != nil && i < len(nodes.Content) {
			line = nodes.Content[i].Line
		}
		fail := func(err error) error { return fmt.Errorf("line %d: step %d: %w", line, i+1, err) }
		if s == nil {
			return nil, fail(errors.New("is empty"))
		}
		if s.ID == "" || seen[s.ID] {
			return nil, fail(errors.New("id is required and must be unique"))
		}
		if s.After != "" && !seen[s.After] {
			return nil, fail(fmt.Errorf("after %q: no earlier step has that id", s.After))
		}
		seen[s.ID] = true
		if err := s.fill(vars); err != nil {
			return nil, fail(fmt.Errorf("%q: %w", s.ID, err))
		}
	}
	return run, nil
}

// child returns the value of key in a mapping node, or nil.
func child(n *yaml.Node, key string) *yaml.Node {
	for i := 0; n.Kind == yaml.MappingNode && i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

func (s *Step) fill(vars *vars) error {
	kinds := 0
	for _, set := range []bool{s.Publish != nil, s.Expect != nil, s.Wait != 0} {
		if set {
			kinds++
		}
	}
	switch {
	case kinds != 1:
		return errors.New("needs exactly one of publish, expect or wait")
	case s.Wait < 0:
		return errors.New("wait must be positive")
	case s.Publish != nil:
		return s.Publish.fill(vars)
	case s.Expect != nil:
		return s.Expect.fill(vars)
	}
	return nil
}

func (p *Publish) fill(v *vars) error {
	switch {
	case p.Conn == "" || p.Topic == "":
		return errors.New("publish needs conn and topic")
	case p.Payload != "" && p.PayloadFile != "", p.Template != "" && (p.Payload != "" || p.PayloadFile != ""):
		return errors.New("use one of payload, payload_file and template, not both")
	case p.QoS != nil && *p.QoS > 2:
		return errors.New("qos must be 0, 1 or 2")
	case p.Partition != nil && *p.Partition < 0:
		return errors.New("partition must be 0 or more")
	}
	if p.Template != "" {
		if v.opts.Template == nil {
			return errors.New("template: saved payloads exist only in the web UI; use payload")
		}
		body, ok := v.opts.Template(p.Template)
		if !ok {
			return fmt.Errorf("no template %q", p.Template)
		}
		p.Payload = body
	}
	if p.PayloadFile != "" {
		if !v.opts.Files {
			return errors.New("payload_file cannot be used on the server; use payload or template")
		}
		path := p.PayloadFile
		if !filepath.IsAbs(path) {
			path = filepath.Join(v.opts.Dir, path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("payload_file: %w", err)
		}
		p.Payload = string(data)
	}
	// A binary file is sent as it is.
	if utf8.ValidString(p.Payload) {
		v.expand(&p.Payload)
	}
	v.expand(&p.Topic, p.Key, p.CorrelationData, &p.ContentType)
	p.Headers = v.expandMap(p.Headers)
	return v.err
}

var reference = regexp.MustCompile(`\{\{\s*([^{}]*?)\s*\}\}`)

// vars replaces {{name}}. The first unknown name is kept in err.
type vars struct {
	opts   Options
	values map[string]string
	used   int // bytes expanded so far
	err    error
}

func newID() string { return strings.ToLower(rand.Text()[:12]) }

// Expand fills the variables of one payload, as a flow would.
func Expand(text string, env func(string) (string, bool)) (string, error) {
	v := &vars{opts: Options{Env: env}, values: map[string]string{"run_id": newID()}}
	v.expand(&text)
	return text, v.err
}

func resolveVars(n *yaml.Node, runID string, o Options) (*vars, error) {
	v := &vars{opts: o, values: map[string]string{"run_id": runID}}
	if n.Kind == 0 {
		return v, nil
	}
	if n.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("line %d: vars must be a map of name to text", n.Line)
	}
	// In file order, so a variable may use the ones above it.
	for i := 0; i+1 < len(n.Content); i += 2 {
		name, value := n.Content[i].Value, n.Content[i+1]
		if value.Kind != yaml.ScalarNode || name == "run_id" || name == "uuid" || name == "now" || name == "random_mac" || strings.HasPrefix(name, "env.") {
			return nil, fmt.Errorf("line %d: var %q: the value must be text, and the name not a built-in one", value.Line, name)
		}
		text := value.Value
		v.expand(&text)
		if v.err != nil {
			return nil, fmt.Errorf("line %d: var %q: %w", value.Line, name, v.err)
		}
		v.values[name] = text
	}
	return v, nil
}

func (v *vars) expand(fields ...*string) {
	for _, field := range fields {
		if field == nil {
			continue
		}
		*field = reference.ReplaceAllStringFunc(*field, func(match string) string {
			if v.used > maxText {
				v.fail(errors.New("the variables expand to more than 4 MiB"))
				return ""
			}
			value := v.lookup(reference.FindStringSubmatch(match)[1])
			v.used += len(value)
			return value
		})
	}
}

func (v *vars) expandMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for name, value := range m {
		v.expand(&name, &value)
		out[name] = value
	}
	return out
}

func (v *vars) lookup(name string) string {
	if value, ok := v.values[name]; ok {
		return value
	}
	switch name {
	case "uuid":
		var b [16]byte
		rand.Read(b[:])
		b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80 // version 4, RFC 9562
		return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
	case "now":
		return time.Now().UTC().Format(time.RFC3339Nano)
	case "random_mac":
		var b [6]byte
		rand.Read(b[:])
		b[0] = b[0]&^0x01 | 0x02 // locally administered, so never a real device
		return fmt.Sprintf("%x", b)
	}
	if env, ok := strings.CutPrefix(name, "env."); ok {
		if v.opts.Env != nil {
			if value, ok := v.opts.Env(env); ok {
				return value
			}
		}
		v.fail(fmt.Errorf("environment variable %s is not set", env))
		return ""
	}
	v.fail(fmt.Errorf("unknown variable {{%s}}", name))
	return ""
}

func (v *vars) fail(err error) {
	if v.err == nil {
		v.err = err
	}
}
