package flow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/three-ball/mqdock/internal/broker"
)

// Expect waits for a message. Match picks it out of the traffic; Assert then judges it.
type Expect struct {
	Conn   string        `yaml:"conn"`
	Key    string        `yaml:"key"` // a Redis key to wait for, in place of topic
	Topic  string        `yaml:"topic"`
	Match  Match         `yaml:"match"`
	Assert []*Assert     `yaml:"assert"`
	Within time.Duration `yaml:"within"` // 0 means until the flow times out
}

// Match says which message is ours: every entry must hold.
type Match struct {
	Key      *string              `yaml:"key"`
	Header   map[string]string    `yaml:"header"`
	JSONPath map[string]yaml.Node `yaml:"jsonpath"`

	values map[string]any // JSONPath, decoded and filled in
}

// Assert checks one thing: a JSONPath of the payload, a header, or else the whole payload.
type Assert struct {
	JSONPath string    `yaml:"jsonpath"`
	Header   string    `yaml:"header"`
	Exists   *bool     `yaml:"exists"`
	Equals   yaml.Node `yaml:"equals"`
	Regex    string    `yaml:"regex"`

	equals any
	regex  *regexp.Regexp
}

func (e *Expect) fill(v *vars) error {
	switch {
	case e.Conn == "" || (e.Topic == "") == (e.Key == ""):
		return errors.New("expect needs conn, and either topic or key")
	case e.Key != "" && (e.Match.Key != nil || len(e.Match.Header) > 0 || len(e.Match.JSONPath) > 0):
		return errors.New("a redis key has nothing to match: the key is already named")
	}
	if e.Within < 0 {
		return errors.New("within must be positive")
	}
	v.expand(&e.Topic, &e.Key, e.Match.Key)
	e.Match.Header = v.expandMap(e.Match.Header)
	e.Match.values = map[string]any{}
	for path, node := range e.Match.JSONPath {
		if _, err := parsePath(path); err != nil {
			return err
		}
		value, err := v.value(&node)
		if err != nil {
			return fmt.Errorf("match %s: %w", path, err)
		}
		e.Match.values[path] = value
	}
	for i, a := range e.Assert {
		if a == nil {
			return fmt.Errorf("assert %d is empty", i+1)
		}
		if err := a.fill(v); err != nil {
			return fmt.Errorf("assert %d: %w", i+1, err)
		}
	}
	return v.err
}

func (a *Assert) fill(v *vars) error {
	checks := 0
	for _, set := range []bool{a.Exists != nil, a.Equals.Kind != 0, a.Regex != ""} {
		if set {
			checks++
		}
	}
	switch {
	case checks != 1:
		return errors.New("needs exactly one of exists, equals or regex")
	case a.JSONPath != "" && a.Header != "":
		return errors.New("use jsonpath or header, not both")
	case a.Exists != nil && a.JSONPath == "" && a.Header == "":
		return errors.New("exists needs a jsonpath or a header")
	}
	if a.JSONPath != "" {
		if _, err := parsePath(a.JSONPath); err != nil {
			return err
		}
	}
	v.expand(&a.Header, &a.Regex)
	if v.err != nil {
		return v.err
	}
	var err error
	if a.Equals.Kind != 0 {
		if a.equals, err = v.value(&a.Equals); err != nil {
			return fmt.Errorf("equals: %w", err)
		}
		if _, text := a.equals.(string); a.JSONPath == "" && !text {
			return errors.New("equals on a header or the payload needs text")
		}
	}
	if a.Regex != "" {
		if a.regex, err = regexp.Compile(a.Regex); err != nil {
			return fmt.Errorf("regex: %w", err)
		}
	}
	return nil
}

// value decodes a YAML value, fills the variables in its texts and turns it into the form
// that decodeJSON returns.
func (v *vars) value(n *yaml.Node) (any, error) {
	var raw any
	if err := n.Decode(&raw); err != nil {
		return nil, err
	}
	var fill func(any) any
	fill = func(x any) any {
		switch x := x.(type) {
		case string:
			v.expand(&x)
			return x
		case []any:
			for i := range x {
				x[i] = fill(x[i])
			}
		case map[string]any:
			for k := range x {
				x[k] = fill(x[k])
			}
		}
		return x
	}
	data, err := json.Marshal(fill(raw))
	if err != nil {
		return nil, errors.New("not a JSON value")
	}
	if v.err != nil {
		return nil, v.err
	}
	return decodeJSON(data)
}

// Matches reports whether the message is the one this step waits for.
func (e *Expect) Matches(m *broker.Message) bool {
	if e.Match.Key != nil && (m.Key == nil || string(m.Key) != *e.Match.Key) {
		return false
	}
	for name, want := range e.Match.Header {
		if !slices.ContainsFunc(m.Headers, func(h broker.Header) bool { return h.Key == name && string(h.Value) == want }) {
			return false
		}
	}
	if len(e.Match.values) == 0 {
		return true
	}
	doc, err := decodeJSON(m.Payload())
	if err != nil {
		return false
	}
	for path, want := range e.Match.values {
		if got, ok := lookupPath(doc, path); !ok || !equal(got, want) {
			return false
		}
	}
	return true
}

// Check returns every assertion the message fails.
func (e *Expect) Check(m *broker.Message) error {
	var failures []error
	for _, a := range e.Assert {
		if err := a.check(m); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (a *Assert) check(m *broker.Message) error {
	what, found, got := "payload", true, any(string(m.Payload()))
	switch {
	case a.JSONPath != "":
		what = a.JSONPath
		doc, err := decodeJSON(m.Payload())
		if err != nil {
			return fmt.Errorf("%s: the payload is not JSON", what)
		}
		got, found = lookupPath(doc, a.JSONPath)
	case a.Header != "":
		what = "header " + a.Header
		i := slices.IndexFunc(m.Headers, func(h broker.Header) bool { return h.Key == a.Header })
		if found = i >= 0; found {
			got = string(m.Headers[i].Value)
		}
	}
	switch {
	case a.Exists != nil:
		if found != *a.Exists {
			return fmt.Errorf("%s: exists is %v, want %v", what, found, *a.Exists)
		}
	case !found:
		return fmt.Errorf("%s: not found", what)
	case a.regex != nil:
		text, ok := got.(string)
		if !ok {
			text = show(got)
		}
		if !a.regex.MatchString(text) {
			return fmt.Errorf("%s: %s does not match %q", what, show(got), a.Regex)
		}
	case !equal(got, a.equals):
		return fmt.Errorf("%s: got %s, want %s", what, show(got), show(a.equals))
	}
	return nil
}

// show prints a value as JSON, shortened: it goes into reports.
func show(v any) string {
	data, _ := json.Marshal(v)
	if len(data) > 120 {
		return string(data[:120]) + "..."
	}
	return string(data)
}

// decodeJSON keeps numbers as written, so large integers lose nothing.
func decodeJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("more than one JSON value")
	}
	return v, nil
}

// equal compares decoded JSON. Numbers compare by value: 1 equals 1.0.
func equal(a, b any) bool {
	switch a := a.(type) {
	case json.Number:
		b, ok := b.(json.Number)
		if !ok {
			return false
		}
		// Parsed with a fixed precision, so a huge exponent in a payload cannot exhaust memory.
		x, _, errX := big.ParseFloat(a.String(), 10, 256, big.ToNearestEven)
		y, _, errY := big.ParseFloat(b.String(), 10, 256, big.ToNearestEven)
		return errX == nil && errY == nil && x.Cmp(y) == 0
	case []any:
		b, ok := b.([]any)
		return ok && slices.EqualFunc(a, b, equal)
	case map[string]any:
		b, ok := b.(map[string]any)
		return ok && maps.EqualFunc(a, b, equal)
	}
	return a == b
}

var segment = regexp.MustCompile(`^(?:\.([^.\[\]*]+)|\[(\d+)\]|\['([^']*)'\]|\["([^"]*)"\])`)

// parsePath accepts the part of JSONPath that names one value: $, .name, [0] and ["name"].
// shortcut: no wildcards, filters or "..": use a JSONPath library if a flow needs them.
func parsePath(path string) ([]any, error) {
	rest, ok := strings.CutPrefix(path, "$")
	var steps []any
	for ok && rest != "" {
		m := segment.FindStringSubmatch(rest)
		if m == nil {
			ok = false
			break
		}
		rest = rest[len(m[0]):]
		switch {
		case m[2] != "":
			i, err := strconv.Atoi(m[2])
			ok = err == nil
			steps = append(steps, i)
		case m[1] != "":
			steps = append(steps, m[1])
		default:
			steps = append(steps, m[3]+m[4])
		}
	}
	if !ok {
		return nil, fmt.Errorf(`jsonpath %q: use $, .name, [0] or ["name"]`, path)
	}
	return steps, nil
}

func lookupPath(doc any, path string) (any, bool) {
	steps, err := parsePath(path)
	if err != nil {
		return nil, false
	}
	for _, step := range steps {
		switch step := step.(type) {
		case string:
			object, ok := doc.(map[string]any)
			if !ok {
				return nil, false
			}
			if doc, ok = object[step]; !ok {
				return nil, false
			}
		case int:
			list, ok := doc.([]any)
			if !ok || step >= len(list) {
				return nil, false
			}
			doc = list[step]
		}
	}
	return doc, true
}

func sortedKeys(m map[string]string) []string { return slices.Sorted(maps.Keys(m)) }
