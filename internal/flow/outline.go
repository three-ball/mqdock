package flow

import (
	"bytes"
	"time"

	"go.yaml.in/yaml/v3"
)

// Outline describes a step as written, with its variables not filled in.
type Outline struct {
	ID     string        `json:"id"`
	Kind   string        `json:"kind"` // publish, expect or wait
	Conn   string        `json:"conn,omitempty"`
	Topic  string        `json:"topic,omitempty"`
	Key    bool          `json:"key,omitempty"` // Topic names a Redis key
	Within time.Duration `json:"-"`
	Wait   time.Duration `json:"-"`
}

// Outlines lists the steps of a flow. It reports nothing about mistakes: Parse does that.
func Outlines(data []byte) []Outline {
	var doc struct {
		Steps []*Step `yaml:"steps"`
	}
	if yaml.Unmarshal(data, &doc) != nil {
		return nil
	}
	var out []Outline
	for _, s := range doc.Steps {
		if s == nil {
			continue
		}
		o := Outline{ID: s.ID, Kind: "wait", Wait: s.Wait}
		switch {
		case s.Publish != nil:
			o.Kind, o.Conn, o.Topic = "publish", s.Publish.Conn, s.Publish.Topic
		case s.Expect != nil:
			o.Kind, o.Conn, o.Topic, o.Within = "expect", s.Expect.Conn, s.Expect.Topic, s.Expect.Within
			if s.Expect.Key != "" {
				o.Topic, o.Key = s.Expect.Key, true
			}
		}
		out = append(out, o)
	}
	return out
}

// Export writes the templates a flow names into it, so that "mqdock run" can run the file.
// A flow that names none is returned as it is, comments and all.
func Export(data []byte, template func(name string) (string, bool)) ([]byte, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	if len(root.Content) == 0 {
		return data, nil
	}
	changed := false
	if steps := child(root.Content[0], "steps"); steps != nil {
		for _, step := range steps.Content {
			publish := child(step, "publish")
			if publish == nil {
				continue
			}
			for i := 0; i+1 < len(publish.Content); i += 2 {
				key, value := publish.Content[i], publish.Content[i+1]
				if key.Value != "template" {
					continue
				}
				if body, ok := template(value.Value); ok {
					key.Value = "payload"
					*value = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: body, Style: yaml.LiteralStyle}
					changed = true
				}
			}
		}
	}
	if !changed {
		return data, nil
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&root); err != nil {
		return nil, err
	}
	return out.Bytes(), enc.Close()
}
