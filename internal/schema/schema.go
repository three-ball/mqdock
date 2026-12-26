// Package schema decodes Protobuf payloads with .proto files uploaded by the team.
package schema

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/policy"
)

const (
	maxFiles    = 100
	maxSource   = 4 << 20
	maxDecoders = 200
	maxJSON     = 1 << 20
)

// ErrInvalid wraps everything the person who uploads or maps can put right.
var ErrInvalid = errors.New("invalid")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// Nested says that a bytes field holds a message of its own, as a USP record holds a Msg.
type Nested struct {
	Field string `json:"field"` // from the outer message, e.g. no_session_context.payload
	Type  string `json:"type"`
}

// Decoder gives the topics of a connection their message type.
type Decoder struct {
	ID         int64    `json:"id"`
	Connection string   `json:"connection"`
	Pattern    string   `json:"pattern"`
	Type       string   `json:"type"`
	Nested     []Nested `json:"nested,omitempty"`
}

// Store holds the uploaded files and the decoders, in the database and compiled in memory.
type Store struct {
	db *sql.DB

	mu       sync.RWMutex
	files    map[string]string
	types    *protoregistry.Files
	decoders []Decoder
}

// Load reads and compiles what was saved.
func Load(db *sql.DB) (*Store, error) {
	s := &Store{db: db, files: map[string]string{}}
	rows, err := db.Query("SELECT name, source FROM protos")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, source string
		if err := rows.Scan(&name, &source); err != nil {
			return nil, err
		}
		s.files[name] = source
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close() // the database has one connection
	if s.types, err = compile(s.files); err != nil {
		return nil, err
	}
	rows, err = db.Query("SELECT id, connection, pattern, type, nested FROM decoders ORDER BY connection, pattern")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var d Decoder
		var nested string
		if err := rows.Scan(&d.ID, &d.Connection, &d.Pattern, &d.Type, &nested); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(nested), &d.Nested); err != nil {
			return nil, err
		}
		s.decoders = append(s.decoders, d)
	}
	return s, rows.Err()
}

var imports = regexp.MustCompile(`(?m)^\s*import\s+(?:public\s+|weak\s+)?"([^"]+)"`)

// compile reads the files from memory only, so that an import cannot reach the disk.
func compile(files map[string]string) (*protoregistry.Files, error) {
	// Files arrive by their plain name; an import may give a folder too.
	named := maps.Clone(files)
	for _, source := range files {
		for _, m := range imports.FindAllStringSubmatch(source, -1) {
			want, base := m[1], path.Base(m[1])
			if body, ok := named[base]; ok && want != base {
				delete(named, base)
				named[want] = body
			}
		}
	}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
		Accessor: protocompile.SourceAccessorFromMap(named),
	})}
	compiled, err := compiler.Compile(context.Background(), slices.Sorted(maps.Keys(named))...)
	if err != nil {
		return nil, invalid("%v", err)
	}
	out := &protoregistry.Files{}
	var add func(protoreflect.FileDescriptor) error
	add = func(f protoreflect.FileDescriptor) error {
		if _, err := out.FindFileByPath(f.Path()); err == nil {
			return nil
		}
		for i := range f.Imports().Len() {
			if err := add(f.Imports().Get(i).FileDescriptor); err != nil {
				return err
			}
		}
		return out.RegisterFile(f)
	}
	for _, f := range compiled {
		if err := add(f); err != nil {
			return nil, invalid("%v", err)
		}
	}
	return out, nil
}

func message(types *protoregistry.Files, name string) (protoreflect.MessageDescriptor, error) {
	d, err := types.FindDescriptorByName(protoreflect.FullName(name))
	md, ok := d.(protoreflect.MessageDescriptor)
	if err != nil || !ok {
		return nil, invalid("there is no message type %q", name)
	}
	return md, nil
}

// check reports whether the types of a decoder exist and its fields hold bytes.
func check(types *protoregistry.Files, d Decoder) error {
	root, err := message(types, d.Type)
	if err != nil {
		return err
	}
	for _, n := range d.Nested {
		if _, err := message(types, n.Type); err != nil {
			return err
		}
		at, names := root, strings.Split(n.Field, ".")
		for i, name := range names {
			f := at.Fields().ByName(protoreflect.Name(name))
			last := i == len(names)-1
			switch {
			case f == nil:
				return invalid("%s has no field %q", at.FullName(), name)
			case last && f.Kind() != protoreflect.BytesKind:
				return invalid("field %q does not hold bytes", n.Field)
			case !last && (f.Message() == nil || f.IsList() || f.IsMap()):
				return invalid("field %q is not a single message", name)
			}
			if !last {
				at = f.Message()
			}
		}
	}
	return nil
}

// Files returns the names of the uploaded files.
func (s *Store) Files() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.AppendSeq([]string{}, slices.Values(slices.Sorted(maps.Keys(s.files)))) // [] in JSON, never null
}

// Types returns every message type of the uploaded files.
func (s *Store) Types() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []string{}
	var walk func(protoreflect.MessageDescriptors)
	walk = func(all protoreflect.MessageDescriptors) {
		for i := range all.Len() {
			if m := all.Get(i); !m.IsMapEntry() {
				out = append(out, string(m.FullName()))
				walk(m.Messages())
			}
		}
	}
	s.types.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		if !strings.HasPrefix(f.Path(), "google/protobuf/") {
			walk(f.Messages())
		}
		return true
	})
	slices.Sort(out)
	return out
}

// Decoders returns the mappings.
func (s *Store) Decoders() []Decoder {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.decoders)
}

// replace compiles the new set of files and keeps it only if every decoder still works.
func (s *Store) replace(files map[string]string) (*protoregistry.Files, error) {
	size := 0
	for _, source := range files {
		size += len(source)
	}
	if len(files) > maxFiles || size > maxSource {
		return nil, invalid("at most %d files and %d MiB", maxFiles, maxSource>>20)
	}
	types, err := compile(files)
	if err != nil {
		return nil, err
	}
	for _, d := range s.decoders {
		if err := check(types, d); err != nil {
			return nil, fmt.Errorf("%w (used by the decoder of %s %s)", err, d.Connection, d.Pattern)
		}
	}
	return types, nil
}

// Upload adds files, replacing those of the same name. Nothing changes unless all compile.
func (s *Store) Upload(ctx context.Context, add map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	files := maps.Clone(s.files)
	for name, source := range add {
		if name != path.Base(name) || !strings.HasSuffix(name, ".proto") {
			return invalid("%q is not the plain name of a .proto file", name)
		}
		files[name] = source
	}
	types, err := s.replace(files)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for name, source := range add {
		if _, err := tx.ExecContext(ctx, "INSERT INTO protos (name, source) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET source = excluded.source", name, source); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.files, s.types = files, types
	return nil
}

// Remove deletes a file that no other file and no decoder needs.
func (s *Store) Remove(ctx context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	files := maps.Clone(s.files)
	delete(files, name)
	types, err := s.replace(files)
	if err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM protos WHERE name = $1", name); err != nil {
		return err
	}
	s.files, s.types = files, types
	return nil
}

// Save adds a decoder, or replaces the one of the same connection and pattern.
func (s *Store) Save(ctx context.Context, d Decoder) (Decoder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.Pattern == "" || len(d.Pattern) > 1024 || len(d.Nested) > 8 {
		return d, invalid("give a topic pattern, a type and at most 8 nested fields")
	}
	if err := check(s.types, d); err != nil {
		return d, err
	}
	i := slices.IndexFunc(s.decoders, func(o Decoder) bool { return o.Connection == d.Connection && o.Pattern == d.Pattern })
	if i < 0 && len(s.decoders) >= maxDecoders {
		return d, invalid("too many decoders, delete some first")
	}
	nested, err := json.Marshal(d.Nested)
	if err == nil {
		err = s.db.QueryRowContext(ctx, `INSERT INTO decoders (connection, pattern, type, nested) VALUES ($1, $2, $3, $4)
			ON CONFLICT (connection, pattern) DO UPDATE SET type = excluded.type, nested = excluded.nested
			RETURNING id`, d.Connection, d.Pattern, d.Type, string(nested)).Scan(&d.ID)
	}
	if err != nil {
		return d, err
	}
	if i < 0 {
		s.decoders = append(s.decoders, d)
	} else {
		s.decoders[i] = d
	}
	return d, nil
}

// Delete removes a decoder.
func (s *Store) Delete(ctx context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.ExecContext(ctx, "DELETE FROM decoders WHERE id = $1", id); err != nil {
		return err
	}
	s.decoders = slices.DeleteFunc(s.decoders, func(d Decoder) bool { return d.ID == id })
	return nil
}

// Decode fills in the decoded form of a message whose topic has a decoder. An exact topic
// wins over a pattern.
func (s *Store) Decode(connection, kind string, m *broker.Message) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var found *Decoder
	for i, d := range s.decoders {
		if d.Connection != connection {
			continue
		}
		if d.Pattern == m.Topic {
			found = &s.decoders[i]
			break
		}
		if found == nil && policy.MatchTopic(kind, d.Pattern, m.Topic) {
			found = &s.decoders[i]
		}
	}
	if found == nil {
		return
	}
	m.DecodedAs = found.Type
	out, err := s.decode(*found, m.Value)
	if err == nil && len(out) > maxJSON {
		err = errors.New("the decoded form is over 1 MiB")
	}
	// A nested field that fails still leaves the outer message to read.
	if err != nil {
		m.DecodeError = err.Error()
	}
	if len(out) <= maxJSON {
		m.Decoded = out
	}
}

// toJSON decodes data as one message type.
func (s *Store) toJSON(name string, data []byte) (map[string]any, error) {
	md, err := message(s.types, name)
	if err != nil {
		return nil, err
	}
	msg := dynamicpb.NewMessage(md)
	resolver := dynamicpb.NewTypes(s.types)
	if err := (proto.UnmarshalOptions{Resolver: resolver}).Unmarshal(data, msg); err != nil {
		return nil, fmt.Errorf("not a %s", name)
	}
	out, err := protojson.MarshalOptions{UseProtoNames: true, Resolver: resolver}.Marshal(msg)
	if err != nil {
		return nil, err
	}
	var v map[string]any
	dec := json.NewDecoder(bytes.NewReader(out))
	dec.UseNumber()
	return v, dec.Decode(&v)
}

func (s *Store) decode(d Decoder, data []byte) ([]byte, error) {
	doc, err := s.toJSON(d.Type, data)
	if err != nil {
		return nil, err
	}
	var failed error
	for _, n := range d.Nested {
		names := strings.Split(n.Field, ".")
		at := doc
		for _, name := range names[:len(names)-1] {
			at, _ = at[name].(map[string]any) // nil when this branch of a oneof is not set
		}
		last := names[len(names)-1]
		open := func(v any) any {
			text, _ := v.(string)
			raw, err := base64.StdEncoding.DecodeString(text)
			if err == nil {
				var inner map[string]any
				if inner, err = s.toJSON(n.Type, raw); err == nil {
					return inner
				}
			}
			failed = fmt.Errorf("%s: %w", n.Field, err)
			return v
		}
		switch v := at[last].(type) {
		case string:
			at[last] = open(v)
		case []any:
			for i := range v {
				v[i] = open(v[i])
			}
		}
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return out, failed
}

// Wrap decodes what a driver receives.
func (s *Store) Wrap(connection, kind string, d broker.Driver) broker.Driver {
	return decoding{d, s, connection, kind}
}

type decoding struct {
	broker.Driver
	store            *Store
	connection, kind string
}

func (d decoding) Subscribe(ctx context.Context, sel broker.Selector) (<-chan broker.Event, error) {
	in, err := d.Driver.Subscribe(ctx, sel)
	if err != nil {
		return nil, err
	}
	out := make(chan broker.Event, cap(in))
	go func() {
		defer close(out)
		for e := range in {
			if e.Message != nil {
				d.store.Decode(d.connection, d.kind, e.Message)
			}
			select {
			case out <- e:
			case <-ctx.Done():
				// Nobody reads any more; drain until the driver closes.
				for range in {
				}
				return
			}
		}
	}()
	return out, nil
}
