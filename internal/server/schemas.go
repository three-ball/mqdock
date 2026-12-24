package server

import (
	"errors"
	"net/http"

	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/schema"
)

// The .proto files and the topics they decode. Editors and up: a viewer only reads the result.
func (s *Server) schemaRoutes() {
	s.handle("GET /api/schemas", policy.Editor, s.listSchemas)
	s.handle("POST /api/schemas", policy.Editor, s.uploadSchemas)
	s.handle("DELETE /api/schemas/{name}", policy.Editor, s.deleteSchema)
	s.handle("POST /api/decoders", policy.Editor, s.saveDecoder)
	s.handle("DELETE /api/decoders/{id}", policy.Editor, s.deleteDecoder)
}

// schemaError answers with what the person can put right, and hides the rest.
func (s *Server) schemaError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, schema.ErrInvalid) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.fail(w, r, err)
}

func (s *Server) listSchemas(w http.ResponseWriter, _ *http.Request, sess session) {
	u := sess.user.Policy()
	decoders := []schema.Decoder{}
	for _, d := range s.schemas.Decoders() {
		c := s.conns.Get(d.Connection)
		if c == nil && u.Role == policy.Admin || c != nil && policy.CanRead(u, c) == nil {
			decoders = append(decoders, d)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": s.schemas.Files(), "types": s.schemas.Types(), "decoders": decoders})
}

func (s *Server) uploadSchemas(w http.ResponseWriter, r *http.Request, sess session) {
	var in struct {
		Files map[string]string `json:"files"`
	}
	if !readJSON(w, r, 5<<20, &in) {
		return
	}
	if len(in.Files) == 0 {
		writeError(w, http.StatusBadRequest, "choose .proto files")
		return
	}
	if err := s.schemas.Upload(r.Context(), in.Files); err != nil {
		s.schemaError(w, r, err)
		return
	}
	for name := range in.Files {
		s.record(r, sess.user, "schema.upload", name, nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteSchema(w http.ResponseWriter, r *http.Request, sess session) {
	name := r.PathValue("name")
	if err := s.schemas.Remove(r.Context(), name); err != nil {
		s.schemaError(w, r, err)
		return
	}
	s.record(r, sess.user, "schema.delete", name, nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) saveDecoder(w http.ResponseWriter, r *http.Request, sess session) {
	var in schema.Decoder
	if !readJSON(w, r, 8<<10, &in) {
		return
	}
	c, ok := s.connection(w, in.Connection, sess.user.Policy())
	if !ok {
		return
	}
	in.Connection = c.Name
	d, err := s.schemas.Save(r.Context(), in)
	if err != nil {
		s.schemaError(w, r, err)
		return
	}
	s.record(r, sess.user, "decoder.save", c.Name, map[string]any{"pattern": d.Pattern, "type": d.Type})
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) deleteDecoder(w http.ResponseWriter, r *http.Request, sess session) {
	id, err := pathID(r)
	if err == nil {
		for _, d := range s.schemas.Decoders() {
			c := s.conns.Get(d.Connection)
			// One on a connection the user cannot read is not theirs to delete.
			if d.ID == id && (c != nil && policy.CanRead(sess.user.Policy(), c) == nil || c == nil && sess.user.Policy().Role == policy.Admin) {
				if err := s.schemas.Delete(r.Context(), id); err != nil {
					s.fail(w, r, err)
					return
				}
				s.record(r, sess.user, "decoder.delete", d.Connection, map[string]any{"pattern": d.Pattern})
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	}
	writeError(w, http.StatusNotFound, "no such decoder")
}
