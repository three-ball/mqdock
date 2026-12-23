package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/wire"
)

type keyJSON struct {
	Exists    bool          `json:"exists"`
	Type      string        `json:"type,omitempty"`
	TTLMS     int64         `json:"ttl_ms,omitempty"` // left out when the key does not expire
	Value     *wire.Bytes   `json:"value,omitempty"`
	Fields    []wire.Header `json:"fields,omitempty"`
	Truncated bool          `json:"truncated,omitempty"`
}

// readKey shows a Redis key to whoever may read the connection.
func (s *Server) readKey(w http.ResponseWriter, r *http.Request, sess session) {
	c, ok := s.connection(w, r.PathValue("name"), sess.user.Policy())
	if !ok {
		return
	}
	key := r.URL.Query().Get("key")
	if c.Kind != config.Redis || key == "" || len(key) > maxTopic {
		writeError(w, http.StatusBadRequest, "give a key of a redis connection")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), publishTimeout)
	defer cancel()
	var kv broker.KeyValue
	d, err := s.publisher(c) // the shared client of the connection
	if err == nil {
		if kr, ok := d.(broker.KeyReader); ok {
			kv, err = kr.ReadKey(ctx, key)
		} else {
			err = errors.New("this connection has no keys")
		}
	}
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	out := keyJSON{Exists: kv.Exists, Type: kv.Type, TTLMS: kv.TTL.Milliseconds(), Truncated: kv.Truncated}
	if kv.Value != nil {
		out.Value = wire.ToBytes(kv.Value)
	}
	for _, f := range kv.Fields {
		out.Fields = append(out.Fields, wire.Header{Name: f.Key, Value: wire.ToBytes(f.Value)})
	}
	writeJSON(w, http.StatusOK, out)
}
