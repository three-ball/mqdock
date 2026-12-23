package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/client"
)

// revoked closes what was just opened if the session ended meanwhile. A sign-out or a role
// change deletes the sessions first and closes streams second, so one of the two sees it.
func (s *Server) revoked(w http.ResponseWriter, r *http.Request, sess session, stream *client.Stream) bool {
	if _, _, err := s.auth.Session(r.Context(), sess.token); err != nil {
		stream.Close()
		writeError(w, http.StatusUnauthorized, "your session ended")
		return true
	}
	return false
}

func (s *Server) newStream(w http.ResponseWriter, r *http.Request, sess session) {
	stream, err := s.streams.NewStream(client.Owner{UserID: sess.user.ID, Session: sess.token, Expires: sess.expires})
	if err != nil {
		writeError(w, http.StatusTooManyRequests, err.Error())
		return
	}
	if !s.revoked(w, r, sess, stream) {
		writeJSON(w, http.StatusCreated, map[string]string{"id": stream.ID})
	}
}

// stream finds the caller's own stream; it answers the request when there is none.
func (s *Server) stream(w http.ResponseWriter, r *http.Request, sess session) (*client.Stream, bool) {
	stream, err := s.streams.Stream(r.PathValue("id"), sess.user.ID)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return nil, false
	}
	return stream, true
}

func (s *Server) closeStream(w http.ResponseWriter, r *http.Request, sess session) {
	if stream, ok := s.stream(w, r, sess); ok {
		stream.Close()
		w.WriteHeader(http.StatusNoContent)
	}
}

var startNames = map[string]broker.Start{"": broker.Latest, "latest": broker.Latest, "earliest": broker.Earliest, "offset": broker.AtOffset, "time": broker.AtTime}

func (s *Server) addTail(w http.ResponseWriter, r *http.Request, sess session) {
	stream, ok := s.stream(w, r, sess)
	if !ok {
		return
	}
	var in struct {
		Connection   string    `json:"connection"`
		Topic        string    `json:"topic"`
		From         string    `json:"from"`
		Offset       int64     `json:"offset"`
		Time         time.Time `json:"time"`
		SkipRetained bool      `json:"skip_retained"`
	}
	if !readJSON(w, r, 8<<10, &in) {
		return
	}
	from, known := startNames[in.From]
	if !known || in.Topic == "" || len(in.Topic) > maxTopic || in.Offset < 0 {
		writeError(w, http.StatusBadRequest, "give a topic, and from latest, earliest, offset or time")
		return
	}
	u := sess.user.Policy()
	conn, ok := s.connection(w, in.Connection, u)
	if !ok {
		return
	}
	id, err := stream.AddTail(r.Context(), u, conn, broker.Selector{Topic: in.Topic, From: from, Offset: in.Offset, Time: in.Time, SkipRetained: in.SkipRetained})
	switch {
	case errors.Is(err, client.ErrTooManyTails):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, client.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case err != nil:
		writeError(w, http.StatusBadGateway, err.Error())
	case s.conns.Get(conn.Name) != conn:
		// Changed while connecting: the tail uses settings that no longer exist.
		stream.RemoveTail(id)
		writeError(w, http.StatusConflict, "the connection was changed, add the source again")
	case !s.revoked(w, r, sess, stream):
		writeJSON(w, http.StatusCreated, map[string]int{"id": id})
	}
}

func (s *Server) removeTail(w http.ResponseWriter, r *http.Request, sess session) {
	stream, ok := s.stream(w, r, sess)
	if !ok {
		return
	}
	id, err := strconv.Atoi(r.PathValue("tail"))
	if err == nil {
		err = stream.RemoveTail(id)
	}
	if err != nil {
		writeError(w, http.StatusNotFound, client.ErrNotFound.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// events is the server-sent event stream of one tab. A browser that reconnects sends the
// last ID it saw, and gets what is still buffered after it.
func (s *Server) events(w http.ResponseWriter, r *http.Request, sess session) {
	stream, ok := s.stream(w, r, sess)
	if !ok {
		return
	}
	after, _ := strconv.ParseUint(r.Header.Get("Last-Event-ID"), 10, 64) // 0 when absent
	reader, err := stream.Attach(after)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	defer reader.Close()
	rc := http.NewResponseController(w)
	rc.SetReadDeadline(time.Time{}) // the server's read timeout is not for this request
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no") // or nginx holds events back
	io.WriteString(w, "retry: 2000\n\n")
	for {
		if rc.Flush() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.heartbeat)
		events, err := reader.Next(ctx)
		cancel()
		// A browser that stops reading must not hold the handler for ever.
		rc.SetWriteDeadline(time.Now().Add(30 * time.Second))
		switch {
		case err == nil:
			for _, e := range events {
				if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.ID, e.Type, e.Data); err != nil {
					return
				}
			}
		case r.Context().Err() != nil:
			return
		case errors.Is(err, context.DeadlineExceeded):
			io.WriteString(w, ": ping\n\n")
		default:
			// Tell the page why, so that it does not keep reconnecting.
			fmt.Fprintf(w, "event: end\ndata: {}\n\n")
			rc.Flush()
			return
		}
	}
}
