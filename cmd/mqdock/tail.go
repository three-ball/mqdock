package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
	"github.com/three-ball/mqdock/internal/wire"
)

func tail(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cmd := newCommand("tail", "<connection> <topic>", stderr)
	fs := cmd.flags
	from := fs.String("from", "latest", "start at latest, earliest, offset:N or time:RFC3339 (Kafka)")
	skip := fs.Bool("skip-retained", false, "leave out retained messages (MQTT)")
	count := fs.Int("n", 0, "stop after this `number` of messages; 0 means no limit")
	output := fs.String("o", "text", "output `format`: text or json, one message per line")

	conn, driver, topic, err := cmd.parse(args)
	if err != nil {
		return err
	}
	defer driver.Close()

	sel := broker.Selector{Topic: topic, SkipRetained: *skip}
	if err := parseFrom(*from, &sel); err != nil {
		return cmd.usageError("%v", err)
	}
	if *output != "text" && *output != "json" {
		return cmd.usageError("-o must be text or json")
	}
	if err := policy.CanRead(nil, conn); err != nil {
		return err
	}
	events, err := driver.Subscribe(ctx, sel)
	if err != nil {
		if ctx.Err() != nil {
			return nil // Ctrl+C while connecting
		}
		return err
	}

	// Status goes to stderr, so that stdout holds only messages.
	seen, lost := 0, error(nil)
	for e := range events {
		if s := e.State; s != nil {
			switch s.Status {
			case broker.Ready:
				fmt.Fprintf(stderr, "ready: waiting for messages on %q\n", topic)
			case broker.Disconnected:
				lost = s.Err
				fmt.Fprintln(stderr, "disconnected:", printable(fmt.Sprint(s.Err)))
			case broker.Reconnected:
				lost = nil
				fmt.Fprintln(stderr, "reconnected: messages may be missing")
			}
			continue
		}
		line := formatText(e.Message, conn.Kind)
		if *output == "json" {
			line = formatJSON(e.Message, conn.Kind)
		}
		if _, err := fmt.Fprintln(stdout, line); err != nil {
			return err
		}
		if seen++; seen == *count {
			return nil
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	if lost == nil {
		lost = errors.New("the broker closed it")
	}
	return fmt.Errorf("subscription ended: %w", lost)
}

func parseFrom(s string, sel *broker.Selector) error {
	kind, value, _ := strings.Cut(s, ":")
	var err error
	switch {
	case s == "latest":
		sel.From = broker.Latest
	case s == "earliest":
		sel.From = broker.Earliest
	case kind == "offset":
		sel.From = broker.AtOffset
		sel.Offset, err = strconv.ParseInt(value, 10, 64)
	case kind == "time":
		sel.From = broker.AtTime
		sel.Time, err = time.Parse(time.RFC3339, value)
	default:
		err = errors.New("unknown value")
	}
	if err != nil {
		return fmt.Errorf("-from %q: want latest, earliest, offset:N or time:2006-01-02T15:04:05Z", s)
	}
	return nil
}

// printable returns s on one line, safe for a terminal. Payloads come from other people, and
// control characters in them could rewrite the screen or worse, so such text is quoted.
func printable(s string) string {
	if utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return s
	}
	return strconv.Quote(s)
}

func formatText(m *broker.Message, kind string) string {
	var b strings.Builder
	b.WriteString(m.ReceivedAt.Format("15:04:05.000"))
	b.WriteByte(' ')
	b.WriteString(printable(m.Topic))
	if kind == config.Kafka {
		fmt.Fprintf(&b, " [%d@%d]", m.Partition, m.Offset)
	} else {
		fmt.Fprintf(&b, " qos=%d", m.QoS)
		if m.Retained {
			b.WriteString(" retained")
		}
	}
	if m.Key != nil {
		b.WriteString(" key=" + printable(string(m.Key)))
	}
	for _, h := range m.Headers {
		b.WriteString(" " + printable(h.Key) + "=" + printable(string(h.Value)))
	}
	if m.ContentType != "" {
		b.WriteString(" content-type=" + printable(m.ContentType))
	}
	if m.CorrelationData != nil {
		b.WriteString(" correlation-data=" + printable(string(m.CorrelationData)))
	}
	value := m.Value
	// Pretty-printed JSON is one line again once compacted.
	var compact bytes.Buffer
	if json.Compact(&compact, value) == nil {
		value = compact.Bytes()
	}
	switch {
	case !utf8.Valid(value):
		fmt.Fprintf(&b, "  (%d bytes, hex) %x", len(value), value)
	default:
		b.WriteString("  " + printable(string(value)))
	}
	return b.String()
}

func formatJSON(m *broker.Message, kind string) string {
	line, err := json.Marshal(wire.FromBroker(m, kind))
	if err != nil { // cannot happen: every field is marshalable
		return `{"error":` + strconv.Quote(err.Error()) + `}`
	}
	return string(line)
}
