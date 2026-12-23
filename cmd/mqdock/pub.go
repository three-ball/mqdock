package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"strings"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
	"github.com/three-ball/mqdock/internal/policy"
)

func pub(ctx context.Context, args []string, stdin io.Reader, stderr io.Writer) error {
	cmd := newCommand("pub", "<connection> <topic>", stderr)
	fs := cmd.flags
	text := fs.String("m", "", "message `text`")
	file := fs.String("f", "", "read the message from a `file`, or from standard input with -")
	key := fs.String("key", "", "message key (Kafka)")
	partition := fs.Int("partition", -1, "partition; by default the key decides (Kafka)")
	qos := fs.Int("qos", -1, "0, 1 or 2 (MQTT, default 1)")
	retain := fs.Bool("retain", false, "keep as the topic's retained message (MQTT)")
	contentType := fs.String("content-type", "", "content type (MQTT 5)")
	correlation := fs.String("correlation-data", "", "correlation data (MQTT 5)")
	var headers []broker.Header
	fs.Func("H", "header as `name=value`, may be repeated (Kafka, MQTT 5)", func(s string) error {
		name, value, ok := strings.Cut(s, "=")
		if !ok || name == "" {
			return errors.New("want name=value")
		}
		headers = append(headers, broker.Header{Key: name, Value: []byte(value)})
		return nil
	})

	conn, driver, topic, err := cmd.parse(args)
	if err != nil {
		return err
	}
	defer driver.Close()

	// A flag given with an empty value still counts: -m "" is an empty message.
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	if given["m"] == given["f"] {
		return cmd.usageError("give the message with exactly one of -m and -f")
	}
	if *qos < -1 || *qos > 2 {
		return cmd.usageError("-qos must be 0, 1 or 2")
	}
	if given["partition"] && (*partition < 0 || *partition > math.MaxInt32) {
		return cmd.usageError("-partition must be 0 or more")
	}
	if err := policy.CanWrite(nil, conn, topic); err != nil {
		return err
	}

	m := broker.Message{Topic: topic, Value: []byte(*text), Headers: headers, Retained: *retain, ContentType: *contentType}
	switch {
	case *file == "-":
		m.Value, err = io.ReadAll(stdin)
	case given["f"]:
		m.Value, err = os.ReadFile(*file)
	}
	if err != nil {
		return err
	}
	if given["key"] {
		m.Key = []byte(*key)
	}
	if given["correlation-data"] {
		m.CorrelationData = []byte(*correlation)
	}
	switch {
	case *qos >= 0:
		m.QoS = byte(*qos)
	case conn.Kind == config.MQTT:
		m.QoS = 1 // wait for the broker: QoS 0 can report success for a lost message
	}
	var opt broker.PublishOpts
	if given["partition"] {
		p := int32(*partition)
		opt.Partition = &p
	}
	if err := driver.Publish(ctx, m, opt); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "published %d bytes to %q on %s\n", len(m.Value), topic, conn.Name)
	return nil
}
