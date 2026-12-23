// Command mqdock is a client for MQTT, Kafka and Redis messages.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"syscall"

	"github.com/three-ball/mqdock/internal/broker"
	"github.com/three-ball/mqdock/internal/config"
)

const usage = `Usage: mqdock <command>

Commands:
  pub <connection> <topic>    Publish one message
  tail <connection> <topic>   Print messages as they arrive, until Ctrl+C
  version                     Print the version

Run "mqdock pub -h" or "mqdock tail -h" for their flags.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the first Ctrl+C the default behaviour returns, so a second one kills a stuck exit.
	context.AfterFunc(ctx, stop)
	code := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// errUsage is a wrong command line. The message has already been printed.
var errUsage = errors.New("usage")

// run returns the process exit code: 0 on success, 1 on failure, 2 on wrong usage.
func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	var err error
	switch args[0] {
	case "version":
		fmt.Fprintln(stdout, "mqdock", version())
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
	case "pub":
		err = pub(ctx, args[1:], stdin, stderr)
	case "tail":
		err = tail(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "mqdock: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	}
	fmt.Fprintln(stderr, "mqdock:", err)
	return 1
}

// command holds what pub and tail share: the flags, and the connection and topic they name.
type command struct {
	flags  *flag.FlagSet
	config *string
}

func newCommand(name string, stderr io.Writer) command {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: mqdock %s [flags] <connection> <topic>\n\nFlags:\n", name)
		fs.PrintDefaults()
	}
	def := os.Getenv("MQDOCK_CONFIG")
	if def == "" {
		def = "connections.yaml"
	}
	return command{fs, fs.String("config", def, "connections `file`; the default can be set with MQDOCK_CONFIG")}
}

// parse accepts flags before, between and after the two arguments, then loads the connection
// and opens its driver.
func (c command) parse(args []string) (*config.Connection, broker.Driver, string, error) {
	var positional []string
	for {
		if err := c.flags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, nil, "", err
			}
			return nil, nil, "", errUsage // flag has printed the problem
		}
		if c.flags.NArg() == 0 {
			break
		}
		positional = append(positional, c.flags.Arg(0))
		args = c.flags.Args()[1:]
	}
	if len(positional) != 2 {
		c.flags.Usage()
		return nil, nil, "", errUsage
	}
	conns, err := config.Load(*c.config)
	if err != nil {
		return nil, nil, "", err
	}
	i := slices.IndexFunc(conns, func(x *config.Connection) bool { return x.Name == positional[0] })
	if i < 0 {
		return nil, nil, "", fmt.Errorf("no connection %q in %s", positional[0], *c.config)
	}
	d, err := broker.Open(conns[i])
	if err != nil {
		return nil, nil, "", err
	}
	return conns[i], d, positional[1], nil
}

func (c command) usageError(format string, args ...any) error {
	fmt.Fprintf(c.flags.Output(), "mqdock %s: %s\n", c.flags.Name(), fmt.Sprintf(format, args...))
	return errUsage
}

// version comes from the git tag or commit that the go command records at build time.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "(devel)"
}
