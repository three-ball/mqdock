package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/term"

	"github.com/three-ball/mqdock/internal/audit"
	"github.com/three-ball/mqdock/internal/auth"
	"github.com/three-ball/mqdock/internal/store"
)

// user handles "mqdock user create". It works on the database directly, so it needs no sign-in:
// whoever can read the data directory already has everything.
func user(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("user create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: mqdock user create [flags] <name>\n\nThe password is asked for, or read from standard input.\n\nFlags:\n")
		fs.PrintDefaults()
	}
	dataDir := dataDirFlag(fs)
	role := fs.String("role", "viewer", "`role`: viewer, editor or admin")
	if len(args) == 0 || args[0] != "create" {
		fs.Usage()
		return errUsage
	}
	names, err := command{flags: fs}.arguments(args[1:], 1)
	if err != nil {
		return err
	}
	password, err := readPassword(stdin, stderr)
	if err != nil {
		return err
	}
	db, err := store.FromEnv(*dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	u, err := auth.New(db).Create(ctx, names[0], password, *role)
	if err != nil {
		return err
	}
	entry := audit.Entry{Username: "(command line)", Action: "user.create", Target: u.Username, Detail: map[string]any{"role": u.Role}}
	if err := audit.New(db).Append(ctx, entry); err != nil {
		return fmt.Errorf("the user was created, but not recorded in the audit log: %w", err)
	}
	fmt.Fprintf(stdout, "created %s %q\n", u.Role, u.Username)
	return nil
}

// readPassword asks without echo on a terminal, and reads the first line otherwise.
func readPassword(stdin io.Reader, stderr io.Writer) (string, error) {
	if f, ok := stdin.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		fmt.Fprint(stderr, "Password: ")
		b, err := term.ReadPassword(int(f.Fd()))
		fmt.Fprintln(stderr)
		return string(b), err
	}
	line, err := bufio.NewReader(io.LimitReader(stdin, 1024)).ReadString('\n')
	if line == "" && err != nil {
		return "", errors.New("no password on standard input")
	}
	return strings.TrimRight(line, "\r\n"), nil
}
