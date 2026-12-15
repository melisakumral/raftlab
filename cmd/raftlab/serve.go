package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/melisakumral/raftlab/internal/logging"
	"github.com/melisakumral/raftlab/internal/server"
)

func init() {
	register(command{
		name:    "serve",
		usage:   "serve [flags]",
		summary: "open the live dashboard on 127.0.0.1",
		run:     runServe,
	})
}

// serveCtx lets tests stop the server; it is a signal context otherwise.
var serveCtx = func() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// serveListening is called with the listener address once serving starts.
var serveListening = func(string) {}

func runServe(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("serve", stderr)
	addr := fs.String("addr", "127.0.0.1:7979", "listen address")
	token := fs.String("token", os.Getenv("RAFTLAB_TOKEN"), "access token (default: $RAFTLAB_TOKEN, else random and printed at start)")
	allowRemote := fs.Bool("allow-remote", false, "allow listening on a non-loopback address")
	name := fs.String("scenario", "replication", "scenario to start with")
	nodes := fs.Int("nodes", 0, "number of servers, 3-7 (default: the scenario's own)")
	seed := fs.Uint64("seed", 1, "random seed")
	speed := fs.Float64("speed", 0.1, "simulated milliseconds per real millisecond")
	warmup := fs.Duration("warmup", 0, "simulated time to run before serving")
	level := fs.String("log-level", "info", "log level: debug, info, warn, error")
	asJSON := fs.Bool("log-json", false, "write logs as JSON")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return errors.New("serve takes no arguments; see serve -h")
	}
	log, err := logging.New(stderr, *level, *asJSON)
	if err != nil {
		return err
	}
	if *speed < 0.02 || *speed > 4 {
		return errors.New("-speed must be within 0.02-4")
	}
	sess, err := server.NewSession(server.SessionConfig{Scenario: *name, Nodes: *nodes, Seed: *seed, Speed: *speed})
	if err != nil {
		return err
	}
	if *warmup > 0 {
		sess.Advance(float64(warmup.Milliseconds()) / *speed)
	}
	srv, err := server.New(server.Config{
		Addr: *addr, Token: *token, AllowRemote: *allowRemote, Session: sess, Logger: log,
		Tick: 120 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("http://%s/?token=%s#/overview", ln.Addr(), srv.Token())
	_, _ = fmt.Fprintf(stdout, "raftlab dashboard: %s\n", url)
	log.Info("serving", "addr", ln.Addr().String(), "scenario", *name, "seed", *seed)
	serveListening(ln.Addr().String())
	ctx, stop := serveCtx()
	defer stop()
	return srv.Serve(ctx, ln)
}
