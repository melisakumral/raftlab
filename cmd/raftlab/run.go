package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/scenario"
)

func init() {
	register(command{
		name:    "run",
		usage:   "run [flags]",
		summary: "simulate a cluster with a client and optional faults",
		run:     runRun,
	})
}

func runRun(args []string, stdout, stderr io.Writer) error {
	var o output
	fs := newFlagSet("run", stderr)
	o.bind(fs)
	nodes := fs.Int("nodes", 5, "number of servers (3-7)")
	seed := fs.Uint64("seed", 1, "random seed; the same seed gives the same run")
	duration := fs.Duration("duration", 10*time.Second, "simulated time to run")
	client := fs.Duration("client", 300*time.Millisecond, "interval between client proposals (0 disables)")
	drop := fs.Float64("drop", 0, "probability that a message is lost (0-0.9)")
	latency := fs.Duration("latency", 18*time.Millisecond, "maximum one-way message latency")
	crashAt := fs.Duration("crash-leader-at", 0, "crash the leader at this simulated time")
	restartAt := fs.Duration("restart-at", 0, "restart every crashed server at this simulated time")
	isolateAt := fs.Duration("isolate-leader-at", 0, "cut the leader off the network at this simulated time")
	healAt := fs.Duration("heal-at", 0, "heal the network at this simulated time")
	specFile := fs.String("spec", "", "read the cluster spec from a JSON file instead of the flags above")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return errors.New("run takes no arguments; see run -h")
	}
	var sp cluster.Spec
	if *specFile != "" {
		f, err := os.Open(filepath.Clean(*specFile)) // #nosec G304 G703 -- the spec path is the user's own argument
		if err != nil {
			return err
		}
		sp, err = scenario.Load(f)
		_ = f.Close()
		if err != nil {
			return err
		}
	} else {
		sp = cluster.Spec{
			Name: "run", Nodes: *nodes, Seed: *seed, Duration: duration.Milliseconds(),
			ClientEvery: client.Milliseconds(), DropRate: *drop, LatencyMax: latency.Milliseconds(),
		}
		if sp.LatencyMax < 4 {
			sp.LatencyMin = max(sp.LatencyMax, 1)
		}
		add := func(d time.Duration, a cluster.Action) {
			if d > 0 {
				sp.Faults = append(sp.Faults, cluster.Fault{At: d.Milliseconds(), Action: a})
			}
		}
		add(*crashAt, cluster.CrashLeader)
		add(*restartAt, cluster.Restart)
		add(*isolateAt, cluster.IsolateLeader)
		add(*healAt, cluster.Heal)
	}
	return o.execute(sp, stdout, stderr)
}
