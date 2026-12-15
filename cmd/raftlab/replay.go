package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/report"
	"github.com/melisakumral/raftlab/internal/trace"
)

func init() {
	register(command{
		name:    "replay",
		usage:   "replay [flags] trace.json",
		summary: "re-run an exported trace, verify it and step through it",
		run:     runReplay,
	})
}

func runReplay(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("replay", stderr)
	format := fs.String("format", "table", "output format: table, json or markdown")
	step := fs.Int("step", -1, "show the cluster state right after event number N")
	from := fs.Int("from", 0, "first event number to list")
	to := fs.Int("to", -1, "last event number to list (default: the end)")
	kinds := fs.String("kinds", "", "only these kinds (comma-separated)")
	node := fs.Int("node", 0, "only events involving this server (1-based)")
	heartbeats := fs.Bool("heartbeats", false, "include routine heartbeat traffic")
	summary := fs.Bool("summary", false, "print the run summary instead of events")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("give the trace file to replay")
	}
	out, err := report.ParseFormat(*format)
	if err != nil {
		return err
	}
	ks, err := trace.ParseKinds(*kinds)
	if err != nil {
		return err
	}
	e, err := readExport(pos[0])
	if err != nil {
		return err
	}
	c, err := cluster.New(e.Spec, e.Interventions)
	if err != nil {
		return err
	}
	m := check.Attach(c)
	c.RunSteps(e.Steps)
	got := trace.Digest(c.Records())
	if got != e.Digest || (e.Events != nil && trace.Digest(e.Events) != e.Digest) {
		_, _ = fmt.Fprintf(stderr, "replay diverged: got digest %.12s, trace records %.12s\n", got, e.Digest)
		return exitError{exitDiverged}
	}
	_, _ = fmt.Fprintf(stderr, "replay verified: %d steps, %d events, digest %.12s\n", c.Steps(), len(c.Records()), got)

	switch {
	case *step >= 0:
		if *step >= len(c.Records()) {
			return fmt.Errorf("event %d does not exist (trace has %d)", *step, len(c.Records()))
		}
		snap, rec, err := cluster.Frame(e.Spec, e.Interventions, *step)
		if err != nil {
			return err
		}
		return report.WriteSnapshot(stdout, snap, &rec, out)
	case *summary:
		return report.WriteSummary(stdout, report.Summarize(c, m), out)
	}
	f := trace.Filter{Kinds: ks, Node: *node - 1, Heartbeats: *heartbeats, From: *from, To: *to}
	return report.WriteRecords(stdout, trace.Select(c.Records(), f), out)
}
