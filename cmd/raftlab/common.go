package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/report"
	"github.com/melisakumral/raftlab/internal/trace"
)

// Exit statuses beyond the usual 0/1/2.
const (
	exitUnsafe   = 3 // a safety property was violated (with -strict)
	exitDiverged = 4 // a replay did not reproduce the recorded trace
)

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parseArgs parses flags that may appear before, between or after the
// positional arguments, which flag.Parse alone does not allow. A lone "--"
// ends flag parsing.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return pos, nil
		}
		if rest[0] == "--" {
			return append(pos, rest[1:]...), nil
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
}

// output holds the flags that control what a finished run prints.
type output struct {
	format     string
	events     bool
	kinds      string
	heartbeats bool
	export     string
	strict     bool
}

func (o *output) bind(fs *flag.FlagSet) {
	fs.StringVar(&o.format, "format", "table", "output format: table, json or markdown")
	fs.BoolVar(&o.events, "events", false, "print the event list instead of the summary")
	fs.StringVar(&o.kinds, "kinds", "", "with -events, only these kinds (comma-separated, e.g. leader,crash,commit)")
	fs.BoolVar(&o.heartbeats, "heartbeats", false, "with -events, include routine heartbeat traffic")
	fs.StringVar(&o.export, "export", "", "write a replayable trace file (JSON) to this path")
	fs.BoolVar(&o.strict, "strict", false, "exit with status 3 when a safety property is violated")
}

// execute runs a spec to its end under the safety monitor and prints the
// result.
func (o *output) execute(sp cluster.Spec, stdout, stderr io.Writer) error {
	format, err := report.ParseFormat(o.format)
	if err != nil {
		return err
	}
	kinds, err := trace.ParseKinds(o.kinds)
	if err != nil {
		return err
	}
	c, err := cluster.New(sp, nil)
	if err != nil {
		return err
	}
	if c.Spec().Duration == 0 {
		return fmt.Errorf("a run needs a duration")
	}
	m := check.Attach(c)
	if err := c.Run(); err != nil {
		return err
	}
	if o.export != "" {
		if err := writeExport(o.export, c.Export()); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(stderr, "trace written to %s (%d events)\n", o.export, len(c.Records()))
	}
	if o.events {
		f := trace.All()
		f.Kinds, f.Heartbeats = kinds, o.heartbeats
		err = report.WriteRecords(stdout, trace.Select(c.Records(), f), format)
	} else {
		err = report.WriteSummary(stdout, report.Summarize(c, m), format)
	}
	if err != nil {
		return err
	}
	if o.strict && !m.OK() {
		return exitError{exitUnsafe}
	}
	return nil
}

func writeExport(path string, e cluster.Export) error {
	f, err := os.Create(filepath.Clean(path)) // #nosec G304 G703 -- the export path is the user's own argument
	if err != nil {
		return err
	}
	if err := cluster.WriteExport(f, e); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func readExport(path string) (cluster.Export, error) {
	f, err := os.Open(filepath.Clean(path)) // #nosec G304 G703 -- the trace path is the user's own argument
	if err != nil {
		return cluster.Export{}, err
	}
	defer func() { _ = f.Close() }()
	return cluster.ReadExport(f)
}
