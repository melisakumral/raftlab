package main

import (
	"errors"
	"io"

	"github.com/melisakumral/raftlab/internal/report"
	"github.com/melisakumral/raftlab/internal/scenario"
)

func init() {
	register(command{
		name:    "scenario",
		usage:   "scenario [flags] <name> | list",
		summary: "run a built-in scenario, or list them",
		run:     runScenario,
	})
}

func runScenario(args []string, stdout, stderr io.Writer) error {
	var o output
	fs := newFlagSet("scenario", stderr)
	o.bind(fs)
	nodes := fs.Int("nodes", 0, "number of servers, 3-7 (default: the scenario's own)")
	seed := fs.Uint64("seed", 1, "random seed; the same seed gives the same run")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("give one scenario name, or list")
	}
	if pos[0] == "list" {
		format, err := report.ParseFormat(o.format)
		if err != nil {
			return err
		}
		return report.WriteScenarios(stdout, scenario.List(), format)
	}
	s, err := scenario.Get(pos[0])
	if err != nil {
		return err
	}
	return o.execute(s.Spec(*nodes, *seed), stdout, stderr)
}
