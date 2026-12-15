// Package cluster runs a group of Raft servers on the deterministic
// simulator: a virtual network with latency, loss and partitions, server
// crashes and restarts, a client that proposes commands, and a full event
// trace. Given the same Spec and interventions it always produces the
// same history, which makes runs replayable step by step.
package cluster

import (
	"errors"
	"fmt"
	"slices"
)

// Action is a fault or client action applied to a running cluster.
type Action string

// Actions. Node numbers in faults are 1-based (S1 is node 1).
const (
	Crash         Action = "crash"          // stop Node
	CrashLeader   Action = "crash-leader"   // stop the current leader
	CrashMajority Action = "crash-majority" // stop the leader and then enough servers to lose the majority
	Restart       Action = "restart"        // start Node again, or every stopped server when Node is 0
	Partition     Action = "partition"      // split the network into Groups
	Isolate       Action = "isolate"        // cut Node off from everyone
	IsolateLeader Action = "isolate-leader" // cut the current leader off
	SplitLeader   Action = "split-leader"   // leader and one follower on one side, the rest on the other
	Heal          Action = "heal"           // remove every partition
	Propose       Action = "propose"        // client sends Cmd to the leader, or to Node
	ProposeStale  Action = "propose-stale"  // client sends Cmd to a deposed leader that has not noticed yet
	DropRate      Action = "droprate"       // set the message loss probability to Rate
)

// Actions lists every action.
var Actions = []Action{Crash, CrashLeader, CrashMajority, Restart, Partition, Isolate, IsolateLeader, SplitLeader, Heal, Propose, ProposeStale, DropRate}

// Fault is an action scheduled at a simulated time.
type Fault struct {
	At     int64   `json:"at_ms"`
	Action Action  `json:"action"`
	Node   int     `json:"node,omitempty"`
	Groups [][]int `json:"groups,omitempty"`
	Cmd    string  `json:"cmd,omitempty"`
	Rate   float64 `json:"rate,omitempty"`
}

// Intervention is an action applied after a given number of simulation
// steps, typically from the dashboard. Recording the step rather than the
// time keeps replays exact.
type Intervention struct {
	AfterStep int `json:"after_step"`
	Fault
}

// Spec describes a run. Durations are simulated milliseconds.
type Spec struct {
	Name        string  `json:"name"`
	Nodes       int     `json:"nodes"`
	Seed        uint64  `json:"seed"`
	Duration    int64   `json:"duration_ms"` // 0 runs until stopped
	ElectionMin int64   `json:"election_min_ms"`
	ElectionMax int64   `json:"election_max_ms"`
	Heartbeat   int64   `json:"heartbeat_ms"`
	LatencyMin  int64   `json:"latency_min_ms"`
	LatencyMax  int64   `json:"latency_max_ms"`
	DropRate    float64 `json:"drop_rate"`
	ClientEvery int64   `json:"client_every_ms"` // 0 disables the background client
	Faults      []Fault `json:"faults,omitempty"`
}

// Limits on the cluster size.
const (
	MinNodes = 3
	MaxNodes = 7
)

// WithDefaults fills unset timing fields with the values from the Raft
// paper: 150-300 ms election timeouts, 50 ms heartbeats.
func (s Spec) WithDefaults() Spec {
	if s.Name == "" {
		s.Name = "custom"
	}
	if s.Nodes == 0 {
		s.Nodes = 5
	}
	if s.ElectionMin == 0 {
		s.ElectionMin = 150
	}
	if s.ElectionMax == 0 {
		s.ElectionMax = 300
	}
	if s.Heartbeat == 0 {
		s.Heartbeat = 50
	}
	if s.LatencyMin == 0 {
		s.LatencyMin = 4
	}
	if s.LatencyMax == 0 {
		s.LatencyMax = 18
	}
	return s
}

// Validate checks the spec after defaults are applied.
func (s Spec) Validate() error {
	var errs []error
	if s.Nodes < MinNodes || s.Nodes > MaxNodes {
		errs = append(errs, fmt.Errorf("nodes must be %d-%d, got %d", MinNodes, MaxNodes, s.Nodes))
	}
	if s.Duration < 0 {
		errs = append(errs, errors.New("duration must not be negative"))
	}
	if s.ElectionMin <= 0 || s.ElectionMax <= s.ElectionMin {
		errs = append(errs, fmt.Errorf("election timeout range %d-%d ms is empty", s.ElectionMin, s.ElectionMax))
	}
	if s.Heartbeat <= 0 || s.Heartbeat >= s.ElectionMin {
		errs = append(errs, fmt.Errorf("heartbeat %d ms must be positive and below the election timeout", s.Heartbeat))
	}
	if s.LatencyMin <= 0 || s.LatencyMax < s.LatencyMin {
		errs = append(errs, fmt.Errorf("latency range %d-%d ms is invalid", s.LatencyMin, s.LatencyMax))
	}
	if s.DropRate < 0 || s.DropRate > 0.9 {
		errs = append(errs, fmt.Errorf("drop rate %.2f must be within 0-0.9", s.DropRate))
	}
	if s.ClientEvery < 0 {
		errs = append(errs, errors.New("client interval must not be negative"))
	}
	for i, f := range s.Faults {
		if f.At < 0 {
			errs = append(errs, fmt.Errorf("fault %d: negative time", i+1))
		}
		if err := f.check(s.Nodes); err != nil {
			errs = append(errs, fmt.Errorf("fault %d: %w", i+1, err))
		}
	}
	return errors.Join(errs...)
}

func (f Fault) check(n int) error {
	if !slices.Contains(Actions, f.Action) {
		return fmt.Errorf("unknown action %q", f.Action)
	}
	if f.Node < 0 || f.Node > n {
		return fmt.Errorf("node %d out of range 1-%d", f.Node, n)
	}
	switch f.Action {
	case Crash, Isolate:
		if f.Node == 0 {
			return fmt.Errorf("%s needs a node", f.Action)
		}
	case Partition:
		if len(f.Groups) < 2 {
			return errors.New("partition needs at least two groups")
		}
		seen := map[int]bool{}
		for _, g := range f.Groups {
			for _, id := range g {
				if id < 1 || id > n {
					return fmt.Errorf("partition node %d out of range 1-%d", id, n)
				}
				if seen[id] {
					return fmt.Errorf("node %d is in two groups", id)
				}
				seen[id] = true
			}
		}
	case DropRate:
		if f.Rate < 0 || f.Rate > 0.9 {
			return fmt.Errorf("drop rate %.2f must be within 0-0.9", f.Rate)
		}
	}
	return nil
}
