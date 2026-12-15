// Package scenario holds the built-in simulation scenarios and loads
// custom ones from JSON.
package scenario

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"

	"github.com/melisakumral/raftlab/internal/cluster"
)

// Scenario is a named, parameterized cluster spec.
type Scenario struct {
	Name    string `json:"name"`
	Title   string `json:"title"`
	Summary string `json:"summary"`
	Watch   string `json:"watch"` // what to look for while it runs
	Nodes   int    `json:"nodes"` // default size
	build   func(nodes int) cluster.Spec
}

// Spec builds the scenario for a cluster size and seed. nodes 0 means the
// scenario's default size.
func (s Scenario) Spec(nodes int, seed uint64) cluster.Spec {
	if nodes == 0 {
		nodes = s.Nodes
	}
	sp := s.build(nodes)
	sp.Name, sp.Nodes, sp.Seed = s.Name, nodes, seed
	return sp.WithDefaults()
}

var builtins = []Scenario{
	{
		Name: "election", Title: "Leader election", Nodes: 5,
		Summary: "Servers start as followers with no leader. The first election timer to fire starts term 1; the candidate collects a majority of votes and starts sending heartbeats.",
		Watch:   "the first timeout, the vote requests fanning out, and the crown landing on the winner",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 3000}
		},
	},
	{
		Name: "replication", Title: "Log replication", Nodes: 5,
		Summary: "A client sends a command every 250 ms. The leader appends each one, replicates it with AppendEntries and commits it once a majority stores it.",
		Watch:   "entries turning committed in the log table a few milliseconds after each proposal",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 6000, ClientEvery: 250}
		},
	},
	{
		Name: "leader-crash", Title: "Leader crash", Nodes: 5,
		Summary: "The leader crashes at 2.5 s. Followers stop hearing heartbeats, one of them times out and wins a new term. The old leader restarts at 5 s and catches up as a follower.",
		Watch:   "the gap without a leader, the new crown, and the restarted server replaying missed entries",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 8000, ClientEvery: 300, Faults: []cluster.Fault{
				{At: 2500, Action: cluster.CrashLeader},
				{At: 5000, Action: cluster.Restart},
			}}
		},
	},
	{
		Name: "partition", Title: "Network partition", Nodes: 5,
		Summary: "At 2 s the leader and one follower are cut off from the other three. The majority elects a new leader and keeps committing; the old leader keeps accepting writes it can never commit. When the network heals at 6 s, the old leader steps down and its uncommitted entries are replaced.",
		Watch:   "two crowns in different terms, the stale writes in the log table, then the truncation after the heal",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 9000, ClientEvery: 400, Faults: []cluster.Fault{
				{At: 2000, Action: cluster.SplitLeader},
				{At: 2600, Action: cluster.ProposeStale, Cmd: "set z=1"},
				{At: 3400, Action: cluster.ProposeStale, Cmd: "set z=2"},
				{At: 6000, Action: cluster.Heal},
			}}
		},
	},
	{
		Name: "isolated-follower", Title: "Isolated follower", Nodes: 5,
		Summary: "One follower is cut off for 3 s. It keeps timing out and raising its term alone. When it comes back its higher term forces the leader to step down and a new election follows; its stale log means it cannot win.",
		Watch:   "the term counter of the isolated server climbing, then a disruptive election after the heal",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 8000, ClientEvery: 350, Faults: []cluster.Fault{
				{At: 1500, Action: cluster.Isolate, Node: 2},
				{At: 4500, Action: cluster.Heal},
			}}
		},
	},
	{
		Name: "quorum-loss", Title: "Quorum loss", Nodes: 5,
		Summary: "The leader and enough other servers to lose the majority crash at 2 s. The survivors cannot form a majority: proposals are refused and no new entries commit. The servers restart at 5 s and the cluster recovers.",
		Watch:   "rejected proposals and endless candidate terms while only a minority runs",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 8000, ClientEvery: 300, Faults: []cluster.Fault{
				{At: 2000, Action: cluster.CrashMajority},
				{At: 5000, Action: cluster.Restart},
			}}
		},
	},
	{
		Name: "flaky-network", Title: "Flaky network", Nodes: 5,
		Summary: "Every message has a 25% chance of being lost and latency is up to 60 ms. Elections split and retry, appends are resent, and the log still converges.",
		Watch:   "dropped messages in the event history and retried appends that still commit",
		build: func(int) cluster.Spec {
			return cluster.Spec{Duration: 8000, ClientEvery: 300, DropRate: 0.25, LatencyMin: 8, LatencyMax: 60}
		},
	},
	{
		Name: "rolling-restart", Title: "Rolling restart", Nodes: 5,
		Summary: "Each server is restarted in turn, one second apart, as in a rolling upgrade. Leadership moves when the leader's turn comes, and no committed entry is lost.",
		Watch:   "leadership hopping between servers while commits continue",
		build: func(n int) cluster.Spec {
			sp := cluster.Spec{Duration: int64(1500 + n*1000 + 1500), ClientEvery: 300}
			for i := 1; i <= n; i++ {
				at := int64(1500 + (i-1)*1000)
				sp.Faults = append(sp.Faults,
					cluster.Fault{At: at, Action: cluster.Crash, Node: i},
					cluster.Fault{At: at + 600, Action: cluster.Restart, Node: i})
			}
			return sp
		},
	},
}

// List returns the built-in scenarios in a stable order.
func List() []Scenario {
	out := append([]Scenario(nil), builtins...)
	return out
}

// Names returns the built-in scenario names, sorted.
func Names() []string {
	out := make([]string, 0, len(builtins))
	for _, s := range builtins {
		out = append(out, s.Name)
	}
	sort.Strings(out)
	return out
}

// Get finds a built-in scenario by name.
func Get(name string) (Scenario, error) {
	for _, s := range builtins {
		if s.Name == name {
			return s, nil
		}
	}
	return Scenario{}, fmt.Errorf("unknown scenario %q (have %v)", name, Names())
}

// Load reads a custom spec from JSON. Unknown fields are rejected so that
// typos do not silently fall back to defaults.
func Load(r io.Reader) (cluster.Spec, error) {
	var sp cluster.Spec
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sp); err != nil {
		return sp, fmt.Errorf("scenario file: %w", err)
	}
	sp = sp.WithDefaults()
	if err := sp.Validate(); err != nil {
		return sp, fmt.Errorf("scenario file: %w", err)
	}
	return sp, nil
}
