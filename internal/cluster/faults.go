package cluster

import (
	"fmt"
	"strings"

	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/trace"
)

func (c *Cluster) applyFault(f Fault) {
	switch f.Action {
	case Crash:
		c.crash(f.Node - 1)
	case CrashLeader:
		if id := c.Leader(); id >= 0 {
			c.crash(id)
		}
	case CrashMajority:
		if id := c.Leader(); id >= 0 {
			c.crash(id)
		}
		for i := len(c.nodes) - 1; i >= 0 && c.down() < len(c.nodes)/2+1; i-- {
			c.crash(i)
		}
	case Restart:
		if f.Node > 0 {
			c.restart(f.Node - 1)
			return
		}
		for i := range c.nodes {
			c.restart(i)
		}
	case Partition:
		groups := make([][]int, len(f.Groups))
		for i, g := range f.Groups {
			for _, id := range g {
				groups[i] = append(groups[i], id-1)
			}
		}
		c.partition(groups)
	case Isolate:
		c.isolate(f.Node - 1)
	case IsolateLeader:
		if id := c.Leader(); id >= 0 {
			c.isolate(id)
		}
	case SplitLeader:
		if id := c.Leader(); id >= 0 {
			buddy := (id + 1) % len(c.nodes)
			c.partition([][]int{{id, buddy}})
		}
	case Heal:
		c.heal()
	case Propose:
		cmd := f.Cmd
		if cmd == "" {
			cmd = c.clientCmd()
		}
		c.propose(f.Node-1, cmd, false)
	case ProposeStale:
		cmd := f.Cmd
		if cmd == "" {
			cmd = c.clientCmd()
		}
		c.propose(-1, cmd, true)
	case DropRate:
		c.drop = f.Rate
		c.record(trace.Network, -1, -1, 0, 0, "", fmt.Sprintf("message loss set to %.0f%%", f.Rate*100))
	}
}

func (c *Cluster) crash(id int) {
	if !c.alive[id] {
		return
	}
	n := c.nodes[id]
	detail := "crashed"
	if n.Role == raft.Leader {
		detail = fmt.Sprintf("crashed while leading term %d", n.Term)
	}
	c.alive[id] = false
	c.elGen[id]++
	c.hbGen[id]++
	c.elArmed[id] = false
	c.record(trace.Crash, id, -1, n.Term, n.Log.LastIndex(), "", detail)
}

func (c *Cluster) restart(id int) {
	if c.alive[id] {
		return
	}
	c.alive[id] = true
	n := c.nodes[id]
	c.record(trace.Restart, id, -1, n.Term, n.Log.LastIndex(), "",
		fmt.Sprintf("restarts with term %d and %d log entries", n.Term, n.Log.LastIndex()))
	c.apply(id, n.Restart())
}

// partition puts each listed group on its own side; servers not listed
// share the remaining side.
func (c *Cluster) partition(groups [][]int) {
	for i := range c.group {
		c.group[i] = 0
	}
	for gi, g := range groups {
		for _, id := range g {
			c.group[id] = gi + 1
		}
	}
	c.record(trace.Partition, -1, -1, 0, 0, "", "network split "+c.describeGroups())
}

func (c *Cluster) isolate(id int) {
	c.partition([][]int{{id}})
}

func (c *Cluster) heal() {
	if !c.Partitioned() {
		return
	}
	for i := range c.group {
		c.group[i] = 0
	}
	c.record(trace.Heal, -1, -1, 0, 0, "", "network healed")
}

// Partitioned reports whether the network is split.
func (c *Cluster) Partitioned() bool {
	for _, g := range c.group {
		if g != c.group[0] {
			return true
		}
	}
	return false
}

// Groups returns the network sides as lists of server ids, ordered by the
// lowest id on each side.
func (c *Cluster) Groups() [][]int {
	order := []int{}
	by := map[int][]int{}
	for id, g := range c.group {
		if _, ok := by[g]; !ok {
			order = append(order, g)
		}
		by[g] = append(by[g], id)
	}
	out := make([][]int, 0, len(order))
	for _, g := range order {
		out = append(out, by[g])
	}
	return out
}

func (c *Cluster) describeGroups() string {
	parts := []string{}
	for _, g := range c.Groups() {
		names := []string{}
		for _, id := range g {
			names = append(names, trace.Name(id))
		}
		parts = append(parts, "{"+strings.Join(names, " ")+"}")
	}
	return strings.Join(parts, " | ")
}

func (c *Cluster) down() int {
	d := 0
	for _, a := range c.alive {
		if !a {
			d++
		}
	}
	return d
}
