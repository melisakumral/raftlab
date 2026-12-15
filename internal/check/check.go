// Package check verifies Raft's safety properties while a simulation runs.
// A Monitor inspects the cluster after every step and records the first
// violations of each property.
package check

import (
	"fmt"

	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/trace"
)

// Property names one safety guarantee.
type Property string

// The properties from figure 3 of the Raft paper that the monitor checks.
const (
	ElectionSafety  Property = "election-safety"      // at most one leader per term
	LogMatching     Property = "log-matching"         // same index and term imply identical prefixes
	LeaderComplete  Property = "leader-completeness"  // a leader holds every committed entry
	StateMachine    Property = "state-machine-safety" // no two servers commit different entries at one index
	CommitMonotonic Property = "commit-durability"    // a committed entry is never removed from a running majority
)

// Properties lists the checked properties in report order.
var Properties = []Property{ElectionSafety, LogMatching, LeaderComplete, StateMachine, CommitMonotonic}

// Describe returns a one-line explanation of p.
func Describe(p Property) string {
	switch p {
	case ElectionSafety:
		return "at most one leader is elected in a term"
	case LogMatching:
		return "logs that share an entry share everything before it"
	case LeaderComplete:
		return "every leader holds all committed entries"
	case StateMachine:
		return "no two servers commit different entries at an index"
	case CommitMonotonic:
		return "committed entries stay on a majority of servers"
	}
	return string(p)
}

// Violation is one detected breach.
type Violation struct {
	Property Property `json:"property"`
	Step     int      `json:"step"`
	At       int64    `json:"at"`
	Detail   string   `json:"detail"`
}

// Result summarizes one property.
type Result struct {
	Property    Property `json:"property"`
	Description string   `json:"description"`
	OK          bool     `json:"ok"`
	Violations  int      `json:"violations"`
	First       string   `json:"first,omitempty"`
	Checks      int      `json:"checks"`
}

// maxKept bounds the violations kept per property.
const maxKept = 20

// Monitor checks a cluster after every step.
type Monitor struct {
	c         *cluster.Cluster
	leaders   map[uint64]int // term -> leader
	committed []raft.Entry   // committed[i] is the entry at index i+1
	commitIn  []uint64       // term in which committed[i] was first seen committed
	counts    map[Property]int
	checks    int
	kept      []Violation
}

// Attach installs a monitor on c. It chains any existing OnStep hook.
func Attach(c *cluster.Cluster) *Monitor {
	m := &Monitor{c: c, leaders: map[uint64]int{}, counts: map[Property]int{}}
	prev := c.OnStep
	c.OnStep = func() {
		if prev != nil {
			prev()
		}
		m.Check()
	}
	return m
}

func (m *Monitor) fail(p Property, format string, args ...any) {
	m.counts[p]++
	if m.counts[p] <= maxKept {
		m.kept = append(m.kept, Violation{Property: p, Step: m.c.Steps(), At: m.c.Now(), Detail: fmt.Sprintf(format, args...)})
	}
}

// Check runs every property against the current state.
func (m *Monitor) Check() {
	m.checks++
	n := m.c.Size()
	logs := make([][]raft.Entry, n)
	for i := 0; i < n; i++ {
		logs[i] = m.c.Node(i).Log.Entries()
	}
	m.electionSafety()
	m.logMatching(logs)
	m.stateMachine(logs)
	m.leaderCompleteness(logs)
	m.durability(logs)
}

func (m *Monitor) electionSafety() {
	for i := 0; i < m.c.Size(); i++ {
		nd := m.c.Node(i)
		if nd.Role != raft.Leader {
			continue
		}
		if prev, ok := m.leaders[nd.Term]; ok && prev != i {
			m.fail(ElectionSafety, "term %d has two leaders: %s and %s", nd.Term, trace.Name(prev), trace.Name(i))
			continue
		}
		m.leaders[nd.Term] = i
	}
}

func (m *Monitor) logMatching(logs [][]raft.Entry) {
	for a := 0; a < len(logs); a++ {
		for b := a + 1; b < len(logs); b++ {
			la, lb := logs[a], logs[b]
			k := min(len(la), len(lb))
			// Find the highest shared index whose terms agree; every earlier
			// entry must then be identical.
			top := -1
			for i := k - 1; i >= 0; i-- {
				if la[i].Term == lb[i].Term {
					top = i
					break
				}
			}
			for i := 0; i <= top; i++ {
				if la[i] != lb[i] {
					m.fail(LogMatching, "%s and %s agree at index %d (term %d) but differ at index %d",
						trace.Name(a), trace.Name(b), top+1, la[top].Term, i+1)
					break
				}
			}
		}
	}
}

func (m *Monitor) stateMachine(logs [][]raft.Entry) {
	for i := range logs {
		commit := m.c.Node(i).Commit
		if commit > uint64(len(logs[i])) {
			m.fail(StateMachine, "%s commit index %d is past its log end %d", trace.Name(i), commit, len(logs[i]))
			commit = uint64(len(logs[i]))
		}
		for idx := uint64(1); idx <= commit; idx++ {
			e := logs[i][idx-1]
			if idx <= uint64(len(m.committed)) {
				if want := m.committed[idx-1]; want != e {
					m.fail(StateMachine, "%s committed %q (t%d) at index %d, earlier commit was %q (t%d)",
						trace.Name(i), e.Cmd, e.Term, idx, want.Cmd, want.Term)
				}
				continue
			}
			m.committed = append(m.committed, e)
			m.commitIn = append(m.commitIn, m.c.Node(i).Term)
		}
	}
}

func (m *Monitor) leaderCompleteness(logs [][]raft.Entry) {
	for i := range logs {
		nd := m.c.Node(i)
		if nd.Role != raft.Leader || !m.c.Alive(i) {
			continue
		}
		for idx, want := range m.committed {
			// A deposed leader that has not noticed yet may lag behind
			// commits made in later terms; the property covers leaders of
			// the commit term and every term after it.
			if nd.Term < m.commitIn[idx] {
				continue
			}
			if idx >= len(logs[i]) || logs[i][idx] != want {
				m.fail(LeaderComplete, "leader %s (t%d) is missing entry %d committed in term %d", trace.Name(i), nd.Term, idx+1, m.commitIn[idx])
				break
			}
		}
	}
}

func (m *Monitor) durability(logs [][]raft.Entry) {
	// Persistent logs survive crashes, so count every server.
	need := len(logs)/2 + 1
	for idx, want := range m.committed {
		have := 0
		for _, l := range logs {
			if idx < len(l) && l[idx] == want {
				have++
			}
		}
		if have < need {
			m.fail(CommitMonotonic, "committed entry %d (%q) is on %d servers, fewer than a majority of %d", idx+1, want.Cmd, have, need)
		}
	}
}

// Committed returns the entries known to be committed, in index order.
func (m *Monitor) Committed() []raft.Entry { return append([]raft.Entry(nil), m.committed...) }

// Leaders returns the leader elected in each term seen so far.
func (m *Monitor) Leaders() map[uint64]int {
	out := make(map[uint64]int, len(m.leaders))
	for k, v := range m.leaders {
		out[k] = v
	}
	return out
}

// Violations returns the kept violations in detection order.
func (m *Monitor) Violations() []Violation { return append([]Violation{}, m.kept...) }

// OK reports whether no property was violated.
func (m *Monitor) OK() bool { return len(m.counts) == 0 }

// Results summarizes every property.
func (m *Monitor) Results() []Result {
	out := make([]Result, 0, len(Properties))
	for _, p := range Properties {
		r := Result{Property: p, Description: Describe(p), OK: m.counts[p] == 0, Violations: m.counts[p], Checks: m.checks}
		for _, v := range m.kept {
			if v.Property == p {
				r.First = v.Detail
				break
			}
		}
		out = append(out, r)
	}
	return out
}
