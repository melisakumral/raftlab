package cluster

import (
	"sort"

	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/trace"
)

// NodeState is a server as seen at one moment.
type NodeState struct {
	ID        int          `json:"id"`
	Name      string       `json:"name"`
	Role      string       `json:"role"`
	Alive     bool         `json:"alive"`
	Term      uint64       `json:"term"`
	VotedFor  int          `json:"voted_for"`
	Leader    int          `json:"leader"`
	Commit    uint64       `json:"commit"`
	LastIndex uint64       `json:"last_index"`
	LastTerm  uint64       `json:"last_term"`
	Votes     int          `json:"votes"`
	Side      int          `json:"side"`
	Match     []uint64     `json:"match,omitempty"`
	Log       []raft.Entry `json:"log"`
}

// Flight is a message on the wire.
type Flight struct {
	ID      uint64 `json:"id"`
	From    int    `json:"from"`
	To      int    `json:"to"`
	Msg     string `json:"msg"`
	Term    uint64 `json:"term"`
	Entries int    `json:"entries"`
	Sent    int64  `json:"sent"`
	Due     int64  `json:"due"`
}

// Snapshot is the whole cluster at one moment.
type Snapshot struct {
	At          int64       `json:"at"`
	Step        int         `json:"step"`
	Records     int         `json:"records"`
	Term        uint64      `json:"term"`
	Leader      int         `json:"leader"`
	Commit      uint64      `json:"commit"`
	DropRate    float64     `json:"drop_rate"`
	Partitioned bool        `json:"partitioned"`
	Groups      [][]int     `json:"groups"`
	Nodes       []NodeState `json:"nodes"`
	Flights     []Flight    `json:"flights"`
}

// Snapshot captures the current state, including messages in flight.
func (c *Cluster) Snapshot() Snapshot {
	s := Snapshot{
		At: c.now, Step: c.step, Records: len(c.recs), Leader: c.Leader(),
		DropRate: c.drop, Partitioned: c.Partitioned(), Groups: c.Groups(),
		Nodes: make([]NodeState, 0, len(c.nodes)), Flights: []Flight{},
	}
	for i, n := range c.nodes {
		ns := NodeState{
			ID: i, Name: trace.Name(i), Role: n.Role.String(), Alive: c.alive[i],
			Term: n.Term, VotedFor: n.VotedFor, Leader: n.LeaderID, Commit: n.Commit,
			LastIndex: n.Log.LastIndex(), LastTerm: n.Log.LastTerm(), Votes: n.Votes(),
			Side: c.group[i], Log: n.Log.Entries(),
		}
		if ns.Log == nil {
			ns.Log = []raft.Entry{}
		}
		if !c.alive[i] {
			ns.Role = "down"
		}
		if n.Role == raft.Leader {
			for p := 0; p < len(c.nodes); p++ {
				ns.Match = append(ns.Match, n.MatchIndex(p))
			}
		}
		if n.Term > s.Term {
			s.Term = n.Term
		}
		if c.alive[i] && n.Commit > s.Commit {
			s.Commit = n.Commit
		}
		s.Nodes = append(s.Nodes, ns)
	}
	for _, f := range c.flights {
		s.Flights = append(s.Flights, Flight{
			ID: f.id, From: f.msg.From, To: f.msg.To, Msg: f.msg.Label(), Term: f.msg.Term,
			Entries: len(f.msg.Entries), Sent: f.sent, Due: f.due,
		})
	}
	sort.Slice(s.Flights, func(i, j int) bool { return s.Flights[i].ID < s.Flights[j].ID })
	return s
}
