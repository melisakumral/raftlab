package cluster

import (
	"errors"
	"fmt"
	"sort"

	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/sim"
	"github.com/melisakumral/raftlab/internal/trace"
)

type evKind uint8

const (
	evDeliver evKind = iota
	evElection
	evHeartbeat
	evFault
	evClient
)

type event struct {
	kind   evKind
	node   int
	gen    uint64
	msg    raft.Message
	flight uint64
	fault  Fault
}

type flight struct {
	id        uint64
	msg       raft.Message
	sent, due int64
}

// Stats counts traffic and client activity over a run.
type Stats struct {
	Sent      int `json:"sent"`
	Delivered int `json:"delivered"`
	Dropped   int `json:"dropped"`
	Proposed  int `json:"proposed"`
	Rejected  int `json:"rejected"`
	Elections int `json:"elections"`
}

// Cluster is a simulated Raft cluster.
type Cluster struct {
	spec  Spec
	nodes []*raft.Node
	alive []bool
	group []int
	drop  float64

	q    sim.Queue[event]
	rng  *sim.RNG
	now  int64
	step int
	recs []trace.Record

	ivs    []Intervention
	ivNext int

	elGen, hbGen []uint64
	elArmed      []bool
	flights      map[uint64]flight
	flightSeq    uint64
	stats        Stats

	// OnStep, when set, runs after every step and every intervention. The
	// safety monitor hooks in here.
	OnStep func()
}

// New builds a cluster from spec (defaults applied) and the interventions
// to replay. Every server starts as a follower with an empty log.
func New(spec Spec, ivs []Intervention) (*Cluster, error) {
	spec = spec.WithDefaults()
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	for i, iv := range ivs {
		if err := iv.check(spec.Nodes); err != nil {
			return nil, fmt.Errorf("intervention %d: %w", i+1, err)
		}
	}
	n := spec.Nodes
	c := &Cluster{
		spec:    spec,
		alive:   make([]bool, n),
		group:   make([]int, n),
		drop:    spec.DropRate,
		rng:     sim.NewRNG(spec.Seed),
		ivs:     append([]Intervention(nil), ivs...),
		elGen:   make([]uint64, n),
		hbGen:   make([]uint64, n),
		elArmed: make([]bool, n),
		flights: map[uint64]flight{},
	}
	sort.SliceStable(c.ivs, func(i, j int) bool { return c.ivs[i].AfterStep < c.ivs[j].AfterStep })
	for i := 0; i < n; i++ {
		c.nodes = append(c.nodes, raft.New(i, n))
		c.alive[i] = true
		c.armElection(i)
	}
	for _, f := range spec.Faults {
		c.q.Push(f.At, event{kind: evFault, fault: f})
	}
	if spec.ClientEvery > 0 {
		c.q.Push(spec.ClientEvery, event{kind: evClient})
	}
	return c, nil
}

// Spec returns the spec with defaults applied.
func (c *Cluster) Spec() Spec { return c.spec }

// Size returns the number of servers.
func (c *Cluster) Size() int { return len(c.nodes) }

// Node returns server i. Callers must treat it as read-only.
func (c *Cluster) Node(i int) *raft.Node { return c.nodes[i] }

// Alive reports whether server i is running.
func (c *Cluster) Alive(i int) bool { return c.alive[i] }

// Now returns the simulated time of the last processed event.
func (c *Cluster) Now() int64 { return c.now }

// Steps returns how many queue events have been processed.
func (c *Cluster) Steps() int { return c.step }

// Records returns the trace so far. Callers must not modify it.
func (c *Cluster) Records() []trace.Record { return c.recs }

// Interventions returns the interventions of this run.
func (c *Cluster) Interventions() []Intervention { return append([]Intervention(nil), c.ivs...) }

// Stats returns traffic counters.
func (c *Cluster) Stats() Stats { return c.stats }

// Done reports whether the run has reached its duration or has no events.
func (c *Cluster) Done() bool {
	it, ok := c.q.Peek()
	return !ok || (c.spec.Duration > 0 && it.At > c.spec.Duration)
}

// Step processes the next event. It returns false when the run is over.
func (c *Cluster) Step() bool {
	c.applyInterventions()
	if c.Done() {
		return false
	}
	it, _ := c.q.Pop()
	c.now = it.At
	c.step++
	c.handle(it.Value)
	if c.OnStep != nil {
		c.OnStep()
	}
	return true
}

// Run processes events until the duration is reached. It refuses to run an
// unbounded spec.
func (c *Cluster) Run() error {
	if c.spec.Duration == 0 {
		return errors.New("run: spec has no duration")
	}
	for c.Step() {
	}
	return nil
}

// RunUntil processes every event due at or before simulated time t.
func (c *Cluster) RunUntil(t int64) {
	for {
		c.applyInterventions()
		it, ok := c.q.Peek()
		if !ok || it.At > t || !c.Step() {
			return
		}
	}
}

// RunSteps processes events until exactly n steps have run or the run ends.
func (c *Cluster) RunSteps(n int) {
	for c.step < n && c.Step() {
	}
	c.applyInterventions()
}

// RunRecords processes events until the trace holds at least n records.
func (c *Cluster) RunRecords(n int) {
	for len(c.recs) < n && c.Step() {
	}
}

// Intervene applies a fault now and records it so a replay applies it at
// the same step.
func (c *Cluster) Intervene(f Fault) error {
	if err := f.check(len(c.nodes)); err != nil {
		return err
	}
	if c.ivNext != len(c.ivs) {
		return errors.New("intervene: earlier interventions are still pending")
	}
	f.At = c.now
	c.ivs = append(c.ivs, Intervention{AfterStep: c.step, Fault: f})
	c.applyInterventions()
	return nil
}

func (c *Cluster) applyInterventions() {
	applied := false
	for c.ivNext < len(c.ivs) && c.ivs[c.ivNext].AfterStep <= c.step {
		c.applyFault(c.ivs[c.ivNext].Fault)
		c.ivNext++
		applied = true
	}
	if applied && c.OnStep != nil {
		c.OnStep()
	}
}

func (c *Cluster) handle(ev event) {
	switch ev.kind {
	case evDeliver:
		delete(c.flights, ev.flight)
		m := ev.msg
		switch {
		case !c.alive[m.To]:
			c.dropped(m, "receiver is down")
		case c.group[m.To] != c.group[m.From]:
			c.dropped(m, "partitioned")
		default:
			c.stats.Delivered++
			c.record(trace.Deliver, m.To, m.From, m.Term, msgIndex(m), m.Label(), describe(m))
			c.apply(m.To, c.nodes[m.To].Step(m))
		}
	case evElection:
		id := ev.node
		if !c.alive[id] || ev.gen != c.elGen[id] || c.nodes[id].Role == raft.Leader {
			return
		}
		c.elArmed[id] = false
		c.stats.Elections++
		c.record(trace.Timeout, id, -1, c.nodes[id].Term, 0, "", "election timer fired")
		c.apply(id, c.nodes[id].ElectionTimeout())
	case evHeartbeat:
		id := ev.node
		if !c.alive[id] || ev.gen != c.hbGen[id] || c.nodes[id].Role != raft.Leader {
			return
		}
		c.apply(id, c.nodes[id].HeartbeatTimeout())
	case evFault:
		c.applyFault(ev.fault)
	case evClient:
		c.propose(-1, c.clientCmd(), false)
		c.q.Push(c.now+c.spec.ClientEvery, event{kind: evClient})
	}
}

func (c *Cluster) apply(id int, out raft.Output) {
	n := c.nodes[id]
	for _, note := range out.Notes {
		c.record(noteKind(note.Kind), id, notePeer(note), note.Term, note.Index, "", note.Detail)
		if note.Kind == "leader" {
			c.elGen[id]++
			c.elArmed[id] = false
		}
	}
	for _, m := range out.Msgs {
		c.send(m)
	}
	if n.Role != raft.Leader && (out.ResetElection || !c.elArmed[id]) {
		c.armElection(id)
	}
	if out.Heartbeat && n.Role == raft.Leader {
		c.hbGen[id]++
		c.q.Push(c.now+c.spec.Heartbeat, event{kind: evHeartbeat, node: id, gen: c.hbGen[id]})
	}
}

func (c *Cluster) armElection(id int) {
	c.elGen[id]++
	c.elArmed[id] = true
	at := c.now + c.rng.Range(c.spec.ElectionMin, c.spec.ElectionMax)
	c.q.Push(at, event{kind: evElection, node: id, gen: c.elGen[id]})
}

func (c *Cluster) send(m raft.Message) {
	c.stats.Sent++
	if c.rng.Chance(c.drop) {
		c.dropped(m, "lost in transit")
		return
	}
	lat := c.rng.Range(c.spec.LatencyMin, c.spec.LatencyMax+1)
	c.flightSeq++
	c.flights[c.flightSeq] = flight{id: c.flightSeq, msg: m, sent: c.now, due: c.now + lat}
	c.q.Push(c.now+lat, event{kind: evDeliver, msg: m, flight: c.flightSeq})
}

func (c *Cluster) dropped(m raft.Message, why string) {
	c.stats.Dropped++
	c.record(trace.Drop, m.To, m.From, m.Term, msgIndex(m), m.Label(), why)
}

func (c *Cluster) record(k trace.Kind, node, peer int, term, index uint64, msg, detail string) {
	c.recs = append(c.recs, trace.Record{
		Seq: len(c.recs), Step: c.step, At: c.now, Kind: k,
		Node: node, Peer: peer, Term: term, Index: index, Msg: msg, Detail: detail,
	})
}

// leader returns the running leader with the highest term, or with the
// lowest term when stale is set (a deposed leader that has not noticed).
func (c *Cluster) leader(stale bool) int {
	best := -1
	for i, n := range c.nodes {
		if !c.alive[i] || n.Role != raft.Leader {
			continue
		}
		if best < 0 || (!stale && n.Term > c.nodes[best].Term) || (stale && n.Term < c.nodes[best].Term) {
			best = i
		}
	}
	if stale && best >= 0 && best == c.leader(false) {
		return -1
	}
	return best
}

// Leader returns the running leader with the highest term, or -1.
func (c *Cluster) Leader() int { return c.leader(false) }

func (c *Cluster) clientCmd() string {
	return fmt.Sprintf("set %c=%d", "abcdef"[c.rng.Intn(6)], c.rng.Intn(100))
}

func (c *Cluster) propose(target int, cmd string, stale bool) {
	id := target
	if id < 0 {
		id = c.leader(stale)
	}
	if id < 0 || !c.alive[id] || c.nodes[id].Role != raft.Leader {
		c.stats.Rejected++
		why := "no leader to accept"
		if id >= 0 {
			why = trace.Name(id) + " is not a running leader, refused"
		}
		c.record(trace.Reject, id, -1, 0, 0, "", fmt.Sprintf("%s %q", why, cmd))
		return
	}
	idx, _, out := c.nodes[id].Propose(cmd)
	c.stats.Proposed++
	c.record(trace.Propose, id, -1, c.nodes[id].Term, idx, "", fmt.Sprintf("%q at index %d", cmd, idx))
	c.apply(id, out)
}

func noteKind(k string) trace.Kind {
	switch k {
	case "election":
		return trace.Election
	case "leader":
		return trace.Leader
	case "follower":
		return trace.Follower
	case "vote":
		return trace.Vote
	case "commit":
		return trace.Commit
	case "truncate":
		return trace.Truncate
	}
	return trace.Accept
}

func notePeer(n raft.Note) int {
	if n.Kind == "vote" || n.Kind == "accept" {
		return n.Peer
	}
	return -1
}

func msgIndex(m raft.Message) uint64 {
	switch m.Kind {
	case raft.AppendRequest:
		return m.PrevIndex + uint64(len(m.Entries))
	case raft.AppendReply:
		return m.Match
	}
	return 0
}

func describe(m raft.Message) string {
	switch m.Kind {
	case raft.VoteRequest:
		return fmt.Sprintf("asks for a vote, log ends %d@t%d", m.LastIndex, m.LastTerm)
	case raft.VoteReply:
		if m.Granted {
			return "vote granted"
		}
		return "vote refused"
	case raft.AppendRequest:
		if len(m.Entries) == 0 {
			return fmt.Sprintf("heartbeat, commit %d", m.Commit)
		}
		return fmt.Sprintf("%d entries from %d, commit %d", len(m.Entries), m.PrevIndex+1, m.Commit)
	case raft.AppendReply:
		if m.Success {
			return fmt.Sprintf("ok, match %d", m.Match)
		}
		if m.Hint > 0 {
			return fmt.Sprintf("log mismatch, retry from %d", m.Hint)
		}
		return "rejected, stale term"
	}
	return ""
}
