package server

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/scenario"
	"github.com/melisakumral/raftlab/internal/trace"
)

// bucketMS is the width of one sparkline bucket in simulated time.
const bucketMS = 250

// maxBuckets bounds the sparkline history.
const maxBuckets = 240

// Bucket aggregates activity over bucketMS of simulated time.
type Bucket struct {
	At        int64  `json:"at"`
	Delivered int    `json:"delivered"`
	Dropped   int    `json:"dropped"`
	Commit    uint64 `json:"commit"`
	Elections int    `json:"elections"`
}

// TermInfo is one term in the leader history.
type TermInfo struct {
	Term   uint64 `json:"term"`
	Leader int    `json:"leader"`
	At     int64  `json:"at"`
	Won    int64  `json:"won"`
}

// Session is the live simulation behind the dashboard. Simulated time
// advances with the wall clock at Speed; interventions are recorded by
// step so the run stays replayable.
type Session struct {
	mu       sync.Mutex
	name     string
	spec     cluster.Spec
	c        *cluster.Cluster
	m        *check.Monitor
	speed    float64
	paused   bool
	clock    float64
	limit    int
	limited  bool
	version  int
	seen     int
	buckets  []Bucket
	terms    []TermInfo
	notable  []trace.Record // recent non-heartbeat records not yet streamed
	maxTrail int
}

// SessionConfig configures a Session.
type SessionConfig struct {
	Scenario string  // built-in scenario name
	Nodes    int     // 0: the scenario's default
	Seed     uint64  // random seed
	Speed    float64 // simulated ms per wall-clock ms (default 0.1)
	Limit    int     // pause after this many records (default 150000)
}

// NewSession starts a session paused at time zero.
func NewSession(cfg SessionConfig) (*Session, error) {
	if cfg.Speed <= 0 {
		cfg.Speed = 0.1
	}
	if cfg.Limit <= 0 {
		cfg.Limit = 150000
	}
	if cfg.Scenario == "" {
		cfg.Scenario = "replication"
	}
	s := &Session{speed: cfg.Speed, limit: cfg.Limit, maxTrail: 64}
	if err := s.load(cfg.Scenario, cfg.Nodes, cfg.Seed); err != nil {
		return nil, err
	}
	return s, nil
}

// load replaces the running cluster. The caller holds mu or owns s.
func (s *Session) load(name string, nodes int, seed uint64) error {
	sc, err := scenario.Get(name)
	if err != nil {
		return err
	}
	if nodes != 0 && (nodes < cluster.MinNodes || nodes > cluster.MaxNodes) {
		return fmt.Errorf("nodes must be %d-%d", cluster.MinNodes, cluster.MaxNodes)
	}
	sp := sc.Spec(nodes, seed)
	sp.Duration = 0 // live sessions run until stopped
	c, err := cluster.New(sp, nil)
	if err != nil {
		return err
	}
	s.name, s.spec, s.c, s.m = name, c.Spec(), c, check.Attach(c)
	s.clock, s.limited, s.seen = 0, false, 0
	s.buckets, s.terms, s.notable = nil, nil, nil
	s.version++
	return nil
}

// Advance moves simulated time forward by wall milliseconds at the
// session speed. It returns false when nothing changed.
func (s *Session) Advance(wallMS float64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paused || s.limited {
		return false
	}
	s.clock += wallMS * s.speed
	s.c.RunUntil(int64(s.clock))
	s.absorb()
	if len(s.c.Records()) >= s.limit {
		s.limited = true
	}
	return true
}

// absorb folds new records into the sparkline buckets and term history.
func (s *Session) absorb() {
	recs := s.c.Records()
	for _, r := range recs[s.seen:] {
		b := s.bucket(r.At)
		switch r.Kind {
		case trace.Deliver:
			b.Delivered++
		case trace.Drop:
			b.Dropped++
		case trace.Election:
			b.Elections++
			s.terms = append(s.terms, TermInfo{Term: r.Term, Leader: -1, At: r.At, Won: -1})
		case trace.Leader:
			found := false
			for i := len(s.terms) - 1; i >= 0; i-- {
				if s.terms[i].Term == r.Term {
					s.terms[i].Leader, s.terms[i].Won = r.Node, r.At
					found = true
					break
				}
			}
			if !found {
				s.terms = append(s.terms, TermInfo{Term: r.Term, Leader: r.Node, At: r.At, Won: r.At})
			}
		case trace.Commit:
			if r.Index > b.Commit {
				b.Commit = r.Index
			}
		}
		if !r.Heartbeat() && r.Kind != trace.Deliver {
			s.notable = append(s.notable, r)
		}
	}
	s.seen = len(recs)
	// Drop duplicate election entries for the same term (several
	// candidates may start the same term).
	if len(s.terms) > 1 {
		out := s.terms[:1]
		for _, t := range s.terms[1:] {
			if last := &out[len(out)-1]; last.Term == t.Term {
				if t.Leader >= 0 {
					*last = t
				}
				continue
			}
			out = append(out, t)
		}
		s.terms = out
	}
	if len(s.notable) > s.maxTrail {
		s.notable = s.notable[len(s.notable)-s.maxTrail:]
	}
}

func (s *Session) bucket(at int64) *Bucket {
	start := at / bucketMS * bucketMS
	if n := len(s.buckets); n > 0 && s.buckets[n-1].At == start {
		return &s.buckets[n-1]
	}
	var commit uint64
	if n := len(s.buckets); n > 0 {
		commit = s.buckets[n-1].Commit
	}
	s.buckets = append(s.buckets, Bucket{At: start, Commit: commit})
	if len(s.buckets) > maxBuckets {
		s.buckets = s.buckets[len(s.buckets)-maxBuckets:]
	}
	return &s.buckets[len(s.buckets)-1]
}

// Control is a dashboard command.
type Control struct {
	Action   string  `json:"action"`
	Node     int     `json:"node,omitempty"` // 1-based
	Groups   [][]int `json:"groups,omitempty"`
	Cmd      string  `json:"cmd,omitempty"`
	Rate     float64 `json:"rate,omitempty"`
	Speed    float64 `json:"speed,omitempty"`
	Scenario string  `json:"scenario,omitempty"`
	Nodes    int     `json:"nodes,omitempty"`
	Seed     uint64  `json:"seed,omitempty"`
}

// ErrBadControl marks a rejected dashboard command.
var ErrBadControl = errors.New("bad control")

// Apply executes a dashboard command.
func (s *Session) Apply(ctl Control) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch ctl.Action {
	case "pause":
		s.paused = true
		return nil
	case "resume":
		s.paused = false
		return nil
	case "speed":
		if ctl.Speed < 0.02 || ctl.Speed > 4 {
			return fmt.Errorf("%w: speed must be within 0.02-4", ErrBadControl)
		}
		s.speed = ctl.Speed
		return nil
	case "reset":
		return s.load(s.name, s.spec.Nodes, s.spec.Seed)
	case "scenario":
		name := ctl.Scenario
		if name == "" {
			name = s.name
		}
		if err := s.load(name, ctl.Nodes, ctl.Seed); err != nil {
			return fmt.Errorf("%w: %v", ErrBadControl, err)
		}
		s.paused = false
		return nil
	}
	var f cluster.Fault
	switch ctl.Action {
	case "kill":
		f = cluster.Fault{Action: cluster.Crash, Node: ctl.Node}
	case "revive":
		f = cluster.Fault{Action: cluster.Restart, Node: ctl.Node}
	case "kill-leader":
		f = cluster.Fault{Action: cluster.CrashLeader}
	case "isolate":
		f = cluster.Fault{Action: cluster.Isolate, Node: ctl.Node}
	case "isolate-leader":
		f = cluster.Fault{Action: cluster.IsolateLeader}
	case "split":
		f = cluster.Fault{Action: cluster.SplitLeader}
	case "partition":
		f = cluster.Fault{Action: cluster.Partition, Groups: ctl.Groups}
	case "heal":
		f = cluster.Fault{Action: cluster.Heal}
	case "propose":
		if len(ctl.Cmd) > 40 {
			return fmt.Errorf("%w: command longer than 40 characters", ErrBadControl)
		}
		f = cluster.Fault{Action: cluster.Propose, Node: ctl.Node, Cmd: ctl.Cmd}
	case "droprate":
		f = cluster.Fault{Action: cluster.DropRate, Rate: ctl.Rate}
	default:
		return fmt.Errorf("%w: unknown action %q", ErrBadControl, ctl.Action)
	}
	if s.limited {
		return fmt.Errorf("%w: session limit reached, reset first", ErrBadControl)
	}
	if err := s.c.Intervene(f); err != nil {
		return fmt.Errorf("%w: %v", ErrBadControl, err)
	}
	s.absorb()
	return nil
}

// trimLogs keeps the last n entries of every log in a snapshot.
func trimLogs(snap cluster.Snapshot, n int) cluster.Snapshot {
	nodes := make([]cluster.NodeState, len(snap.Nodes))
	copy(nodes, snap.Nodes)
	for i := range nodes {
		if l := nodes[i].Log; len(l) > n {
			nodes[i].Log = l[len(l)-n:]
		}
	}
	snap.Nodes = nodes
	return snap
}

// Frame is what the event stream sends on every tick.
type Frame struct {
	Version  int              `json:"version"`
	Clock    float64          `json:"clock"`
	Speed    float64          `json:"speed"`
	Paused   bool             `json:"paused"`
	Limited  bool             `json:"limited"`
	Safe     bool             `json:"safe"`
	Stats    cluster.Stats    `json:"stats"`
	Snapshot cluster.Snapshot `json:"snapshot"`
	Recent   []trace.Record   `json:"recent"`
	Buckets  []Bucket         `json:"buckets"`
	Terms    []TermInfo       `json:"terms"`
	KV       []KV             `json:"kv"`
}

// Frame returns the live state for streaming.
func (s *Session) Frame() Frame {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.c.Snapshot()
	recent := append([]trace.Record{}, s.notable...)
	if len(recent) > 14 {
		recent = recent[len(recent)-14:]
	}
	return Frame{
		Version: s.version, Clock: s.clock, Speed: s.speed, Paused: s.paused, Limited: s.limited,
		Safe: s.m.OK(), Stats: s.c.Stats(), Snapshot: trimLogs(snap, 40), KV: kvState(snap),
		Recent: recent, Buckets: append([]Bucket{}, s.buckets...), Terms: append([]TermInfo{}, s.terms...),
	}
}

// State is the full dashboard state.
type State struct {
	Frame
	Scenario      string                 `json:"scenario"`
	Spec          cluster.Spec           `json:"spec"`
	Scenarios     []scenario.Scenario    `json:"scenarios"`
	Safety        []check.Result         `json:"safety"`
	Violations    []check.Violation      `json:"violations"`
	Counts        map[trace.Kind]int     `json:"counts"`
	Interventions []cluster.Intervention `json:"interventions"`
	Limit         int                    `json:"limit"`
}

// State returns everything the dashboard needs on load.
func (s *Session) State() State {
	f := s.Frame()
	s.mu.Lock()
	defer s.mu.Unlock()
	return State{
		Frame: f, Scenario: s.name, Spec: s.spec, Scenarios: scenario.List(),
		Safety: s.m.Results(), Violations: s.m.Violations(), Counts: trace.Count(s.c.Records()),
		Interventions: s.c.Interventions(), Limit: s.limit,
	}
}

// Records returns filtered records, newest first, with the total that
// matched.
func (s *Session) Records(f trace.Filter, offset, limit int) ([]trace.Record, int) {
	s.mu.Lock()
	all := s.c.Records()
	matched := []trace.Record{}
	for i := len(all) - 1; i >= 0; i-- {
		if f.Keep(all[i]) {
			matched = append(matched, all[i])
		}
	}
	s.mu.Unlock()
	total := len(matched)
	if offset > total {
		offset = total
	}
	end := min(offset+limit, total)
	return matched[offset:end], total
}

// ReplayFrame rebuilds the state right after record seq.
func (s *Session) ReplayFrame(seq int) (cluster.Snapshot, trace.Record, error) {
	s.mu.Lock()
	spec, ivs, n := s.spec, s.c.Interventions(), len(s.c.Records())
	s.mu.Unlock()
	if seq < 0 || seq >= n {
		return cluster.Snapshot{}, trace.Record{}, fmt.Errorf("%w: event %d out of range 0-%d", ErrBadControl, seq, n-1)
	}
	snap, rec, err := cluster.Frame(spec, ivs, seq)
	return trimLogs(snap, 40), rec, err
}

// Export returns a replayable trace of the session so far.
func (s *Session) Export() cluster.Export {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c.Export()
}

// KV is one key of the replicated key-value store.
type KV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Index uint64 `json:"index"` // log index of the last write
}

// kvState applies the committed "set k=v" commands of the server with the
// highest commit index, which is what every server's state machine
// converges to.
func kvState(snap cluster.Snapshot) []KV {
	best := -1
	for i, n := range snap.Nodes {
		if n.Alive && (best < 0 || n.Commit > snap.Nodes[best].Commit) {
			best = i
		}
	}
	out := []KV{}
	if best < 0 {
		return out
	}
	n := snap.Nodes[best]
	pos := map[string]int{}
	for _, e := range n.Log {
		if e.Index > n.Commit {
			break
		}
		k, v, ok := strings.Cut(strings.TrimPrefix(e.Cmd, "set "), "=")
		if !ok || !strings.HasPrefix(e.Cmd, "set ") {
			continue
		}
		if i, seen := pos[k]; seen {
			out[i] = KV{Key: k, Value: v, Index: e.Index}
			continue
		}
		pos[k] = len(out)
		out = append(out, KV{Key: k, Value: v, Index: e.Index})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
