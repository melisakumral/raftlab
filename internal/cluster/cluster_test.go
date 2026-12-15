package cluster

import (
	"bytes"
	"strings"
	"testing"

	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/trace"
)

func mustNew(t *testing.T, sp Spec, ivs ...Intervention) *Cluster {
	t.Helper()
	c, err := New(sp, ivs)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func leaders(c *Cluster) []trace.Record {
	f := trace.All()
	f.Kinds = []trace.Kind{trace.Leader}
	return trace.Select(c.Records(), f)
}

func TestSpecDefaultsAndValidation(t *testing.T) {
	sp := Spec{}.WithDefaults()
	if sp.Nodes != 5 || sp.ElectionMin != 150 || sp.ElectionMax != 300 || sp.Heartbeat != 50 || sp.Name != "custom" {
		t.Fatalf("defaults: %+v", sp)
	}
	if err := sp.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := []Spec{
		{Nodes: 2}, {Nodes: 8}, {Heartbeat: 200}, {ElectionMin: 300, ElectionMax: 200},
		{DropRate: 0.95}, {Duration: -1}, {LatencyMin: 20, LatencyMax: 10}, {ClientEvery: -5},
		{Faults: []Fault{{Action: "explode"}}},
		{Faults: []Fault{{Action: Crash}}},
		{Faults: []Fault{{Action: Crash, Node: 9}}},
		{Faults: []Fault{{Action: Partition, Groups: [][]int{{1, 2}}}}},
		{Faults: []Fault{{Action: Partition, Groups: [][]int{{1, 2}, {2, 3}}}}},
		{Faults: []Fault{{Action: Partition, Groups: [][]int{{1}, {6}}}}},
		{Faults: []Fault{{Action: DropRate, Rate: 2}}},
		{Faults: []Fault{{At: -1, Action: Heal}}},
	}
	for i, b := range bad {
		if err := b.WithDefaults().Validate(); err == nil {
			t.Errorf("case %d accepted: %+v", i, b)
		}
	}
	if _, err := New(Spec{Nodes: 1}, nil); err == nil {
		t.Fatal("New accepted one node")
	}
	if _, err := New(Spec{}, []Intervention{{Fault: Fault{Action: Crash}}}); err == nil {
		t.Fatal("New accepted a bad intervention")
	}
}

func TestElectsOneLeader(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 5, Seed: 7, Duration: 2000})
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	ls := leaders(c)
	if len(ls) == 0 {
		t.Fatal("no leader elected in 2 s")
	}
	id := c.Leader()
	if id < 0 {
		t.Fatal("no leader at the end")
	}
	for i := 0; i < c.Size(); i++ {
		n := c.Node(i)
		if n.Term != c.Node(id).Term {
			t.Errorf("S%d term %d, leader term %d", i+1, n.Term, c.Node(id).Term)
		}
		if n.Commit < 1 {
			t.Errorf("S%d never committed the leader's noop", i+1)
		}
	}
	if c.Now() > 2000 || c.Steps() == 0 {
		t.Fatalf("now=%d steps=%d", c.Now(), c.Steps())
	}
	if err := (&Cluster{}).Run(); err == nil {
		t.Fatal("Run without a duration")
	}
}

func TestSameSeedSameHistory(t *testing.T) {
	sp := Spec{Nodes: 5, Seed: 11, Duration: 4000, ClientEvery: 200, DropRate: 0.1}
	a, b := mustNew(t, sp), mustNew(t, sp)
	_ = a.Run()
	_ = b.Run()
	if trace.Digest(a.Records()) != trace.Digest(b.Records()) {
		t.Fatal("same seed produced different histories")
	}
	sp.Seed = 12
	d := mustNew(t, sp)
	_ = d.Run()
	if trace.Digest(a.Records()) == trace.Digest(d.Records()) {
		t.Fatal("different seeds produced identical histories")
	}
}

func TestClientEntriesCommitEverywhere(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 3, Seed: 3, Duration: 3000, ClientEvery: 200})
	_ = c.Run()
	st := c.Stats()
	if st.Proposed < 10 {
		t.Fatalf("proposed only %d", st.Proposed)
	}
	id := c.Leader()
	commit := c.Node(id).Commit
	if commit < uint64(st.Proposed) {
		t.Fatalf("leader commit %d below proposals %d", commit, st.Proposed)
	}
	want := c.Node(id).Log.Entries()[:commit-1]
	for i := 0; i < c.Size(); i++ {
		got := c.Node(i).Log.Entries()
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("S%d entry %d differs", i+1, j+1)
			}
		}
	}
}

func TestCrashLeaderElectsAnother(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 5, Seed: 5, Duration: 5000, ClientEvery: 300,
		Faults: []Fault{{At: 2000, Action: CrashLeader}}})
	c.RunUntil(1999)
	first := c.Leader()
	if first < 0 {
		t.Fatal("no leader before the crash")
	}
	_ = c.Run()
	if c.Alive(first) {
		t.Fatal("leader not crashed")
	}
	second := c.Leader()
	if second < 0 || second == first || c.Node(second).Term <= c.Node(first).Term {
		t.Fatalf("first=%d second=%d", first, second)
	}
	kinds := trace.Count(c.Records())
	if kinds[trace.Crash] != 1 {
		t.Fatalf("crash records: %d", kinds[trace.Crash])
	}
	if kinds[trace.Drop] == 0 {
		t.Fatal("messages to the crashed server were not dropped")
	}
}

func TestRestartCatchesUp(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 3, Seed: 9, Duration: 5000, ClientEvery: 200,
		Faults: []Fault{{At: 1000, Action: Crash, Node: 3}, {At: 3000, Action: Restart, Node: 3}}})
	c.RunUntil(2999)
	behind := c.Node(2).Log.LastIndex()
	_ = c.Run()
	ld := c.Node(c.Leader())
	if c.Node(2).Log.LastIndex() <= behind || c.Node(2).Log.LastIndex() < ld.Commit {
		t.Fatalf("S3 log %d (was %d), leader commit %d", c.Node(2).Log.LastIndex(), behind, ld.Commit)
	}
	if trace.Count(c.Records())[trace.Restart] != 1 {
		t.Fatal("restart not recorded")
	}
}

func TestPartitionMinorityCannotCommit(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 5, Seed: 2, Duration: 8000, ClientEvery: 400, Faults: []Fault{
		{At: 2000, Action: SplitLeader},
		{At: 2500, Action: ProposeStale, Cmd: "stale-write"},
		{At: 5000, Action: Heal},
	}})
	c.RunUntil(2001)
	old := c.Leader()
	if !c.Partitioned() || len(c.Groups()) != 2 {
		t.Fatalf("groups %v", c.Groups())
	}
	c.RunUntil(4900)
	if c.Leader() == old {
		t.Fatal("majority side did not elect a new leader")
	}
	if c.Node(old).Role != raft.Leader {
		t.Fatal("old leader should still believe it leads")
	}
	staleCommit := c.Node(old).Commit
	_ = c.Run()
	if c.Partitioned() {
		t.Fatal("not healed")
	}
	for _, e := range c.Node(c.Leader()).Log.Entries() {
		if e.Cmd == "stale-write" {
			t.Fatal("a write accepted by the deposed leader survived")
		}
	}
	if trace.Count(c.Records())[trace.Truncate] == 0 {
		t.Fatal("expected the stale tail to be truncated")
	}
	if c.Node(old).Commit < staleCommit {
		t.Fatal("commit went backwards")
	}
}

func TestDropRateFault(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 3, Seed: 4, Duration: 1500, Faults: []Fault{{At: 500, Action: DropRate, Rate: 0.5}}})
	_ = c.Run()
	if c.Snapshot().DropRate != 0.5 || trace.Count(c.Records())[trace.Network] != 1 {
		t.Fatal("drop rate not applied")
	}
}

func TestInterventionReplaysExactly(t *testing.T) {
	sp := Spec{Nodes: 5, Seed: 21, ClientEvery: 250}
	live := mustNew(t, sp)
	live.RunUntil(1200)
	if err := live.Intervene(Fault{Action: CrashLeader}); err != nil {
		t.Fatal(err)
	}
	live.RunUntil(2500)
	if err := live.Intervene(Fault{Action: Isolate, Node: 2}); err != nil {
		t.Fatal(err)
	}
	live.RunUntil(3500)
	_ = live.Intervene(Fault{Action: Heal})
	_ = live.Intervene(Fault{Action: Restart})
	live.RunUntil(5000)
	if err := live.Intervene(Fault{Action: Crash}); err == nil {
		t.Fatal("crash without a node accepted")
	}

	e := live.Export()
	var buf bytes.Buffer
	if err := WriteExport(&buf, e); err != nil {
		t.Fatal(err)
	}
	back, err := ReadExport(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Interventions) != 4 {
		t.Fatalf("interventions: %d", len(back.Interventions))
	}
	re, err := Verify(back)
	if err != nil {
		t.Fatal(err)
	}
	if re.Steps() != live.Steps() || len(re.Records()) != len(live.Records()) {
		t.Fatalf("replay steps %d/%d records %d/%d", re.Steps(), live.Steps(), len(re.Records()), len(live.Records()))
	}

	back.Events[3].Detail = "edited"
	if _, err := Verify(back); err == nil {
		t.Fatal("edited events passed verification")
	}
	back.Events[3].Detail = e.Events[3].Detail
	back.Spec.Seed++
	if _, err := Verify(back); err == nil || !strings.Contains(err.Error(), "diverged") {
		t.Fatalf("changed seed: %v", err)
	}
}

func TestReadExportRejectsOtherFormats(t *testing.T) {
	if _, err := ReadExport(strings.NewReader(`{"format":"other"}`)); err == nil {
		t.Fatal("wrong format accepted")
	}
	if _, err := ReadExport(strings.NewReader(`{`)); err == nil {
		t.Fatal("broken json accepted")
	}
	if _, err := ReadExport(strings.NewReader(`{"format":"raftlab-trace/1","steps":-2}`)); err == nil {
		t.Fatal("negative steps accepted")
	}
}

func TestFrameMatchesLiveState(t *testing.T) {
	sp := Spec{Nodes: 3, Seed: 8, Duration: 2000, ClientEvery: 300}
	c := mustNew(t, sp)
	c.RunRecords(120)
	snap, rec, err := Frame(sp, nil, 119)
	if err != nil {
		t.Fatal(err)
	}
	live := c.Snapshot()
	if rec.Seq != 119 || snap.Step != live.Step || snap.Term != live.Term || snap.Commit != live.Commit {
		t.Fatalf("frame %+v vs live %+v", snap, live)
	}
	if _, _, err := Frame(sp, nil, 1<<30); err == nil {
		t.Fatal("frame past the end")
	}
}

func TestSnapshotShowsFlightsAndRoles(t *testing.T) {
	c := mustNew(t, Spec{Nodes: 5, Seed: 1, Duration: 3000, Faults: []Fault{{At: 1000, Action: Crash, Node: 1}}})
	c.RunUntil(1500)
	s := c.Snapshot()
	if len(s.Nodes) != 5 || s.Nodes[0].Role != "down" || s.Nodes[0].Alive {
		t.Fatalf("S1: %+v", s.Nodes[0])
	}
	if s.Leader < 0 || s.Nodes[s.Leader].Role != "leader" || len(s.Nodes[s.Leader].Match) != 5 {
		t.Fatalf("leader: %+v", s)
	}
	c.RunUntil(c.Now() + 60) // a heartbeat round is on the wire
	s = c.Snapshot()
	for _, f := range s.Flights {
		if f.Due < f.Sent || f.From == f.To {
			t.Fatalf("bad flight %+v", f)
		}
	}
	for i := 1; i < len(s.Flights); i++ {
		if s.Flights[i].ID < s.Flights[i-1].ID {
			t.Fatal("flights not ordered")
		}
	}
}
