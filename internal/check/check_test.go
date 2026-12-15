package check

import (
	"strings"
	"testing"

	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/raft"
)

func run(t *testing.T, sp cluster.Spec) (*cluster.Cluster, *Monitor) {
	t.Helper()
	c, err := cluster.New(sp, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := Attach(c)
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	return c, m
}

func TestSafetyHoldsUnderFaults(t *testing.T) {
	faults := []cluster.Fault{
		{At: 800, Action: cluster.DropRate, Rate: 0.2},
		{At: 1500, Action: cluster.CrashLeader},
		{At: 2200, Action: cluster.SplitLeader},
		{At: 2600, Action: cluster.ProposeStale},
		{At: 3500, Action: cluster.Heal},
		{At: 3600, Action: cluster.Restart},
		{At: 4200, Action: cluster.IsolateLeader},
		{At: 5000, Action: cluster.Heal},
		{At: 5000, Action: cluster.DropRate, Rate: 0},
	}
	for _, n := range []int{3, 4, 5, 7} {
		for seed := uint64(1); seed <= 12; seed++ {
			_, m := run(t, cluster.Spec{Nodes: n, Seed: seed, Duration: 7000, ClientEvery: 150, Faults: faults})
			if !m.OK() {
				t.Fatalf("n=%d seed=%d: %+v", n, seed, m.Violations())
			}
			if len(m.Committed()) < 5 {
				t.Errorf("n=%d seed=%d: only %d entries committed", n, seed, len(m.Committed()))
			}
		}
	}
}

func TestResultsListEveryProperty(t *testing.T) {
	_, m := run(t, cluster.Spec{Nodes: 3, Seed: 1, Duration: 1000})
	rs := m.Results()
	if len(rs) != len(Properties) {
		t.Fatalf("%d results", len(rs))
	}
	for _, r := range rs {
		if !r.OK || r.Checks == 0 || r.Description == "" || r.Description == string(r.Property) {
			t.Errorf("%+v", r)
		}
	}
	if len(m.Leaders()) == 0 {
		t.Fatal("no leader recorded")
	}
}

// The monitor must catch real breaches. These tests corrupt a running
// cluster's state directly.

func TestDetectsTwoLeadersInATerm(t *testing.T) {
	c, err := cluster.New(cluster.Spec{Nodes: 3, Seed: 1, Duration: 1000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := Attach(c)
	c.RunUntil(900)
	ld := c.Leader()
	other := c.Node((ld + 1) % 3)
	other.Role, other.Term = raft.Leader, c.Node(ld).Term
	m.Check()
	if m.OK() || m.Results()[0].OK || !strings.Contains(m.Results()[0].First, "two leaders") {
		t.Fatalf("%+v", m.Results()[0])
	}
}

func TestDetectsLogMismatchAndLostCommit(t *testing.T) {
	c, err := cluster.New(cluster.Spec{Nodes: 3, Seed: 2, Duration: 2000, ClientEvery: 100}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := Attach(c)
	c.RunUntil(1500)
	if len(m.Committed()) < 3 {
		t.Fatal("not enough commits to corrupt")
	}
	// Rewrite entry 2 on two servers while keeping later terms equal:
	// log matching and the commit record both break.
	ld := c.Leader()
	for _, id := range []int{ld, (ld + 1) % 3} {
		n := c.Node(id)
		es := n.Log.Entries()
		es[1].Cmd = "forged"
		n.Log.TruncateFrom(1)
		n.Log.Append(es...)
	}
	m.Check()
	bad := map[Property]bool{}
	for _, v := range m.Violations() {
		bad[v.Property] = true
	}
	for _, p := range []Property{LogMatching, StateMachine, LeaderComplete, CommitMonotonic} {
		if !bad[p] {
			t.Errorf("%s not detected; got %+v", p, m.Violations())
		}
	}
}

func TestDetectsCommitPastLogEnd(t *testing.T) {
	c, _ := cluster.New(cluster.Spec{Nodes: 3, Seed: 3, Duration: 1000}, nil)
	m := Attach(c)
	c.RunUntil(800)
	c.Node(0).Commit = 99
	m.Check()
	if m.OK() {
		t.Fatal("commit past the log end not detected")
	}
}

func TestViolationsAreCapped(t *testing.T) {
	c, _ := cluster.New(cluster.Spec{Nodes: 3, Seed: 3, Duration: 1000}, nil)
	m := Attach(c)
	c.RunUntil(800)
	ld := c.Leader()
	o := c.Node((ld + 1) % 3)
	o.Role, o.Term = raft.Leader, c.Node(ld).Term
	for i := 0; i < 50; i++ {
		m.Check()
	}
	if len(m.Violations()) > maxKept || m.Results()[0].Violations != 50 {
		t.Fatalf("kept %d, counted %d", len(m.Violations()), m.Results()[0].Violations)
	}
}

func TestAttachChainsHooks(t *testing.T) {
	c, _ := cluster.New(cluster.Spec{Nodes: 3, Seed: 3, Duration: 500}, nil)
	calls := 0
	c.OnStep = func() { calls++ }
	m := Attach(c)
	_ = c.Run()
	if calls == 0 || m.Results()[0].Checks != calls {
		t.Fatalf("hook calls %d, checks %d", calls, m.Results()[0].Checks)
	}
}
