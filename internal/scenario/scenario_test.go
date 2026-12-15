package scenario

import (
	"strings"
	"testing"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/trace"
)

func runScenario(t *testing.T, s Scenario, nodes int, seed uint64) (*cluster.Cluster, *check.Monitor) {
	t.Helper()
	c, err := cluster.New(s.Spec(nodes, seed), nil)
	if err != nil {
		t.Fatalf("%s: %v", s.Name, err)
	}
	m := check.Attach(c)
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	return c, m
}

func TestEveryScenarioIsSafe(t *testing.T) {
	for _, s := range List() {
		for _, n := range []int{3, 5, 7} {
			for seed := uint64(1); seed <= 8; seed++ {
				_, m := runScenario(t, s, n, seed)
				if !m.OK() {
					t.Fatalf("%s n=%d seed=%d: %+v", s.Name, n, seed, m.Violations())
				}
			}
		}
	}
}

func TestScenariosShowTheirStory(t *testing.T) {
	get := func(name string) Scenario {
		s, err := Get(name)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	c, _ := runScenario(t, get("election"), 0, 1)
	if trace.Count(c.Records())[trace.Leader] == 0 {
		t.Error("election: no leader")
	}

	_, m := runScenario(t, get("replication"), 0, 1)
	if len(m.Committed()) < 15 {
		t.Errorf("replication: %d committed", len(m.Committed()))
	}

	c, _ = runScenario(t, get("leader-crash"), 0, 1)
	k := trace.Count(c.Records())
	if k[trace.Crash] != 1 || k[trace.Restart] != 1 || k[trace.Leader] < 2 {
		t.Errorf("leader-crash: %v", k)
	}

	c, _ = runScenario(t, get("partition"), 0, 1)
	k = trace.Count(c.Records())
	if k[trace.Partition] != 1 || k[trace.Heal] != 1 || k[trace.Truncate] == 0 {
		t.Errorf("partition: %v", k)
	}

	c, _ = runScenario(t, get("quorum-loss"), 0, 1)
	if trace.Count(c.Records())[trace.Reject] == 0 {
		t.Error("quorum-loss: no rejected proposals")
	}
	for _, r := range c.Records() {
		if r.Kind == trace.Commit && r.At > 2100 && r.At < 5000 {
			t.Fatalf("quorum-loss: commit without a majority: %v", r)
		}
	}

	c, _ = runScenario(t, get("flaky-network"), 0, 1)
	if trace.Count(c.Records())[trace.Drop] < 50 {
		t.Error("flaky-network: too few drops")
	}

	c, _ = runScenario(t, get("rolling-restart"), 7, 1)
	if trace.Count(c.Records())[trace.Restart] != 7 {
		t.Error("rolling-restart: not every server restarted")
	}
}

func TestGetAndNames(t *testing.T) {
	if _, err := Get("nope"); err == nil || !strings.Contains(err.Error(), "election") {
		t.Fatalf("%v", err)
	}
	names := Names()
	if len(names) != len(List()) || names[0] > names[1] {
		t.Fatalf("%v", names)
	}
	for _, s := range List() {
		if s.Title == "" || s.Summary == "" || s.Watch == "" {
			t.Errorf("%s lacks text", s.Name)
		}
		sp := s.Spec(0, 3)
		if sp.Name != s.Name || sp.Nodes != s.Nodes || sp.Seed != 3 || sp.Duration == 0 {
			t.Errorf("%s spec %+v", s.Name, sp)
		}
	}
}

func TestLoad(t *testing.T) {
	sp, err := Load(strings.NewReader(`{"name":"mine","nodes":3,"duration_ms":2000,"faults":[{"at_ms":500,"action":"crash","node":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if sp.Name != "mine" || sp.Heartbeat != 50 || len(sp.Faults) != 1 {
		t.Fatalf("%+v", sp)
	}
	for _, bad := range []string{`{"nodes":3,"typo":1}`, `{"nodes":12}`, `nope`} {
		if _, err := Load(strings.NewReader(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
