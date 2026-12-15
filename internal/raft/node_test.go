package raft

import (
	"testing"
)

// net delivers messages in FIFO order between nodes that are up and on the
// same side of a split. It is just enough to exercise the rules.
type net struct {
	nodes []*Node
	down  map[int]bool
	side  map[int]int
	queue []Message
	notes []Note
}

func newNet(n int) *net {
	t := &net{down: map[int]bool{}, side: map[int]int{}}
	for i := 0; i < n; i++ {
		t.nodes = append(t.nodes, New(i, n))
	}
	return t
}

func (t *net) take(o Output) {
	t.queue = append(t.queue, o.Msgs...)
	t.notes = append(t.notes, o.Notes...)
}

func (t *net) run() {
	for steps := 0; len(t.queue) > 0; steps++ {
		if steps > 10000 {
			panic("message storm")
		}
		m := t.queue[0]
		t.queue = t.queue[1:]
		if t.down[m.To] || t.down[m.From] || t.side[m.To] != t.side[m.From] {
			continue
		}
		t.take(t.nodes[m.To].Step(m))
	}
}

func (t *net) elect(id int) {
	t.take(t.nodes[id].ElectionTimeout())
	t.run()
}

func (t *net) beat(id int) {
	t.take(t.nodes[id].HeartbeatTimeout())
	t.run()
}

func (t *net) propose(id int, cmd string) uint64 {
	idx, ok, out := t.nodes[id].Propose(cmd)
	if !ok {
		return 0
	}
	t.take(out)
	t.run()
	return idx
}

func TestElectionWinsWithMajority(t *testing.T) {
	c := newNet(5)
	c.elect(2)
	n := c.nodes[2]
	if n.Role != Leader || n.Term != 1 {
		t.Fatalf("S3 role=%v term=%d", n.Role, n.Term)
	}
	for i, o := range c.nodes {
		if o.Term != 1 {
			t.Errorf("S%d term %d", i+1, o.Term)
		}
		if i != 2 && (o.Role != Follower || o.LeaderID != 2) {
			t.Errorf("S%d role=%v leader=%d", i+1, o.Role, o.LeaderID)
		}
	}
	// The noop entry of the new term commits everywhere after a heartbeat.
	c.beat(2)
	for i, o := range c.nodes {
		if o.Commit != 1 {
			t.Errorf("S%d commit=%d, want 1", i+1, o.Commit)
		}
	}
}

func TestElectionFailsWithoutMajority(t *testing.T) {
	c := newNet(5)
	c.down[0], c.down[1], c.down[3] = true, true, true
	c.elect(2)
	if c.nodes[2].Role != Candidate || c.nodes[2].Votes() != 2 {
		t.Fatalf("role=%v votes=%d", c.nodes[2].Role, c.nodes[2].Votes())
	}
}

func TestOneVotePerTerm(t *testing.T) {
	a, b := New(0, 3), New(1, 3)
	voter := New(2, 3)
	oa, ob := a.ElectionTimeout(), b.ElectionTimeout()
	r1 := voter.Step(oa.Msgs[1]) // a asks voter
	r2 := voter.Step(ob.Msgs[1]) // b asks voter in the same term
	if !r1.Msgs[0].Granted || r2.Msgs[0].Granted {
		t.Fatalf("grants: %v %v", r1.Msgs[0].Granted, r2.Msgs[0].Granted)
	}
	// A retry from the same candidate is granted again.
	if r := voter.Step(oa.Msgs[1]); !r.Msgs[0].Granted {
		t.Fatal("repeat request from the chosen candidate refused")
	}
}

func TestVoteRefusedToStaleLog(t *testing.T) {
	voter := New(1, 3)
	voter.Term = 2
	voter.Log.Append(Entry{Term: 2, Index: 1})
	req := Message{Kind: VoteRequest, From: 0, To: 1, Term: 3, LastIndex: 5, LastTerm: 1}
	if out := voter.Step(req); out.Msgs[0].Granted {
		t.Fatal("vote granted to a candidate with an older last term")
	}
	if voter.Term != 3 {
		t.Fatalf("voter must adopt the higher term, has %d", voter.Term)
	}
}

func TestReplicationAndCommit(t *testing.T) {
	c := newNet(3)
	c.elect(0)
	idx := c.propose(0, "set a=1")
	if idx != 2 {
		t.Fatalf("index = %d", idx)
	}
	if c.nodes[0].Commit != 2 {
		t.Fatalf("leader commit = %d", c.nodes[0].Commit)
	}
	c.beat(0)
	for i, n := range c.nodes {
		if n.Commit != 2 || n.Log.LastIndex() != 2 {
			t.Errorf("S%d commit=%d last=%d", i+1, n.Commit, n.Log.LastIndex())
		}
		if e, _ := n.Log.At(2); e.Cmd != "set a=1" {
			t.Errorf("S%d entry 2 = %q", i+1, e.Cmd)
		}
	}
	if _, ok, _ := c.nodes[1].Propose("x"); ok {
		t.Fatal("a follower accepted a proposal")
	}
}

func TestLaggingFollowerCatchesUp(t *testing.T) {
	c := newNet(3)
	c.elect(0)
	c.down[2] = true
	for i := 0; i < 5; i++ {
		c.propose(0, "x")
	}
	if c.nodes[0].Commit != 6 {
		t.Fatalf("commit with two of three = %d", c.nodes[0].Commit)
	}
	c.down[2] = false
	c.beat(0)
	c.beat(0)
	if c.nodes[2].Log.LastIndex() != 6 || c.nodes[2].Commit != 6 {
		t.Fatalf("S3 last=%d commit=%d", c.nodes[2].Log.LastIndex(), c.nodes[2].Commit)
	}
}

func TestConflictingEntriesAreReplaced(t *testing.T) {
	c := newNet(5)
	c.elect(0)
	c.beat(0)
	// S1 is cut off with S2 and keeps accepting writes it cannot commit.
	c.side[0], c.side[1] = 1, 1
	c.propose(0, "lost-1")
	c.propose(0, "lost-2")
	if c.nodes[0].Commit != 1 {
		t.Fatalf("minority leader committed: %d", c.nodes[0].Commit)
	}
	// The majority elects S3, which commits its own entries.
	c.elect(2)
	if c.nodes[2].Role != Leader {
		t.Fatal("majority side did not elect S3")
	}
	c.propose(2, "kept")
	// Heal: the old leader steps down and its uncommitted tail is replaced.
	c.side = map[int]int{}
	c.beat(2)
	c.beat(2)
	c.beat(2)
	if c.nodes[0].Role != Follower {
		t.Fatal("old leader did not step down")
	}
	want := c.nodes[2].Log.Entries()
	for i, n := range c.nodes {
		got := n.Log.Entries()
		if len(got) != len(want) {
			t.Fatalf("S%d log length %d, want %d", i+1, len(got), len(want))
		}
		for j := range got {
			if got[j] != want[j] {
				t.Fatalf("S%d entry %d = %+v, want %+v", i+1, j+1, got[j], want[j])
			}
		}
	}
	truncated := false
	for _, n := range c.notes {
		if n.Kind == "truncate" {
			truncated = true
		}
	}
	if !truncated {
		t.Fatal("no truncate note recorded")
	}
}

func TestStaleLeaderStepsDown(t *testing.T) {
	n := New(0, 3)
	n.ElectionTimeout()
	n.Step(Message{Kind: VoteReply, From: 1, To: 0, Term: 1, Granted: true})
	if n.Role != Leader {
		t.Fatal("not leader")
	}
	out := n.Step(Message{Kind: AppendRequest, From: 2, To: 0, Term: 4})
	if n.Role != Follower || n.Term != 4 || n.LeaderID != 2 {
		t.Fatalf("role=%v term=%d leader=%d", n.Role, n.Term, n.LeaderID)
	}
	if len(out.Notes) == 0 || out.Notes[0].Kind != "follower" {
		t.Fatalf("notes = %+v", out.Notes)
	}
}

func TestOldTermEntriesCommitOnlyThroughCurrentTerm(t *testing.T) {
	// Figure 8: a leader never counts replicas of an older-term entry.
	n := New(0, 3)
	n.Term = 2
	n.Log.Append(Entry{Term: 1, Index: 1})
	n.ElectionTimeout() // term 3
	n.Step(Message{Kind: VoteReply, From: 1, To: 0, Term: 3, Granted: true})
	if n.Role != Leader {
		t.Fatal("not leader")
	}
	n.Step(Message{Kind: AppendReply, From: 1, To: 0, Term: 3, Success: true, Match: 1})
	if n.Commit != 0 {
		t.Fatalf("entry from term 1 committed directly: commit=%d", n.Commit)
	}
	n.Step(Message{Kind: AppendReply, From: 1, To: 0, Term: 3, Success: true, Match: 2})
	if n.Commit != 2 {
		t.Fatalf("noop of term 3 should commit 1..2, commit=%d", n.Commit)
	}
}

func TestRestartKeepsPersistentState(t *testing.T) {
	c := newNet(3)
	c.elect(1)
	c.propose(1, "x")
	n := c.nodes[1]
	term, last := n.Term, n.Log.LastIndex()
	out := n.Restart()
	if !out.ResetElection || n.Role != Follower || n.Commit != 0 || n.LeaderID != None {
		t.Fatalf("volatile state survived: %+v", n)
	}
	if n.Term != term || n.Log.LastIndex() != last || n.VotedFor != 1 {
		t.Fatal("persistent state lost")
	}
	if n.MatchIndex(0) != 0 {
		t.Fatal("match index on a follower")
	}
}

func TestSingleNodeLeadsAlone(t *testing.T) {
	n := New(0, 1)
	out := n.ElectionTimeout()
	if n.Role != Leader || n.Commit != 1 || len(out.Msgs) != 0 {
		t.Fatalf("role=%v commit=%d msgs=%d", n.Role, n.Commit, len(out.Msgs))
	}
}
