package raft

import "fmt"

// Role is a server's current role.
type Role int

// Roles.
const (
	Follower Role = iota
	Candidate
	Leader
)

// String returns the role name.
func (r Role) String() string {
	switch r {
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "follower"
}

// None marks "no server" for VotedFor and LeaderID.
const None = -1

// NoopCmd is the entry a new leader appends so that it can commit entries
// from earlier terms (Raft section 5.4.2).
const NoopCmd = "noop"

// Note describes something worth recording that happened inside a node.
type Note struct {
	Kind   string // election, leader, follower, vote, commit, truncate, accept
	Term   uint64
	Index  uint64
	Peer   int
	Detail string
}

// Output is what a node asks its environment to do after an input.
type Output struct {
	Msgs          []Message
	ResetElection bool // (re)arm the randomized election timer
	Heartbeat     bool // arm the heartbeat timer (leaders only)
	Notes         []Note
}

func (o *Output) note(n Note) { o.Notes = append(o.Notes, n) }

// Node is the Raft state of one server.
type Node struct {
	ID int
	n  int // cluster size; servers are 0..n-1

	// Persistent state, kept across crashes.
	Term     uint64
	VotedFor int
	Log      Log

	// Volatile state, lost on a crash.
	Role     Role
	LeaderID int
	Commit   uint64

	votes []bool   // candidate: who granted a vote this term
	next  []uint64 // leader: next index to send to each server
	match []uint64 // leader: highest index known replicated on each server
}

// New returns a follower with an empty log in a cluster of n servers.
func New(id, n int) *Node {
	return &Node{ID: id, n: n, VotedFor: None, LeaderID: None}
}

// Size returns the cluster size.
func (r *Node) Size() int { return r.n }

func (r *Node) quorum() int { return r.n/2 + 1 }

// Votes returns how many votes a candidate holds in its current term.
func (r *Node) Votes() int {
	c := 0
	for _, v := range r.votes {
		if v {
			c++
		}
	}
	return c
}

// MatchIndex returns the leader's view of peer's replicated index, or 0
// when the node is not a leader.
func (r *Node) MatchIndex(peer int) uint64 {
	if r.Role != Leader || peer < 0 || peer >= len(r.match) {
		return 0
	}
	return r.match[peer]
}

// Restart models a crash and recovery: volatile state is lost, the term,
// vote and log survive.
func (r *Node) Restart() Output {
	r.Role, r.LeaderID, r.Commit = Follower, None, 0
	r.votes, r.next, r.match = nil, nil, nil
	return Output{ResetElection: true}
}

func (r *Node) becomeFollower(term uint64, out *Output, why string) {
	was := r.Role
	if term > r.Term {
		r.Term, r.VotedFor = term, None
	}
	r.Role, r.LeaderID = Follower, None
	r.votes, r.next, r.match = nil, nil, nil
	if was != Follower {
		out.note(Note{Kind: "follower", Term: r.Term, Detail: why})
	}
}

// ElectionTimeout starts an election: the node becomes a candidate in a
// new term, votes for itself and asks every other server for a vote.
func (r *Node) ElectionTimeout() Output {
	var out Output
	if r.Role == Leader {
		return out
	}
	r.Term++
	r.Role, r.VotedFor, r.LeaderID = Candidate, r.ID, None
	r.votes = make([]bool, r.n)
	r.votes[r.ID] = true
	out.ResetElection = true
	out.note(Note{Kind: "election", Term: r.Term, Detail: fmt.Sprintf("starts term %d", r.Term)})
	if r.Votes() >= r.quorum() {
		r.becomeLeader(&out)
		return out
	}
	for p := 0; p < r.n; p++ {
		if p == r.ID {
			continue
		}
		out.Msgs = append(out.Msgs, Message{
			Kind: VoteRequest, From: r.ID, To: p, Term: r.Term,
			LastIndex: r.Log.LastIndex(), LastTerm: r.Log.LastTerm(),
		})
	}
	return out
}

func (r *Node) becomeLeader(out *Output) {
	r.Role, r.LeaderID = Leader, r.ID
	r.votes = nil
	r.next = make([]uint64, r.n)
	r.match = make([]uint64, r.n)
	r.Log.Append(Entry{Term: r.Term, Index: r.Log.LastIndex() + 1, Cmd: NoopCmd})
	for p := range r.next {
		r.next[p] = r.Log.LastIndex()
	}
	r.match[r.ID] = r.Log.LastIndex()
	r.next[r.ID] = r.Log.LastIndex() + 1
	out.note(Note{Kind: "leader", Term: r.Term, Detail: fmt.Sprintf("wins term %d", r.Term)})
	r.advanceCommit(out)
	r.broadcast(out)
	out.Heartbeat = true
}

// HeartbeatTimeout makes a leader send AppendEntries to every follower,
// carrying any entries they are missing.
func (r *Node) HeartbeatTimeout() Output {
	var out Output
	if r.Role != Leader {
		return out
	}
	r.broadcast(&out)
	out.Heartbeat = true
	return out
}

// Propose appends a client command to a leader's log and replicates it.
// It returns the new entry's index, or false when the node is not leader.
func (r *Node) Propose(cmd string) (uint64, bool, Output) {
	var out Output
	if r.Role != Leader {
		return 0, false, out
	}
	idx := r.Log.LastIndex() + 1
	r.Log.Append(Entry{Term: r.Term, Index: idx, Cmd: cmd})
	r.match[r.ID] = idx
	r.next[r.ID] = idx + 1
	r.advanceCommit(&out)
	r.broadcast(&out)
	return idx, true, out
}

func (r *Node) broadcast(out *Output) {
	for p := 0; p < r.n; p++ {
		if p != r.ID {
			out.Msgs = append(out.Msgs, r.appendFor(p))
		}
	}
}

func (r *Node) appendFor(p int) Message {
	next := r.next[p]
	if next < 1 {
		next = 1
	}
	prev := next - 1
	prevTerm, _ := r.Log.Term(prev)
	return Message{
		Kind: AppendRequest, From: r.ID, To: p, Term: r.Term,
		PrevIndex: prev, PrevTerm: prevTerm,
		Entries: r.Log.From(next), Commit: r.Commit,
	}
}

// Step handles one incoming message.
func (r *Node) Step(m Message) Output {
	var out Output
	if m.Term > r.Term {
		r.becomeFollower(m.Term, &out, fmt.Sprintf("saw term %d from S%d", m.Term, m.From+1))
	}
	switch m.Kind {
	case VoteRequest:
		r.handleVoteRequest(m, &out)
	case VoteReply:
		r.handleVoteReply(m, &out)
	case AppendRequest:
		r.handleAppend(m, &out)
	case AppendReply:
		r.handleAppendReply(m, &out)
	}
	return out
}

// upToDate is the election restriction: a voter only supports a candidate
// whose log is at least as up to date as its own.
func (r *Node) upToDate(lastIndex, lastTerm uint64) bool {
	if lastTerm != r.Log.LastTerm() {
		return lastTerm > r.Log.LastTerm()
	}
	return lastIndex >= r.Log.LastIndex()
}

func (r *Node) handleVoteRequest(m Message, out *Output) {
	grant := m.Term == r.Term &&
		(r.VotedFor == None || r.VotedFor == m.From) &&
		r.upToDate(m.LastIndex, m.LastTerm)
	if grant {
		r.VotedFor = m.From
		out.ResetElection = true
		out.note(Note{Kind: "vote", Term: r.Term, Peer: m.From, Detail: fmt.Sprintf("votes for S%d", m.From+1)})
	}
	out.Msgs = append(out.Msgs, Message{Kind: VoteReply, From: r.ID, To: m.From, Term: r.Term, Granted: grant})
}

func (r *Node) handleVoteReply(m Message, out *Output) {
	if r.Role != Candidate || m.Term != r.Term || !m.Granted {
		return
	}
	r.votes[m.From] = true
	if r.Votes() >= r.quorum() {
		r.becomeLeader(out)
	}
}

func (r *Node) handleAppend(m Message, out *Output) {
	reply := Message{Kind: AppendReply, From: r.ID, To: m.From, Term: r.Term, Empty: len(m.Entries) == 0}
	if m.Term < r.Term {
		out.Msgs = append(out.Msgs, reply)
		return
	}
	if r.Role != Follower {
		r.becomeFollower(m.Term, out, fmt.Sprintf("S%d leads term %d", m.From+1, m.Term))
	}
	r.LeaderID = m.From
	out.ResetElection = true

	if !r.Log.Matches(m.PrevIndex, m.PrevTerm) {
		if m.PrevIndex > r.Log.LastIndex() {
			reply.Hint = r.Log.LastIndex() + 1
		} else {
			reply.Hint = r.Log.FirstIndexOfTerm(m.PrevIndex)
		}
		out.Msgs = append(out.Msgs, reply)
		return
	}
	accepted := 0
	for _, e := range m.Entries {
		if t, ok := r.Log.Term(e.Index); ok {
			if t == e.Term {
				continue
			}
			dropped := r.Log.LastIndex() - e.Index + 1
			r.Log.TruncateFrom(e.Index)
			out.note(Note{Kind: "truncate", Term: r.Term, Index: e.Index,
				Detail: fmt.Sprintf("drops %d conflicting entries from %d", dropped, e.Index)})
		}
		r.Log.Append(e)
		accepted++
	}
	last := m.PrevIndex + uint64(len(m.Entries))
	if accepted > 0 {
		out.note(Note{Kind: "accept", Term: r.Term, Index: last, Peer: m.From,
			Detail: fmt.Sprintf("appends %d entries up to %d", accepted, last)})
	}
	if m.Commit > r.Commit {
		c := min(m.Commit, last)
		if c > r.Commit {
			out.note(Note{Kind: "commit", Term: r.Term, Index: c, Detail: commitDetail(r.Commit+1, c)})
			r.Commit = c
		}
	}
	reply.Success, reply.Match = true, last
	out.Msgs = append(out.Msgs, reply)
}

func (r *Node) handleAppendReply(m Message, out *Output) {
	if r.Role != Leader || m.Term != r.Term {
		return
	}
	p := m.From
	if m.Success {
		if m.Match > r.match[p] {
			r.match[p] = m.Match
		}
		r.next[p] = r.match[p] + 1
		r.advanceCommit(out)
		return
	}
	next := r.next[p] - 1
	if m.Hint >= 1 && m.Hint < r.next[p] {
		next = m.Hint
	}
	if next < 1 {
		next = 1
	}
	r.next[p] = next
	out.Msgs = append(out.Msgs, r.appendFor(p))
}

// advanceCommit moves the commit index to the highest entry of the current
// term stored on a majority. Entries of earlier terms commit only
// indirectly (Raft section 5.4.2, figure 8).
func (r *Node) advanceCommit(out *Output) {
	for i := r.Log.LastIndex(); i > r.Commit; i-- {
		if t, _ := r.Log.Term(i); t != r.Term {
			break
		}
		count := 0
		for _, m := range r.match {
			if m >= i {
				count++
			}
		}
		if count >= r.quorum() {
			out.note(Note{Kind: "commit", Term: r.Term, Index: i, Detail: commitDetail(r.Commit+1, i)})
			r.Commit = i
			return
		}
	}
}

func commitDetail(from, to uint64) string {
	if from == to {
		return fmt.Sprintf("commits entry %d", to)
	}
	return fmt.Sprintf("commits entries %d-%d", from, to)
}
