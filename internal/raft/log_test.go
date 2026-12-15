package raft

import "testing"

func logOf(terms ...uint64) *Log {
	l := &Log{}
	for i, t := range terms {
		l.Append(Entry{Term: t, Index: uint64(i + 1), Cmd: "x"})
	}
	return l
}

func TestLogTermsAndMatch(t *testing.T) {
	l := logOf(1, 1, 2, 3)
	if l.LastIndex() != 4 || l.LastTerm() != 3 {
		t.Fatalf("last = %d/%d", l.LastIndex(), l.LastTerm())
	}
	if tm, ok := l.Term(0); !ok || tm != 0 {
		t.Fatal("index 0 must have term 0")
	}
	if _, ok := l.Term(5); ok {
		t.Fatal("term past the end")
	}
	if !l.Matches(3, 2) || l.Matches(3, 1) || l.Matches(9, 1) || !l.Matches(0, 0) {
		t.Fatal("matches")
	}
	if e, ok := l.At(2); !ok || e.Term != 1 {
		t.Fatalf("at(2) = %+v", e)
	}
	if _, ok := l.At(0); ok {
		t.Fatal("at(0)")
	}
}

func TestLogFromCopies(t *testing.T) {
	l := logOf(1, 2, 3)
	es := l.From(2)
	if len(es) != 2 || es[0].Index != 2 {
		t.Fatalf("from(2) = %+v", es)
	}
	es[0].Cmd = "changed"
	if e, _ := l.At(2); e.Cmd != "x" {
		t.Fatal("From must return a copy")
	}
	if l.From(4) != nil || len(l.From(0)) != 3 {
		t.Fatal("from bounds")
	}
}

func TestLogTruncateDoesNotAlias(t *testing.T) {
	l := logOf(1, 1, 2, 2)
	full := l.Entries()
	l.TruncateFrom(3)
	if l.LastIndex() != 2 {
		t.Fatalf("after truncate last = %d", l.LastIndex())
	}
	l.Append(Entry{Term: 5, Index: 3})
	if full[2].Term != 2 {
		t.Fatal("append after truncate overwrote an earlier copy")
	}
	l.TruncateFrom(10)
	if l.LastIndex() != 3 {
		t.Fatal("truncate past the end changed the log")
	}
}

func TestFirstIndexOfTerm(t *testing.T) {
	l := logOf(1, 2, 2, 2, 3)
	cases := map[uint64]uint64{4: 2, 2: 2, 1: 1, 5: 5, 0: 0, 9: 9}
	for in, want := range cases {
		if got := l.FirstIndexOfTerm(in); got != want {
			t.Errorf("FirstIndexOfTerm(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestLabels(t *testing.T) {
	if (Message{Kind: AppendRequest}).Label() != "heartbeat" {
		t.Fatal("empty append is a heartbeat")
	}
	if (Message{Kind: AppendRequest, Entries: []Entry{{}}}).Label() != "append" {
		t.Fatal("append with entries")
	}
	if (Message{Kind: AppendReply, Empty: true, Success: true}).Label() != "heartbeat-resp" {
		t.Fatal("heartbeat reply")
	}
	for k, want := range map[Kind]string{VoteRequest: "vote-req", VoteReply: "vote-resp", AppendReply: "append-resp", Kind(9): "unknown"} {
		if k.String() != want {
			t.Errorf("%d = %q", k, k.String())
		}
	}
	for r, want := range map[Role]string{Follower: "follower", Candidate: "candidate", Leader: "leader"} {
		if r.String() != want {
			t.Errorf("role %d = %q", r, r.String())
		}
	}
}
