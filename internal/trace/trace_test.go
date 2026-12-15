package trace

import (
	"strings"
	"testing"
)

func sample() []Record {
	return []Record{
		{Seq: 0, At: 0, Kind: Timeout, Node: 1, Peer: -1, Term: 0, Detail: "election timer"},
		{Seq: 1, At: 3, Kind: Election, Node: 1, Peer: -1, Term: 1, Detail: "starts term 1"},
		{Seq: 2, At: 9, Kind: Deliver, Node: 0, Peer: 1, Term: 1, Msg: "vote-req"},
		{Seq: 3, At: 12, Kind: Leader, Node: 1, Peer: -1, Term: 1, Detail: "wins term 1"},
		{Seq: 4, At: 20, Kind: Deliver, Node: 2, Peer: 1, Term: 1, Msg: "heartbeat"},
		{Seq: 5, At: 22, Kind: Drop, Node: 1, Peer: 2, Term: 1, Msg: "heartbeat-resp"},
		{Seq: 6, At: 40, Kind: Crash, Node: 1, Peer: -1, Term: 1, Detail: "crashed"},
	}
}

func TestName(t *testing.T) {
	if Name(0) != "S1" || Name(6) != "S7" || Name(-1) != "-" {
		t.Fatal("names")
	}
}

func TestFilter(t *testing.T) {
	rs := sample()
	if n := len(Select(rs, All())); n != 7 {
		t.Fatalf("all = %d", n)
	}
	f := All()
	f.Heartbeats = false
	if n := len(Select(rs, f)); n != 5 {
		t.Fatalf("without heartbeats = %d", n)
	}
	f = All()
	f.Kinds = []Kind{Leader, Crash}
	if got := Select(rs, f); len(got) != 2 || got[1].Kind != Crash {
		t.Fatalf("kinds = %+v", got)
	}
	f = All()
	f.Node = 0
	if got := Select(rs, f); len(got) != 1 || got[0].Seq != 2 {
		t.Fatalf("node S1 = %+v", got)
	}
	f = All()
	f.From, f.To = 2, 4
	if got := Select(rs, f); len(got) != 3 {
		t.Fatalf("range = %d", len(got))
	}
	if got := Select(nil, All()); got == nil {
		t.Fatal("Select returns an empty slice, not nil")
	}
}

func TestParseKinds(t *testing.T) {
	ks, err := ParseKinds(" Leader, crash ")
	if err != nil || len(ks) != 2 || ks[0] != Leader {
		t.Fatalf("%v %v", ks, err)
	}
	if _, err := ParseKinds("leader,nope"); err == nil {
		t.Fatal("unknown kind accepted")
	}
	if ks, err := ParseKinds(""); err != nil || ks != nil {
		t.Fatal("empty list")
	}
}

func TestCountAndFault(t *testing.T) {
	c := Count(sample())
	if c[Deliver] != 2 || c[Crash] != 1 {
		t.Fatalf("%v", c)
	}
	if !Crash.Fault() || !Heal.Fault() || Leader.Fault() {
		t.Fatal("fault kinds")
	}
}

func TestDigestIsStable(t *testing.T) {
	a, b := sample(), sample()
	if Digest(a) != Digest(b) {
		t.Fatal("same records, different digest")
	}
	b[3].Term = 2
	if Digest(a) == Digest(b) {
		t.Fatal("changed record, same digest")
	}
	if len(Digest(nil)) != 64 {
		t.Fatal("digest length")
	}
}

func TestString(t *testing.T) {
	s := sample()[2].String()
	if !strings.Contains(s, "S2->S1") || !strings.Contains(s, "deliver") {
		t.Fatalf("%q", s)
	}
}
