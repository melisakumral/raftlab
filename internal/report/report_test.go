package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/raft"
	"github.com/melisakumral/raftlab/internal/scenario"
	"github.com/melisakumral/raftlab/internal/trace"
)

func sampleRun(t *testing.T) (*cluster.Cluster, Summary) {
	t.Helper()
	s, _ := scenario.Get("leader-crash")
	c, err := cluster.New(s.Spec(0, 4), nil)
	if err != nil {
		t.Fatal(err)
	}
	m := check.Attach(c)
	_ = c.Run()
	return c, Summarize(c, m)
}

func TestParseFormat(t *testing.T) {
	for in, want := range map[string]Format{"": Table, "TABLE": Table, "json": JSON, "md": Markdown, "markdown": Markdown} {
		if got, err := ParseFormat(in); err != nil || got != want {
			t.Errorf("%q -> %q %v", in, got, err)
		}
	}
	if _, err := ParseFormat("xml"); err == nil {
		t.Fatal("xml accepted")
	}
}

func TestSummarize(t *testing.T) {
	_, s := sampleRun(t)
	if !s.Safe || s.Scenario != "leader-crash" || s.Nodes != 5 || len(s.Servers) != 5 {
		t.Fatalf("%+v", s)
	}
	if len(s.Terms) < 2 || s.Terms[0].Term >= s.Terms[1].Term {
		t.Fatalf("terms %+v", s.Terms)
	}
	if len(s.Faults) != 2 || s.Faults[0].Kind != trace.Crash || s.Faults[1].Kind != trace.Restart {
		t.Fatalf("faults %+v", s.Faults)
	}
	if s.Committed == 0 || len(s.Digest) != 64 || s.Leader == "-" {
		t.Fatalf("%+v", s)
	}
}

func TestWriteSummaryFormats(t *testing.T) {
	_, s := sampleRun(t)
	var tb, js, md bytes.Buffer
	if err := WriteSummary(&tb, s, Table); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"scenario leader-crash", "TERM", "FAULT", "crash", "election-safety", "ok"} {
		if !strings.Contains(tb.String(), want) {
			t.Errorf("table lacks %q:\n%s", want, tb.String())
		}
	}
	_ = WriteSummary(&js, s, JSON)
	var back Summary
	if err := json.Unmarshal(js.Bytes(), &back); err != nil || back.Digest != s.Digest {
		t.Fatalf("json round trip: %v", err)
	}
	_ = WriteSummary(&md, s, Markdown)
	if !strings.Contains(md.String(), "| Property | Status |") || !strings.Contains(md.String(), "## raftlab run") {
		t.Fatalf("markdown:\n%s", md.String())
	}
}

func TestWriteRecords(t *testing.T) {
	rs := []trace.Record{
		{Seq: 0, At: 5, Kind: trace.Deliver, Node: 1, Peer: 0, Term: 1, Detail: "a | b"},
		{Seq: 1, At: 9, Kind: trace.Leader, Node: 0, Peer: -1, Term: 1, Detail: "wins"},
	}
	var tb, md, js bytes.Buffer
	_ = WriteRecords(&tb, rs, Table)
	if !strings.Contains(tb.String(), "S1->S2") || !strings.Contains(tb.String(), "leader") {
		t.Fatal(tb.String())
	}
	_ = WriteRecords(&md, rs, Markdown)
	if !strings.Contains(md.String(), `a \| b`) {
		t.Fatal("markdown pipe not escaped")
	}
	_ = WriteRecords(&js, nil, JSON)
	if strings.TrimSpace(js.String()) != "[]" {
		t.Fatalf("empty json = %q", js.String())
	}
}

func TestWriteSnapshot(t *testing.T) {
	c, _ := sampleRun(t)
	snap := c.Snapshot()
	rec := c.Records()[len(c.Records())-1]
	var tb, md, js bytes.Buffer
	_ = WriteSnapshot(&tb, snap, &rec, Table)
	for _, want := range []string{"after event", "SERVER", "S5", "set "} {
		if !strings.Contains(tb.String(), want) {
			t.Errorf("table lacks %q:\n%s", want, tb.String())
		}
	}
	_ = WriteSnapshot(&md, snap, &rec, Markdown)
	if !strings.Contains(md.String(), "| Server | Role |") {
		t.Fatal(md.String())
	}
	_ = WriteSnapshot(&js, snap, nil, JSON)
	if !strings.Contains(js.String(), `"snapshot"`) || strings.Contains(js.String(), `"record"`) {
		t.Fatal(js.String())
	}
}

func TestLogLineMarksCommitAndTrims(t *testing.T) {
	n := cluster.NodeState{Commit: 2}
	for i := 1; i <= 12; i++ {
		n.Log = append(n.Log, raftEntry(i))
	}
	if s := logLine(n, 20); !strings.Contains(s, "1:c2 | 1:c3") {
		t.Fatalf("%q", s)
	}
	if s := logLine(n, 4); !strings.HasPrefix(s, "... ") || strings.Count(s, ":") != 4 {
		t.Fatalf("%q", s)
	}
}

func TestWriteScenarios(t *testing.T) {
	var tb, md, js bytes.Buffer
	_ = WriteScenarios(&tb, scenario.List(), Table)
	_ = WriteScenarios(&md, scenario.List(), Markdown)
	_ = WriteScenarios(&js, scenario.List(), JSON)
	if !strings.Contains(tb.String(), "partition") || !strings.Contains(md.String(), "`quorum-loss`") || !strings.Contains(js.String(), `"title"`) {
		t.Fatal("scenario listing")
	}
}

func raftEntry(i int) raft.Entry {
	return raft.Entry{Term: 1, Index: uint64(i), Cmd: fmt.Sprintf("c%d", i)}
}
