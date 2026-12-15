// Package report renders run summaries, event lists, cluster snapshots and
// the scenario catalogue as text tables, JSON or Markdown.
package report

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/melisakumral/raftlab/internal/check"
	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/scenario"
	"github.com/melisakumral/raftlab/internal/trace"
)

// Format is an output format.
type Format string

// Output formats.
const (
	Table    Format = "table"
	JSON     Format = "json"
	Markdown Format = "markdown"
)

// ParseFormat accepts table, json, markdown (or md).
func ParseFormat(s string) (Format, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "table", "text":
		return Table, nil
	case "json":
		return JSON, nil
	case "markdown", "md":
		return Markdown, nil
	}
	return "", fmt.Errorf("unknown format %q (want table, json or markdown)", s)
}

// Term is one term's outcome.
type Term struct {
	Term   uint64 `json:"term"`
	Leader string `json:"leader"` // "-" when nobody won
	At     int64  `json:"at"`     // when it started
	Won    int64  `json:"won"`    // when the leader was elected, -1 if never
}

// Server is one server's final state.
type Server struct {
	Name      string `json:"name"`
	Role      string `json:"role"`
	Term      uint64 `json:"term"`
	LastIndex uint64 `json:"last_index"`
	Commit    uint64 `json:"commit"`
}

// Summary describes a finished run.
type Summary struct {
	Scenario   string            `json:"scenario"`
	Nodes      int               `json:"nodes"`
	Seed       uint64            `json:"seed"`
	DurationMS int64             `json:"duration_ms"`
	Steps      int               `json:"steps"`
	Events     int               `json:"events"`
	Digest     string            `json:"digest"`
	Leader     string            `json:"leader"`
	Terms      []Term            `json:"terms"`
	Committed  int               `json:"committed"`
	Stats      cluster.Stats     `json:"stats"`
	Faults     []trace.Record    `json:"faults"`
	Servers    []Server          `json:"servers"`
	Safety     []check.Result    `json:"safety"`
	Violations []check.Violation `json:"violations"`
	Safe       bool              `json:"safe"`
}

// Summarize builds the summary of a run checked by m.
func Summarize(c *cluster.Cluster, m *check.Monitor) Summary {
	recs := c.Records()
	sp := c.Spec()
	s := Summary{
		Scenario: sp.Name, Nodes: sp.Nodes, Seed: sp.Seed, DurationMS: c.Now(), Steps: c.Steps(),
		Events: len(recs), Digest: trace.Digest(recs), Leader: trace.Name(c.Leader()),
		Stats: c.Stats(), Faults: []trace.Record{}, Terms: []Term{}, Servers: []Server{},
		Committed: len(m.Committed()), Safety: m.Results(), Violations: m.Violations(), Safe: m.OK(),
	}
	terms := map[uint64]*Term{}
	for _, r := range recs {
		switch {
		case r.Kind == trace.Election:
			if _, ok := terms[r.Term]; !ok {
				terms[r.Term] = &Term{Term: r.Term, Leader: "-", At: r.At, Won: -1}
			}
		case r.Kind == trace.Leader:
			t, ok := terms[r.Term]
			if !ok {
				t = &Term{Term: r.Term, At: r.At}
				terms[r.Term] = t
			}
			t.Leader, t.Won = trace.Name(r.Node), r.At
		case r.Kind.Fault():
			s.Faults = append(s.Faults, r)
		}
	}
	for _, t := range terms {
		s.Terms = append(s.Terms, *t)
	}
	sort.Slice(s.Terms, func(i, j int) bool { return s.Terms[i].Term < s.Terms[j].Term })
	snap := c.Snapshot()
	for _, n := range snap.Nodes {
		s.Servers = append(s.Servers, Server{Name: n.Name, Role: n.Role, Term: n.Term, LastIndex: n.LastIndex, Commit: n.Commit})
	}
	return s
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func mdCell(s string) string {
	s = strings.ReplaceAll(s, "|", `\|`)
	return strings.ReplaceAll(s, "\n", " ")
}

func mdRow(w io.Writer, cells ...string) {
	for i := range cells {
		cells[i] = mdCell(cells[i])
	}
	_, _ = fmt.Fprintf(w, "| %s |\n", strings.Join(cells, " | "))
}

func mdHeader(w io.Writer, cells ...string) {
	mdRow(w, cells...)
	seps := make([]string, len(cells))
	for i := range seps {
		seps[i] = "---"
	}
	_, _ = fmt.Fprintf(w, "| %s |\n", strings.Join(seps, " | "))
}

func status(ok bool) string {
	if ok {
		return "ok"
	}
	return "VIOLATED"
}

// WriteSummary renders s.
func WriteSummary(w io.Writer, s Summary, f Format) error {
	switch f {
	case JSON:
		return writeJSON(w, s)
	case Markdown:
		_, _ = fmt.Fprintf(w, "## raftlab run: %s\n\n", s.Scenario)
		_, _ = fmt.Fprintf(w, "%d servers, seed %d, %d ms simulated, %d steps, %d events.\n\n", s.Nodes, s.Seed, s.DurationMS, s.Steps, s.Events)
		_, _ = fmt.Fprintf(w, "Final leader: **%s**. Committed entries: **%d**. Proposals: %d accepted, %d refused. Messages: %d sent, %d delivered, %d dropped.\n\n",
			s.Leader, s.Committed, s.Stats.Proposed, s.Stats.Rejected, s.Stats.Sent, s.Stats.Delivered, s.Stats.Dropped)
		_, _ = fmt.Fprintln(w, "### Terms")
		_, _ = fmt.Fprintln(w)
		mdHeader(w, "Term", "Started", "Leader", "Elected")
		for _, t := range s.Terms {
			mdRow(w, fmt.Sprint(t.Term), fmt.Sprintf("%d ms", t.At), t.Leader, won(t))
		}
		_, _ = fmt.Fprintln(w)
		_, _ = fmt.Fprintln(w, "### Servers")
		_, _ = fmt.Fprintln(w)
		mdHeader(w, "Server", "Role", "Term", "Last index", "Commit")
		for _, sv := range s.Servers {
			mdRow(w, sv.Name, sv.Role, fmt.Sprint(sv.Term), fmt.Sprint(sv.LastIndex), fmt.Sprint(sv.Commit))
		}
		_, _ = fmt.Fprintln(w)
		_, _ = fmt.Fprintln(w, "### Safety")
		_, _ = fmt.Fprintln(w)
		mdHeader(w, "Property", "Status", "Checks", "First violation")
		for _, r := range s.Safety {
			mdRow(w, string(r.Property), status(r.OK), fmt.Sprint(r.Checks), r.First)
		}
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "scenario %s: %d servers, seed %d, %d ms, %d steps, %d events\n", s.Scenario, s.Nodes, s.Seed, s.DurationMS, s.Steps, s.Events)
	_, _ = fmt.Fprintf(tw, "leader %s, %d committed, proposals %d accepted %d refused, messages %d sent %d delivered %d dropped\n\n",
		s.Leader, s.Committed, s.Stats.Proposed, s.Stats.Rejected, s.Stats.Sent, s.Stats.Delivered, s.Stats.Dropped)
	_, _ = fmt.Fprintln(tw, "TERM\tSTARTED\tLEADER\tELECTED")
	for _, t := range s.Terms {
		_, _ = fmt.Fprintf(tw, "%d\t%dms\t%s\t%s\n", t.Term, t.At, t.Leader, won(t))
	}
	if len(s.Faults) > 0 {
		_, _ = fmt.Fprintln(tw)
		_, _ = fmt.Fprintln(tw, "AT\tFAULT\tSERVER\tDETAIL")
		for _, r := range s.Faults {
			_, _ = fmt.Fprintf(tw, "%dms\t%s\t%s\t%s\n", r.At, r.Kind, trace.Name(r.Node), r.Detail)
		}
	}
	_, _ = fmt.Fprintln(tw)
	_, _ = fmt.Fprintln(tw, "SERVER\tROLE\tTERM\tLAST\tCOMMIT")
	for _, sv := range s.Servers {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\n", sv.Name, sv.Role, sv.Term, sv.LastIndex, sv.Commit)
	}
	_, _ = fmt.Fprintln(tw)
	_, _ = fmt.Fprintln(tw, "PROPERTY\tSTATUS\tCHECKS\tFIRST VIOLATION")
	for _, r := range s.Safety {
		first := r.First
		if first == "" {
			first = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", r.Property, status(r.OK), r.Checks, first)
	}
	return tw.Flush()
}

func won(t Term) string {
	if t.Won < 0 {
		return "no winner"
	}
	return fmt.Sprintf("%d ms", t.Won)
}

// WriteRecords renders events.
func WriteRecords(w io.Writer, rs []trace.Record, f Format) error {
	switch f {
	case JSON:
		if rs == nil {
			rs = []trace.Record{}
		}
		return writeJSON(w, rs)
	case Markdown:
		mdHeader(w, "#", "Time", "Kind", "Server", "Term", "Detail")
		for _, r := range rs {
			mdRow(w, fmt.Sprint(r.Seq), fmt.Sprintf("%d ms", r.At), string(r.Kind), who(r), fmt.Sprint(r.Term), r.Detail)
		}
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "#\tTIME\tKIND\tSERVER\tTERM\tDETAIL")
	for _, r := range rs {
		_, _ = fmt.Fprintf(tw, "%d\t%dms\t%s\t%s\t%d\t%s\n", r.Seq, r.At, r.Kind, who(r), r.Term, r.Detail)
	}
	return tw.Flush()
}

func who(r trace.Record) string {
	if r.Kind == trace.Deliver || r.Kind == trace.Drop {
		return trace.Name(r.Peer) + "->" + trace.Name(r.Node)
	}
	return trace.Name(r.Node)
}

// logLine renders a log compactly as term:cmd items, marking the commit
// point with a bar.
func logLine(n cluster.NodeState, limit int) string {
	parts := []string{}
	start := 0
	if len(n.Log) > limit {
		start = len(n.Log) - limit
		parts = append(parts, "...")
	}
	for i := start; i < len(n.Log); i++ {
		e := n.Log[i]
		parts = append(parts, fmt.Sprintf("%d:%s", e.Term, e.Cmd))
		if uint64(i+1) == n.Commit && i+1 < len(n.Log) {
			parts = append(parts, "|")
		}
	}
	return strings.Join(parts, " ")
}

// WriteSnapshot renders the cluster at one moment.
func WriteSnapshot(w io.Writer, s cluster.Snapshot, at *trace.Record, f Format) error {
	switch f {
	case JSON:
		return writeJSON(w, struct {
			Record   *trace.Record    `json:"record,omitempty"`
			Snapshot cluster.Snapshot `json:"snapshot"`
		}{at, s})
	case Markdown:
		if at != nil {
			_, _ = fmt.Fprintf(w, "State after event #%d (%d ms, %s): %s\n\n", at.Seq, at.At, at.Kind, at.Detail)
		}
		mdHeader(w, "Server", "Role", "Term", "Voted for", "Last index", "Commit", "Log (term:cmd)")
		for _, n := range s.Nodes {
			mdRow(w, n.Name, n.Role, fmt.Sprint(n.Term), trace.Name(n.VotedFor), fmt.Sprint(n.LastIndex), fmt.Sprint(n.Commit), logLine(n, 8))
		}
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if at != nil {
		_, _ = fmt.Fprintf(tw, "after event #%d at %dms: %s %s %s\n", at.Seq, at.At, at.Kind, who(*at), at.Detail)
	}
	part := "network whole"
	if s.Partitioned {
		part = fmt.Sprintf("network split into %d sides", len(s.Groups))
	}
	_, _ = fmt.Fprintf(tw, "step %d, term %d, leader %s, commit %d, %s, %d messages in flight\n\n",
		s.Step, s.Term, trace.Name(s.Leader), s.Commit, part, len(s.Flights))
	_, _ = fmt.Fprintln(tw, "SERVER\tROLE\tTERM\tVOTED\tLAST\tCOMMIT\tLOG (term:cmd, | = commit point)")
	for _, n := range s.Nodes {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%d\t%d\t%s\n", n.Name, n.Role, n.Term, trace.Name(n.VotedFor), n.LastIndex, n.Commit, logLine(n, 8))
	}
	return tw.Flush()
}

// WriteScenarios renders the scenario catalogue.
func WriteScenarios(w io.Writer, list []scenario.Scenario, f Format) error {
	switch f {
	case JSON:
		return writeJSON(w, list)
	case Markdown:
		mdHeader(w, "Name", "Title", "Servers", "What happens")
		for _, s := range list {
			mdRow(w, "`"+s.Name+"`", s.Title, fmt.Sprint(s.Nodes), s.Summary)
		}
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tTITLE\tSERVERS\tWATCH FOR")
	for _, s := range list {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", s.Name, s.Title, s.Nodes, s.Watch)
	}
	return tw.Flush()
}
