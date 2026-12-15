package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/melisakumral/raftlab/internal/trace"
)

// Format identifies an exported trace file.
const Format = "raftlab-trace/1"

// Export is a self-contained, replayable record of a run: the spec, the
// interventions, the number of steps, and the events with their digest.
type Export struct {
	Format        string         `json:"format"`
	Spec          Spec           `json:"spec"`
	Interventions []Intervention `json:"interventions"`
	Steps         int            `json:"steps"`
	Digest        string         `json:"digest"`
	Events        []trace.Record `json:"events"`
}

// Export returns the run so far as an Export.
func (c *Cluster) Export() Export {
	ivs := c.Interventions()
	if ivs == nil {
		ivs = []Intervention{}
	}
	recs := append([]trace.Record{}, c.recs...)
	return Export{
		Format: Format, Spec: c.spec, Interventions: ivs, Steps: c.step,
		Digest: trace.Digest(recs), Events: recs,
	}
}

// WriteExport writes e as indented JSON.
func WriteExport(w io.Writer, e Export) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(e)
}

// ReadExport reads and sanity-checks an exported trace.
func ReadExport(r io.Reader) (Export, error) {
	var e Export
	dec := json.NewDecoder(r)
	if err := dec.Decode(&e); err != nil {
		return e, fmt.Errorf("read trace: %w", err)
	}
	if e.Format != Format {
		return e, fmt.Errorf("read trace: format %q, want %q", e.Format, Format)
	}
	if e.Steps < 0 {
		return e, errors.New("read trace: negative step count")
	}
	return e, nil
}

// Replay rebuilds the cluster of an export and runs it to the same step.
func Replay(e Export) (*Cluster, error) {
	c, err := New(e.Spec, e.Interventions)
	if err != nil {
		return nil, err
	}
	c.RunSteps(e.Steps)
	return c, nil
}

// Verify replays e and checks that it reproduces the recorded events.
func Verify(e Export) (*Cluster, error) {
	c, err := Replay(e)
	if err != nil {
		return nil, err
	}
	if got := trace.Digest(c.recs); got != e.Digest {
		return c, fmt.Errorf("replay diverged: digest %.12s, trace says %.12s", got, e.Digest)
	}
	if e.Events != nil && trace.Digest(e.Events) != e.Digest {
		return c, errors.New("trace events do not match their digest (edited file?)")
	}
	return c, nil
}

// Frame replays a run up to record seq and returns the state right after
// the step that produced it.
func Frame(spec Spec, ivs []Intervention, seq int) (Snapshot, trace.Record, error) {
	c, err := New(spec, ivs)
	if err != nil {
		return Snapshot{}, trace.Record{}, err
	}
	c.RunRecords(seq + 1)
	if seq < 0 || seq >= len(c.recs) {
		return Snapshot{}, trace.Record{}, fmt.Errorf("record %d not reached (run has %d)", seq, len(c.recs))
	}
	return c.Snapshot(), c.recs[seq], nil
}
