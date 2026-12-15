// Package trace defines the event records a simulation emits, plus the
// filtering, counting and digest helpers that the commands and the
// dashboard share.
package trace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// Kind classifies a record.
type Kind string

// Record kinds. Message kinds (deliver, drop) carry the RPC name in Msg.
const (
	Deliver   Kind = "deliver"
	Drop      Kind = "drop"
	Timeout   Kind = "timeout"
	Election  Kind = "election"
	Leader    Kind = "leader"
	Follower  Kind = "follower"
	Vote      Kind = "vote"
	Accept    Kind = "accept"
	Commit    Kind = "commit"
	Truncate  Kind = "truncate"
	Propose   Kind = "propose"
	Reject    Kind = "reject"
	Crash     Kind = "crash"
	Restart   Kind = "restart"
	Partition Kind = "partition"
	Heal      Kind = "heal"
	Network   Kind = "network"
)

// Kinds lists every kind in display order.
var Kinds = []Kind{Leader, Election, Timeout, Vote, Follower, Propose, Reject, Accept, Commit, Truncate,
	Crash, Restart, Partition, Heal, Network, Deliver, Drop}

// Fault reports whether the kind is an injected fault.
func (k Kind) Fault() bool {
	switch k {
	case Crash, Restart, Partition, Heal, Network:
		return true
	}
	return false
}

// Record is one thing that happened in a run. Node and Peer are 0-based
// server ids, -1 when not applicable; Name renders them as S1, S2 ...
type Record struct {
	Seq    int    `json:"seq"`
	Step   int    `json:"step"`
	At     int64  `json:"at"`
	Kind   Kind   `json:"kind"`
	Node   int    `json:"node"`
	Peer   int    `json:"peer"`
	Term   uint64 `json:"term"`
	Index  uint64 `json:"index,omitempty"`
	Msg    string `json:"msg,omitempty"`
	Detail string `json:"detail"`
}

// Name renders a server id as S1, S2 ... and "-" for -1.
func Name(id int) string {
	if id < 0 {
		return "-"
	}
	return fmt.Sprintf("S%d", id+1)
}

// Heartbeat reports whether the record is routine heartbeat traffic.
func (r Record) Heartbeat() bool {
	return (r.Kind == Deliver || r.Kind == Drop) && (r.Msg == "heartbeat" || r.Msg == "heartbeat-resp")
}

// String renders the record on one line.
func (r Record) String() string {
	who := Name(r.Node)
	if r.Kind == Deliver || r.Kind == Drop {
		who = Name(r.Peer) + "->" + Name(r.Node)
	}
	return fmt.Sprintf("#%d %6dms %-9s %-7s t%-3d %s", r.Seq, r.At, r.Kind, who, r.Term, r.Detail)
}

// Filter selects records.
type Filter struct {
	Kinds      []Kind // empty: all kinds
	Node       int    // -1: any node (matches Node or Peer)
	Heartbeats bool   // include routine heartbeat traffic
	From, To   int    // sequence range, To < 0 means no upper bound
}

// All returns a filter that keeps everything.
func All() Filter { return Filter{Node: -1, Heartbeats: true, To: -1} }

// Keep reports whether f selects r.
func (f Filter) Keep(r Record) bool {
	if r.Seq < f.From || (f.To >= 0 && r.Seq > f.To) {
		return false
	}
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, r.Kind) {
		return false
	}
	if f.Node >= 0 && r.Node != f.Node && r.Peer != f.Node {
		return false
	}
	if !f.Heartbeats && r.Heartbeat() {
		return false
	}
	return true
}

// Select returns the records f keeps.
func Select(rs []Record, f Filter) []Record {
	out := []Record{}
	for _, r := range rs {
		if f.Keep(r) {
			out = append(out, r)
		}
	}
	return out
}

// ParseKinds reads a comma-separated kind list such as "leader,crash".
func ParseKinds(s string) ([]Kind, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var out []Kind
	for _, part := range strings.Split(s, ",") {
		k := Kind(strings.TrimSpace(strings.ToLower(part)))
		if !slices.Contains(Kinds, k) {
			return nil, fmt.Errorf("unknown event kind %q", part)
		}
		out = append(out, k)
	}
	return out, nil
}

// Count tallies records by kind.
func Count(rs []Record) map[Kind]int {
	m := map[Kind]int{}
	for _, r := range rs {
		m[r.Kind]++
	}
	return m
}

// Digest returns a SHA-256 over the canonical JSON of the records. Two
// runs with the same digest produced the same history.
func Digest(rs []Record) string {
	h := sha256.New()
	enc := json.NewEncoder(h)
	for _, r := range rs {
		_ = enc.Encode(r) // writing to a hash cannot fail
	}
	return hex.EncodeToString(h.Sum(nil))
}
