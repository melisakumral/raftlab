// Package raft implements the Raft consensus rules for one server as a
// pure state machine: it consumes messages and timer firings and returns
// the messages to send and the timers to reset. It performs no I/O and
// keeps no clock, so the simulator drives it deterministically.
package raft

// Entry is one log record. Index starts at 1.
type Entry struct {
	Term  uint64 `json:"term"`
	Index uint64 `json:"index"`
	Cmd   string `json:"cmd"`
}

// Log is a 1-based sequence of entries.
type Log struct {
	entries []Entry
}

// LastIndex returns the index of the last entry, or 0 for an empty log.
func (l *Log) LastIndex() uint64 { return uint64(len(l.entries)) }

// LastTerm returns the term of the last entry, or 0 for an empty log.
func (l *Log) LastTerm() uint64 {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// Term returns the term of the entry at index i. Index 0 has term 0.
func (l *Log) Term(i uint64) (uint64, bool) {
	if i == 0 {
		return 0, true
	}
	if i > l.LastIndex() {
		return 0, false
	}
	return l.entries[i-1].Term, true
}

// At returns the entry at index i.
func (l *Log) At(i uint64) (Entry, bool) {
	if i == 0 || i > l.LastIndex() {
		return Entry{}, false
	}
	return l.entries[i-1], true
}

// Matches reports whether the log holds an entry at index with term
// (the AppendEntries consistency check).
func (l *Log) Matches(index, term uint64) bool {
	t, ok := l.Term(index)
	return ok && t == term
}

// From returns a copy of the entries from index i to the end.
func (l *Log) From(i uint64) []Entry {
	if i == 0 {
		i = 1
	}
	if i > l.LastIndex() {
		return nil
	}
	out := make([]Entry, len(l.entries)-int(i-1))
	copy(out, l.entries[i-1:])
	return out
}

// Entries returns a copy of the whole log.
func (l *Log) Entries() []Entry { return l.From(1) }

// Append adds entries at the end. Callers set the indexes.
func (l *Log) Append(es ...Entry) { l.entries = append(l.entries, es...) }

// TruncateFrom drops the entry at index i and everything after it.
func (l *Log) TruncateFrom(i uint64) {
	if i == 0 {
		i = 1
	}
	if i <= l.LastIndex() {
		l.entries = l.entries[: i-1 : i-1]
	}
}

// FirstIndexOfTerm returns the first index of the run of entries with the
// same term as the entry at index i, scanning backwards. It is the
// follower's hint that lets a leader skip a whole conflicting term.
func (l *Log) FirstIndexOfTerm(i uint64) uint64 {
	t, ok := l.Term(i)
	if !ok || i == 0 {
		return i
	}
	for i > 1 && l.entries[i-2].Term == t {
		i--
	}
	return i
}
