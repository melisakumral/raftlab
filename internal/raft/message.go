package raft

// Kind is the type of a Raft RPC.
type Kind int

// The four Raft RPCs: RequestVote and AppendEntries and their replies.
const (
	VoteRequest Kind = iota
	VoteReply
	AppendRequest
	AppendReply
)

// String returns a short name; an AppendRequest without entries is a
// heartbeat.
func (k Kind) String() string {
	switch k {
	case VoteRequest:
		return "vote-req"
	case VoteReply:
		return "vote-resp"
	case AppendRequest:
		return "append"
	case AppendReply:
		return "append-resp"
	}
	return "unknown"
}

// Message is one RPC between two servers. Fields not used by a kind are
// left at their zero value.
type Message struct {
	Kind Kind
	From int
	To   int
	Term uint64

	// VoteRequest
	LastIndex uint64
	LastTerm  uint64

	// VoteReply
	Granted bool

	// AppendRequest
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64

	// AppendReply
	Success bool
	Match   uint64
	Hint    uint64
	Empty   bool // the request it answers carried no entries
}

// Label names the message for traces: heartbeats are appends without
// entries, and their successful replies are heartbeat replies.
func (m Message) Label() string {
	if m.Kind == AppendRequest && len(m.Entries) == 0 {
		return "heartbeat"
	}
	if m.Kind == AppendReply && m.Empty && m.Success {
		return "heartbeat-resp"
	}
	return m.Kind.String()
}
