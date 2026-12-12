package raft

import "context"

// Role represents the current consensus state of a Raft node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry represents a single entry in the Raft log.
// Index 0 is a sentinel entry with Term 0; real commands start at Index 1.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// CloneEntries returns a deep copy of a slice of LogEntry values.
func CloneEntries(entries []LogEntry) []LogEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]LogEntry, len(entries))
	for i, e := range entries {
		var cmd []byte
		if len(e.Command) > 0 {
			cmd = make([]byte, len(e.Command))
			copy(cmd, e.Command)
		}
		out[i] = LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: cmd,
		}
	}
	return out
}

// RequestVoteArgs carries the RPC arguments for Raft leader election (Figure 2).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply carries the RPC response for RequestVote (Figure 2).
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs carries the RPC arguments for log replication and heartbeats (Figure 2).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply carries the RPC response for AppendEntries, including fast-backoff hints.
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictTerm  uint64
	ConflictIndex uint64
}

// RPCHandler processes incoming Raft RPCs for a single node.
type RPCHandler interface {
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
}

// Transport delivers Raft RPCs between peer nodes.
type Transport interface {
	SendRequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
	Close() error
}

// PersistedState is the non-volatile Raft state saved to disk before replying to RPCs.
type PersistedState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []LogEntry
}

// Storage persists and recovers Raft's non-volatile state.
type Storage interface {
	Save(state PersistedState) error
	Load() (PersistedState, error)
}

// ApplyMsg is emitted in strict log order by Raft's single apply loop.
type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command []byte
	IsNoOp  bool
}

// NodeInspection exposes a read-only snapshot of node state for invariant checkers.
type NodeInspection struct {
	ID          string
	Role        Role
	CurrentTerm uint64
	VotedFor    string
	CommitIndex uint64
	LastApplied uint64
	Log         []LogEntry
	LeaderID    string
}
