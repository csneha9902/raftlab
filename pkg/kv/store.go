package kv

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"sync"

	"github.com/csneha9902/raftlab/pkg/raft"
)

// OpType identifies a KV state-machine operation.
type OpType uint8

const (
	OpGet OpType = iota + 1
	OpPut
	OpAppend
)

func (o OpType) String() string {
	switch o {
	case OpGet:
		return "Get"
	case OpPut:
		return "Put"
	case OpAppend:
		return "Append"
	default:
		return "Unknown"
	}
}

// ReadMode chooses how Get operations achieve linearizability.
type ReadMode int

const (
	// ReadViaReadIndex confirms leadership via a quorum heartbeat round and reads local state.
	ReadViaReadIndex ReadMode = iota
	// ReadViaLog serializes Get operations directly through the Raft log.
	ReadViaLog
)

const (
	ErrWrongLeader = "wrong leader"
	ErrTimeout     = "timeout"
	ErrStopped     = "server stopped"
	ErrStaleSeq    = "stale sequence number"
)

// Command is the replicated client request payload.
type Command struct {
	Op       OpType
	Key      string
	Value    string
	ClientID int64
	SeqNum   int64
}

// Reply is the state-machine result returned to a client.
type Reply struct {
	Value      string
	Found      bool
	Err        string
	LeaderHint string
}

// AppliedRecord captures one applied log entry for invariant verification.
type AppliedRecord struct {
	Index   uint64
	Term    uint64
	Command Command
}

type clientRecord struct {
	seq   int64
	reply Reply
}

type applyOutcome struct {
	term  uint64
	reply Reply
}

// Server wraps a Raft node with a deterministic KV state machine and client deduplication.
type Server struct {
	mu          sync.Mutex
	raft        *raft.Node
	applyCh     chan raft.ApplyMsg
	readMode    ReadMode
	data        map[string]string
	lastOp      map[int64]clientRecord
	outcomes    map[uint64]applyOutcome
	appliedSeq  []AppliedRecord
	lastApplied uint64
	applyCond   *sync.Cond
	closed      bool
	stopCh      chan struct{}
	wg          sync.WaitGroup
}

// NewServer creates and starts a KV server backed by node and applyCh.
func NewServer(node *raft.Node, applyCh chan raft.ApplyMsg, readMode ReadMode) *Server {
	s := &Server{
		raft:     node,
		applyCh:  applyCh,
		readMode: readMode,
		data:     make(map[string]string),
		lastOp:   make(map[int64]clientRecord),
		outcomes: make(map[uint64]applyOutcome),
		stopCh:   make(chan struct{}),
	}
	s.applyCond = sync.NewCond(&s.mu)
	s.wg.Add(1)
	go s.applyLoop()
	return s
}

// Close stops the KV apply loop and underlying Raft node cleanly.
func (s *Server) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stopCh)
		s.applyCond.Broadcast()
	}
	s.mu.Unlock()
	s.raft.Stop()
	s.wg.Wait()
}

// Execute processes a linearizable Get, Put, or Append request.
func (s *Server) Execute(ctx context.Context, cmd Command) Reply {
	if cmd.Op == OpGet && s.readMode == ReadViaReadIndex {
		if _, err := s.raft.ReadIndex(ctx); err != nil {
			return s.errReply(err)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			return Reply{Err: ErrStopped}
		}
		val, ok := s.data[cmd.Key]
		return Reply{Value: val, Found: ok}
	}

	encoded, err := encodeCommand(cmd)
	if err != nil {
		return Reply{Err: err.Error()}
	}

	idx, term, err := s.raft.Propose(ctx, encoded)
	if err != nil {
		return s.errReply(err)
	}

	stopAfter := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.applyCond.Broadcast()
		s.mu.Unlock()
	})
	defer stopAfter()

	s.mu.Lock()
	defer s.mu.Unlock()
	for s.lastApplied < idx && !s.closed {
		if ctx.Err() != nil {
			return Reply{Err: ErrTimeout, LeaderHint: s.raft.LeaderHint()}
		}
		s.applyCond.Wait()
	}
	if s.closed {
		return Reply{Err: ErrStopped}
	}
	outcome, ok := s.outcomes[idx]
	if !ok {
		return Reply{Err: ErrWrongLeader, LeaderHint: s.raft.LeaderHint()}
	}
	delete(s.outcomes, idx)
	if outcome.term != term {
		return Reply{Err: ErrWrongLeader, LeaderHint: s.raft.LeaderHint()}
	}
	return outcome.reply
}

func (s *Server) errReply(err error) Reply {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return Reply{Err: ErrWrongLeader, LeaderHint: s.raft.LeaderHint()}
	case errors.Is(err, raft.ErrStopped):
		return Reply{Err: ErrStopped}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return Reply{Err: ErrTimeout, LeaderHint: s.raft.LeaderHint()}
	default:
		return Reply{Err: err.Error(), LeaderHint: s.raft.LeaderHint()}
	}
}

// SnapshotState returns a deep copy of the KV map and applied command history for invariant checks.
func (s *Server) SnapshotState() (map[string]string, []AppliedRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dataCopy := make(map[string]string, len(s.data))
	for k, v := range s.data {
		dataCopy[k] = v
	}
	histCopy := make([]AppliedRecord, len(s.appliedSeq))
	copy(histCopy, s.appliedSeq)
	return dataCopy, histCopy
}

func (s *Server) applyLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stopCh:
			return
		case msg, ok := <-s.applyCh:
			if !ok {
				return
			}
			s.applyMessage(msg)
		}
	}
}

func (s *Server) applyMessage(msg raft.ApplyMsg) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if msg.Index <= s.lastApplied {
		return
	}

	if msg.IsNoOp || len(msg.Command) == 0 {
		s.lastApplied = msg.Index
		s.applyCond.Broadcast()
		return
	}

	cmd, err := decodeCommand(msg.Command)
	if err != nil {
		s.lastApplied = msg.Index
		s.outcomes[msg.Index] = applyOutcome{term: msg.Term, reply: Reply{Err: err.Error()}}
		s.applyCond.Broadcast()
		return
	}

	s.appliedSeq = append(s.appliedSeq, AppliedRecord{
		Index:   msg.Index,
		Term:    msg.Term,
		Command: cmd,
	})

	var reply Reply
	switch cmd.Op {
	case OpGet:
		val, found := s.data[cmd.Key]
		reply = Reply{Value: val, Found: found}
	case OpPut, OpAppend:
		rec, exists := s.lastOp[cmd.ClientID]
		if exists && cmd.SeqNum == rec.seq {
			reply = rec.reply
		} else if exists && cmd.SeqNum < rec.seq {
			reply = Reply{Err: ErrStaleSeq}
		} else {
			if cmd.Op == OpPut {
				s.data[cmd.Key] = cmd.Value
			} else {
				s.data[cmd.Key] += cmd.Value
			}
			reply = Reply{}
			s.lastOp[cmd.ClientID] = clientRecord{seq: cmd.SeqNum, reply: reply}
		}
	}

	s.outcomes[msg.Index] = applyOutcome{term: msg.Term, reply: reply}
	if msg.Index > 1024 {
		delete(s.outcomes, msg.Index-1024)
	}
	s.lastApplied = msg.Index
	s.applyCond.Broadcast()
}

func encodeCommand(cmd Command) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(cmd); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeCommand(raw []byte) (Command, error) {
	var cmd Command
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&cmd); err != nil {
		return Command{}, err
	}
	return cmd, nil
}
