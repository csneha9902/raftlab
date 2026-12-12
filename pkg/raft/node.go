package raft

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

var (
	ErrNotLeader = errors.New("raft: node is not leader")
	ErrStopped   = errors.New("raft: node stopped")
)

// Config configures Raft node timing, identity, and observability.
type Config struct {
	ID                 string
	Peers              []string // Peer IDs excluding self
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
	Seed               int64
	Logger             *slog.Logger
	AppendNoOpOnElect  bool // Defaults to true when zero-config helper is used
}

// DefaultConfig returns sensible configurable defaults for local or CI execution.
func DefaultConfig(id string, peers []string, seed int64) Config {
	return Config{
		ID:                 id,
		Peers:              append([]string(nil), peers...),
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  40 * time.Millisecond,
		RPCTimeout:         80 * time.Millisecond,
		Seed:               seed,
		AppendNoOpOnElect:  true,
	}
}

type applyWaiter struct {
	term uint64
	ch   chan error
}

// Node implements the Raft consensus state machine for a single server.
//
// Lock ordering contract:
//   - Node.mu is the primary consensus state lock.
//   - Node.mu -> Storage.mu is the only nested lock order; Storage.mu never acquires Node.mu.
//   - Node.mu is NEVER held while performing network RPCs or sending to applyCh.
type Node struct {
	mu      sync.Mutex
	cfg     Config
	peers   []string
	storage Storage
	trans   Transport
	logger  *slog.Logger
	rng     *rand.Rand

	// Persistent state (saved to storage before replying to RPCs)
	currentTerm uint64
	votedFor    string
	log         []LogEntry

	// Volatile state on all servers
	role             Role
	leaderID         string
	commitIndex      uint64
	lastApplied      uint64
	electionDeadline time.Time
	termCommittedIdx uint64 // Track if current term has committed an entry (for ReadIndex)

	// Volatile state on leaders
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	// Coordination & apply loop
	applyCh      chan ApplyMsg
	applyCond    *sync.Cond
	replicateCh  map[string]chan struct{}
	waiters      map[uint64]applyWaiter
	commitWaiter *sync.Cond

	baseCtx    context.Context
	cancelBase context.CancelFunc
	stopOnce   sync.Once
	stopped    bool
	wg         sync.WaitGroup
}

// NewNode initializes a Raft node from durable storage without starting background loops.
func NewNode(cfg Config, store Storage, trans Transport, applyCh chan ApplyMsg) (*Node, error) {
	if cfg.ElectionTimeoutMin <= 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = cfg.ElectionTimeoutMin * 2
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeoutMin / 3
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = cfg.HeartbeatInterval * 2
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}

	persisted, err := store.Load()
	if err != nil {
		return nil, err
	}
	if len(persisted.Log) == 0 {
		persisted.Log = []LogEntry{{Index: 0, Term: 0}}
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		peers:       append([]string(nil), cfg.Peers...),
		storage:     store,
		trans:       trans,
		logger:      cfg.Logger.With("node", cfg.ID),
		rng:         rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(cfg.Seed)^0x517cc1b727220a95)),
		currentTerm: persisted.CurrentTerm,
		votedFor:    persisted.VotedFor,
		log:         CloneEntries(persisted.Log),
		role:        Follower,
		nextIndex:   make(map[string]uint64, len(cfg.Peers)),
		matchIndex:  make(map[string]uint64, len(cfg.Peers)),
		applyCh:     applyCh,
		replicateCh: make(map[string]chan struct{}, len(cfg.Peers)),
		waiters:     make(map[uint64]applyWaiter),
		baseCtx:     baseCtx,
		cancelBase:  cancelBase,
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.commitWaiter = sync.NewCond(&n.mu)
	for _, p := range n.peers {
		n.replicateCh[p] = make(chan struct{}, 1)
	}
	n.resetElectionTimerLocked()
	return n, nil
}

// Start launches election, replication, and apply-loop goroutines.
func (n *Node) Start() {
	n.wg.Add(2)
	go n.electionLoop()
	go n.applyLoop()
	for _, p := range n.peers {
		n.wg.Add(1)
		go n.replicatorLoop(p)
	}
}

// Stop shuts down all background goroutines and waits for them to exit cleanly.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		for idx, w := range n.waiters {
			w.ch <- ErrStopped
			delete(n.waiters, idx)
		}
		n.applyCond.Broadcast()
		n.commitWaiter.Broadcast()
		n.mu.Unlock()

		n.cancelBase()
		n.wg.Wait()
	})
}

// State returns current term and whether this node believes it is the leader.
func (n *Node) State() (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader && !n.stopped
}

// LeaderHint returns the last known leader ID (empty if unknown).
func (n *Node) LeaderHint() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Inspect returns a deep copy of node state for testing and invariant assertions.
func (n *Node) Inspect() NodeInspection {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NodeInspection{
		ID:          n.cfg.ID,
		Role:        n.role,
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		Log:         CloneEntries(n.log),
		LeaderID:    n.leaderID,
	}
}

// Propose submits a command to the Raft log if this node is the leader and waits for it
// to be committed and applied (or until ctx is cancelled / leadership is lost).
func (n *Node) Propose(ctx context.Context, command []byte) (uint64, uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, 0, ErrStopped
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, 0, ErrNotLeader
	}

	idx := uint64(len(n.log))
	term := n.currentTerm
	cmdCopy := make([]byte, len(command))
	copy(cmdCopy, command)
	n.log = append(n.log, LogEntry{
		Index:   idx,
		Term:    term,
		Command: cmdCopy,
	})
	if err := n.persistLocked(); err != nil {
		// Roll back uncommitted append on local disk failure.
		n.log = n.log[:idx]
		n.mu.Unlock()
		return 0, 0, err
	}

	waitCh := make(chan error, 1)
	n.waiters[idx] = applyWaiter{term: term, ch: waitCh}
	n.notifyPeersLocked()

	// Single-node cluster commits immediately.
	if len(n.peers) == 0 {
		n.advanceCommitLocked()
	}
	n.mu.Unlock()

	select {
	case <-ctx.Done():
		n.mu.Lock()
		if w, ok := n.waiters[idx]; ok && w.ch == waitCh {
			delete(n.waiters, idx)
		}
		n.mu.Unlock()
		return 0, 0, ctx.Err()
	case <-n.baseCtx.Done():
		return 0, 0, ErrStopped
	case err := <-waitCh:
		if err != nil {
			return 0, 0, err
		}
		return idx, term, nil
	}
}

// ReadIndex verifies leadership with a quorum heartbeat round and waits until the state
// machine has applied up to the captured read index, returning that index.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	term := n.currentTerm
	stopAfter := context.AfterFunc(ctx, func() {
		n.mu.Lock()
		n.commitWaiter.Broadcast()
		n.mu.Unlock()
	})
	defer stopAfter()

	// Ensure at least one current-term entry has committed so commitIndex reflects all prior writes.
	for n.role == Leader && n.currentTerm == term && !n.stopped && n.termCommittedIdx < term {
		if ctx.Err() != nil {
			n.mu.Unlock()
			return 0, ctx.Err()
		}
		n.commitWaiter.Wait()
	}
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}

	readIdx := n.commitIndex
	peers := append([]string(nil), n.peers...)
	prevIdx := uint64(len(n.log) - 1)
	prevTerm := n.log[prevIdx].Term
	n.mu.Unlock()

	if len(peers) > 0 {
		// Confirm leadership via majority heartbeat ack in the same term.
		if !n.confirmQuorumHeartbeat(ctx, term, prevIdx, prevTerm, readIdx, peers) {
			return 0, ErrNotLeader
		}
	}

	// Wait until lastApplied >= readIdx.
	n.mu.Lock()
	defer n.mu.Unlock()
	for n.lastApplied < readIdx && !n.stopped && n.role == Leader && n.currentTerm == term {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		n.commitWaiter.Wait()
	}
	if n.stopped {
		return 0, ErrStopped
	}
	if n.role != Leader || n.currentTerm != term {
		return 0, ErrNotLeader
	}
	return readIdx, nil
}

func (n *Node) confirmQuorumHeartbeat(
	ctx context.Context,
	term, prevIdx, prevTerm, leaderCommit uint64,
	peers []string,
) bool {
	majority := (len(peers)+1)/2 + 1
	acks := 1 // self
	resCh := make(chan bool, len(peers))

	rpcCtx, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout)
	defer cancel()

	for _, peer := range peers {
		go func(p string) {
			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.cfg.ID,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				LeaderCommit: leaderCommit,
			}
			reply, err := n.trans.SendAppendEntries(rpcCtx, p, args)
			if err != nil {
				resCh <- false
				return
			}
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term, "", true)
				n.mu.Unlock()
				resCh <- false
				return
			}
			stillLeader := n.role == Leader && n.currentTerm == term
			n.mu.Unlock()
			resCh <- stillLeader
		}(peer)
	}

	for i := 0; i < len(peers); i++ {
		select {
		case <-ctx.Done():
			return false
		case <-n.baseCtx.Done():
			return false
		case ok := <-resCh:
			if ok {
				acks++
				if acks >= majority {
					return true
				}
			}
		}
	}
	return acks >= majority
}

func (n *Node) lastLogInfoLocked() (uint64, uint64) {
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}

func (n *Node) persistLocked() error {
	return n.storage.Save(PersistedState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	})
}

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	jitter := time.Duration(0)
	if span > 0 {
		jitter = time.Duration(n.rng.Int64N(int64(span) + 1))
	}
	n.electionDeadline = time.Now().Add(n.cfg.ElectionTimeoutMin + jitter)
}

func (n *Node) becomeFollowerLocked(term uint64, leaderID string, persist bool) bool {
	changed := false
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		changed = true
	}
	wasLeader := n.role == Leader
	n.role = Follower
	if leaderID != "" {
		n.leaderID = leaderID
	} else if changed {
		n.leaderID = ""
	}
	if wasLeader {
		for idx, w := range n.waiters {
			w.ch <- ErrNotLeader
			delete(n.waiters, idx)
		}
		n.commitWaiter.Broadcast()
	}
	if changed && persist {
		_ = n.persistLocked()
	}
	n.resetElectionTimerLocked()
	n.logger.Debug("became follower", "term", n.currentTerm, "role", n.role.String())
	return changed
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.ID
	lastIdx := uint64(len(n.log) - 1)
	for _, p := range n.peers {
		n.nextIndex[p] = lastIdx + 1
		n.matchIndex[p] = 0
	}
	if n.cfg.AppendNoOpOnElect {
		noOpIdx := uint64(len(n.log))
		n.log = append(n.log, LogEntry{
			Index: noOpIdx,
			Term:  n.currentTerm,
		})
		_ = n.persistLocked()
	}
	if len(n.peers) == 0 {
		n.advanceCommitLocked()
	}
	n.notifyPeersLocked()
	n.logger.Info("became leader", "term", n.currentTerm, "role", n.role.String(), "lastLogIndex", len(n.log)-1)
}

func (n *Node) notifyPeersLocked() {
	for _, ch := range n.replicateCh {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (n *Node) electionLoop() {
	defer n.wg.Done()
	tick := n.cfg.HeartbeatInterval / 2
	if tick < 2*time.Millisecond {
		tick = 2 * time.Millisecond
	}
	if tick > 25*time.Millisecond {
		tick = 25 * time.Millisecond
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		select {
		case <-n.baseCtx.Done():
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			if n.role != Leader && time.Now().After(n.electionDeadline) {
				n.startElectionLocked()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElectionLocked() {
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.resetElectionTimerLocked()
	_ = n.persistLocked()

	term := n.currentTerm
	lastIdx, lastTerm := n.lastLogInfoLocked()
	peers := append([]string(nil), n.peers...)
	n.logger.Debug("starting election", "term", term, "role", n.role.String())

	if len(peers) == 0 {
		n.becomeLeaderLocked()
		return
	}

	majority := (len(peers)+1)/2 + 1
	var voteMu sync.Mutex
	votes := 1

	for _, peer := range peers {
		n.wg.Add(1)
		go func(p string) {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(n.baseCtx, n.cfg.RPCTimeout)
			defer cancel()

			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			reply, err := n.trans.SendRequestVote(ctx, p, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term, "", true)
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				won := votes >= majority
				voteMu.Unlock()
				if won && n.role == Candidate {
					n.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

// HandleRequestVote processes an incoming RequestVote RPC per Raft Figure 2.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	needPersist := false
	if args.Term > n.currentTerm {
		needPersist = n.becomeFollowerLocked(args.Term, "", false)
	}

	lastIdx, lastTerm := n.lastLogInfoLocked()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	if canVote && upToDate {
		n.votedFor = args.CandidateID
		n.resetElectionTimerLocked()
		_ = n.persistLocked()
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	if needPersist {
		_ = n.persistLocked()
	}

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries processes an incoming AppendEntries RPC per Raft Figure 2 + fast back-off.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	needPersist := false
	if args.Term > n.currentTerm || n.role != Follower {
		needPersist = n.becomeFollowerLocked(args.Term, args.LeaderID, false)
	} else {
		n.leaderID = args.LeaderID
		n.resetElectionTimerLocked()
	}

	// Consistency check at PrevLogIndex.
	if args.PrevLogIndex >= uint64(len(n.log)) {
		if needPersist {
			_ = n.persistLocked()
		}
		return AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: uint64(len(n.log)),
		}
	}
	if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := n.log[args.PrevLogIndex].Term
		conflictIdx := args.PrevLogIndex
		for conflictIdx > 1 && n.log[conflictIdx-1].Term == conflictTerm {
			conflictIdx--
		}
		if needPersist {
			_ = n.persistLocked()
		}
		return AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictTerm:  conflictTerm,
			ConflictIndex: conflictIdx,
		}
	}

	// Safe conflict-only truncation and append (protects against stale/reordered AppendEntries).
	logChanged := false
	for i := 0; i < len(args.Entries); i++ {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx < uint64(len(n.log)) {
			if n.log[idx].Term != args.Entries[i].Term {
				n.log = n.log[:idx]
				n.log = append(n.log, CloneEntries(args.Entries[i:])...)
				logChanged = true
				break
			}
			continue
		}
		n.log = append(n.log, CloneEntries(args.Entries[i:])...)
		logChanged = true
		break
	}
	if needPersist || logChanged {
		_ = n.persistLocked()
	}

	// Advance commitIndex up to the last new entry confirmed by this RPC.
	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCond.Broadcast()
		}
	}

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) replicatorLoop(peer string) {
	defer n.wg.Done()
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	trig := n.replicateCh[peer]
	for {
		select {
		case <-n.baseCtx.Done():
			return
		case <-trig:
			n.sendAppendToPeer(peer)
		case <-ticker.C:
			n.sendAppendToPeer(peer)
		}
	}
}

func (n *Node) sendAppendToPeer(peer string) {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	nextIdx := n.nextIndex[peer]
	if nextIdx < 1 {
		nextIdx = 1
	}
	if nextIdx > uint64(len(n.log)) {
		nextIdx = uint64(len(n.log))
	}
	prevIdx := nextIdx - 1
	prevTerm := n.log[prevIdx].Term
	entries := CloneEntries(n.log[nextIdx:])
	leaderCommit := n.commitIndex
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.baseCtx, n.cfg.RPCTimeout)
	defer cancel()

	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	}
	reply, err := n.trans.SendAppendEntries(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term, "", true)
		return
	}
	if n.role != Leader || n.currentTerm != term {
		return
	}

	if reply.Success {
		match := prevIdx + uint64(len(entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommitLocked()
		if n.nextIndex[peer] <= uint64(len(n.log)-1) {
			select {
			case n.replicateCh[peer] <- struct{}{}:
			default:
			}
		}
		return
	}

	oldNext := n.nextIndex[peer]
	// Fast back-off using follower conflict hints.
	if reply.ConflictTerm == 0 {
		if reply.ConflictIndex < 1 {
			n.nextIndex[peer] = 1
		} else {
			n.nextIndex[peer] = reply.ConflictIndex
		}
	} else {
		foundIdx := uint64(0)
		for i := uint64(len(n.log) - 1); i >= 1; i-- {
			if n.log[i].Term == reply.ConflictTerm {
				foundIdx = i
				break
			}
		}
		if foundIdx > 0 {
			n.nextIndex[peer] = foundIdx + 1
		} else if reply.ConflictIndex >= 1 {
			n.nextIndex[peer] = reply.ConflictIndex
		} else {
			n.nextIndex[peer] = 1
		}
	}
	if n.nextIndex[peer] < oldNext {
		select {
		case n.replicateCh[peer] <- struct{}{}:
		default:
		}
	}
}

// advanceCommitLocked enforces Raft's Figure 8 commit rule:
// a leader may advance commitIndex only by counting replicas for entries in its own currentTerm.
func (n *Node) advanceCommitLocked() {
	majority := (len(n.peers)+1)/2 + 1
	lastIdx := uint64(len(n.log) - 1)
	for idx := lastIdx; idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			continue
		}
		replicas := 1 // self
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				replicas++
			}
		}
		if replicas >= majority {
			n.commitIndex = idx
			n.termCommittedIdx = n.currentTerm
			n.applyCond.Broadcast()
			n.commitWaiter.Broadcast()
			n.notifyPeersLocked()
			break
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for n.lastApplied >= n.commitIndex && !n.stopped {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		nextIdx := n.lastApplied + 1
		entry := n.log[nextIdx]
		var cmdCopy []byte
		if len(entry.Command) > 0 {
			cmdCopy = make([]byte, len(entry.Command))
			copy(cmdCopy, entry.Command)
		}
		msg := ApplyMsg{
			Index:   entry.Index,
			Term:    entry.Term,
			Command: cmdCopy,
			IsNoOp:  len(entry.Command) == 0,
		}
		n.mu.Unlock()

		if n.applyCh != nil {
			select {
			case <-n.baseCtx.Done():
				return
			case n.applyCh <- msg:
			}
		}

		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if nextIdx > n.lastApplied {
			n.lastApplied = nextIdx
		}
		if w, ok := n.waiters[nextIdx]; ok {
			if w.term == entry.Term {
				w.ch <- nil
			} else {
				w.ch <- ErrNotLeader
			}
			delete(n.waiters, nextIdx)
		}
		n.commitWaiter.Broadcast()
		n.mu.Unlock()
	}
}
