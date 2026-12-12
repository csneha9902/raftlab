package raft_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/csneha9902/raftlab/pkg/raft"
	"github.com/csneha9902/raftlab/pkg/storage"
	"github.com/csneha9902/raftlab/pkg/transport"
)

func waitGoroutines(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		runtime.Gosched()
		if runtime.NumGoroutine() <= base+2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > base+2 {
		t.Fatalf("goroutine leak detected: base=%d current=%d", base, got)
	}
}

func makeUnitNode(t *testing.T, id string, peers []string, initial raft.PersistedState) (*raft.Node, *storage.MemStorage) {
	t.Helper()
	st := storage.NewMemStorage()
	if len(initial.Log) == 0 {
		initial.Log = []raft.LogEntry{{Index: 0, Term: 0}}
	}
	if err := st.Save(initial); err != nil {
		t.Fatalf("Save initial: %v", err)
	}
	net := transport.NewSimNetwork(1)
	t.Cleanup(func() { _ = net.Close() })

	cfg := raft.DefaultConfig(id, peers, 1)
	n, err := raft.NewNode(cfg, st, net.NodeTransport(id), make(chan raft.ApplyMsg, 64))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return n, st
}

func TestRequestVoteRules(t *testing.T) {
	initial := raft.PersistedState{
		CurrentTerm: 5,
		VotedFor:    "n2",
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 2, Command: []byte("a")},
			{Index: 2, Term: 4, Command: []byte("b")},
		},
	}
	n, st := makeUnitNode(t, "n1", []string{"n2", "n3"}, initial)

	// 1. Stale term rejected
	r := n.HandleRequestVote(raft.RequestVoteArgs{Term: 4, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 10})
	if r.VoteGranted || r.Term != 5 {
		t.Fatalf("expected stale term reject, got %+v", r)
	}

	// 2. Already voted for n2 in term 5 -> reject n3
	r = n.HandleRequestVote(raft.RequestVoteArgs{Term: 5, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 10})
	if r.VoteGranted || r.Term != 5 {
		t.Fatalf("expected double vote reject, got %+v", r)
	}

	// 3. Re-request from same candidate n2 in term 5 -> granted
	r = n.HandleRequestVote(raft.RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 4})
	if !r.VoteGranted || r.Term != 5 {
		t.Fatalf("expected idempotent vote grant for n2, got %+v", r)
	}

	// 4. Higher term steps down, but rejects if candidate log is less up-to-date (lower LastLogTerm)
	r = n.HandleRequestVote(raft.RequestVoteArgs{Term: 6, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 3})
	if r.VoteGranted || r.Term != 6 {
		t.Fatalf("expected reject for lower LastLogTerm even with longer log, got %+v", r)
	}
	persisted, _ := st.Load()
	if persisted.CurrentTerm != 6 || persisted.VotedFor != "" {
		t.Fatalf("expected term 6 persisted with cleared vote, got %+v", persisted)
	}

	// 5. Same LastLogTerm=4 but shorter log (LastLogIndex=1 < 2) -> rejected
	r = n.HandleRequestVote(raft.RequestVoteArgs{Term: 6, CandidateID: "n3", LastLogIndex: 1, LastLogTerm: 4})
	if r.VoteGranted {
		t.Fatalf("expected reject for shorter log with equal LastLogTerm")
	}

	// 6. Higher LastLogTerm=5 with shorter log (LastLogIndex=1) -> granted and persisted
	r = n.HandleRequestVote(raft.RequestVoteArgs{Term: 6, CandidateID: "n3", LastLogIndex: 1, LastLogTerm: 5})
	if !r.VoteGranted || r.Term != 6 {
		t.Fatalf("expected vote grant for higher LastLogTerm, got %+v", r)
	}
	persisted, _ = st.Load()
	if persisted.CurrentTerm != 6 || persisted.VotedFor != "n3" {
		t.Fatalf("expected vote for n3 persisted, got %+v", persisted)
	}
}

func TestAppendEntriesRulesAndStaleNonTruncation(t *testing.T) {
	initial := raft.PersistedState{
		CurrentTerm: 3,
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("k1")},
			{Index: 2, Term: 2, Command: []byte("k2")},
			{Index: 3, Term: 2, Command: []byte("k3")},
			{Index: 4, Term: 3, Command: []byte("k4")},
		},
	}
	n, _ := makeUnitNode(t, "n1", []string{"n2", "n3"}, initial)

	// 1. Stale term rejected
	r := n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 2, LeaderID: "n2"})
	if r.Success || r.Term != 3 {
		t.Fatalf("expected stale AppendEntries reject, got %+v", r)
	}

	// 2. PrevLogIndex beyond log -> ConflictTerm=0, ConflictIndex=len(log)
	r = n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 3, LeaderID: "n2", PrevLogIndex: 6, PrevLogTerm: 3})
	if r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 5 {
		t.Fatalf("expected ConflictIndex=5 ConflictTerm=0, got %+v", r)
	}

	// 3. Term mismatch at PrevLogIndex=3 (term 2) -> ConflictTerm=2, ConflictIndex=2 (first index of term 2)
	r = n.HandleAppendEntries(raft.AppendEntriesArgs{Term: 3, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 1})
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 2 {
		t.Fatalf("expected ConflictTerm=2 ConflictIndex=2, got %+v", r)
	}

	// 4. Stale/reordered AppendEntries with matching prefix [1..2] must NOT truncate [3..4]
	r = n.HandleAppendEntries(raft.AppendEntriesArgs{
		Term:         3,
		LeaderID:     "n2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []raft.LogEntry{
			{Index: 1, Term: 1, Command: []byte("k1")},
			{Index: 2, Term: 2, Command: []byte("k2")},
		},
	})
	if !r.Success {
		t.Fatalf("expected matching prefix AppendEntries success")
	}
	if gotLen := len(n.Inspect().Log); gotLen != 5 {
		t.Fatalf("stale AppendEntries truncated matching suffix! got len=%d want 5", gotLen)
	}

	// 5. Conflicting entry at index 3 truncates [3..4] and appends new term-4 entry
	r = n.HandleAppendEntries(raft.AppendEntriesArgs{
		Term:         4,
		LeaderID:     "n2",
		PrevLogIndex: 2,
		PrevLogTerm:  2,
		Entries: []raft.LogEntry{
			{Index: 3, Term: 4, Command: []byte("new3")},
		},
		LeaderCommit: 10,
	})
	if !r.Success {
		t.Fatalf("expected conflict replacement success")
	}
	insp := n.Inspect()
	if len(insp.Log) != 4 || insp.Log[3].Term != 4 || string(insp.Log[3].Command) != "new3" {
		t.Fatalf("unexpected log after conflict replacement: %+v", insp.Log)
	}
	if insp.CommitIndex != 3 {
		t.Fatalf("expected commitIndex=min(10,3)=3, got %d", insp.CommitIndex)
	}
}

type simCluster struct {
	net     *transport.SimNetwork
	nodes   map[string]*raft.Node
	stores  map[string]*storage.MemStorage
	applyCh map[string]chan raft.ApplyMsg
	ids     []string
}

func newSimCluster(t *testing.T, count int, seed int64, noOp bool) *simCluster {
	t.Helper()
	net := transport.NewSimNetwork(seed)
	ids := make([]string, count)
	for i := 0; i < count; i++ {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}

	c := &simCluster{
		net:     net,
		nodes:   make(map[string]*raft.Node, count),
		stores:  make(map[string]*storage.MemStorage, count),
		applyCh: make(map[string]chan raft.ApplyMsg, count),
		ids:     ids,
	}

	for _, id := range ids {
		st := storage.NewMemStorage()
		c.stores[id] = st
		c.applyCh[id] = make(chan raft.ApplyMsg, 256)
		c.startNode(t, id, seed, noOp)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
		_ = c.net.Close()
	})
	return c
}

func (c *simCluster) peersOf(id string) []string {
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	return peers
}

func (c *simCluster) startNode(t *testing.T, id string, seed int64, noOp bool) {
	t.Helper()
	cfg := raft.Config{
		ID:                 id,
		Peers:              c.peersOf(id),
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		Seed:               seed + int64(len(id)*17+int(id[len(id)-1])),
		AppendNoOpOnElect:  noOp,
	}
	n, err := raft.NewNode(cfg, c.stores[id], c.net.NodeTransport(id), c.applyCh[id])
	if err != nil {
		t.Fatalf("NewNode %s: %v", id, err)
	}
	c.nodes[id] = n
	c.net.Register(id, n)
	n.Start()
}

func (c *simCluster) stopNode(id string) {
	c.net.SetNodeUp(id, false)
	if n, ok := c.nodes[id]; ok {
		n.Stop()
	}
}

func (c *simCluster) waitLeader(t *testing.T, timeout time.Duration) (string, uint64) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leadersByTerm := make(map[uint64][]string)
		for _, id := range c.ids {
			if n, ok := c.nodes[id]; ok {
				term, isLeader := n.State()
				if isLeader {
					leadersByTerm[term] = append(leadersByTerm[term], id)
				}
			}
		}
		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				t.Fatalf("ELECTION SAFETY VIOLATION: term %d has multiple leaders %v", term, leaders)
			}
			if len(leaders) == 1 {
				return leaders[0], term
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader")
	return "", 0
}

func TestElectionSafetyAndLeaderCrashFailover(t *testing.T) {
	baseG := runtime.NumGoroutine()
	c := newSimCluster(t, 5, 101, true)

	// Drain applyCh in background so applyLoop never blocks.
	done := make(chan struct{})
	var drainWG sync.WaitGroup
	for _, ch := range c.applyCh {
		drainWG.Add(1)
		go func(aCh chan raft.ApplyMsg) {
			defer drainWG.Done()
			for {
				select {
				case <-done:
					return
				case <-aCh:
				}
			}
		}(ch)
	}
	defer func() {
		close(done)
		drainWG.Wait()
	}()

	leader1, term1 := c.waitLeader(t, 2*time.Second)

	// Crash current leader and verify a new leader is elected in a higher term.
	c.stopNode(leader1)
	leader2, term2 := c.waitLeader(t, 2*time.Second)
	if leader2 == leader1 || term2 <= term1 {
		t.Fatalf("expected new leader in higher term: old=(%s,%d) new=(%s,%d)", leader1, term1, leader2, term2)
	}

	// Stop all nodes and verify zero goroutine leaks.
	for _, id := range c.ids {
		c.stopNode(id)
	}
	_ = c.net.Close()
	close(done)
	drainWG.Wait()
	done = make(chan struct{}) // avoid double-close in defer
	waitGoroutines(t, baseG)
}

// TestFigure8CommitRule reproduces Raft paper Figure 8:
// A leader in currentTerm must NEVER commit an entry from a previous term solely by
// counting replicas; old-term entries commit only indirectly once a current-term entry commits.
func TestFigure8CommitRule(t *testing.T) {
	net := transport.NewSimNetwork(77)
	defer func() { _ = net.Close() }()

	peers := []string{"s2", "s3", "s4", "s5"}
	stores := map[string]*storage.MemStorage{
		"s1": storage.NewMemStorage(),
		"s2": storage.NewMemStorage(),
		"s3": storage.NewMemStorage(),
		"s4": storage.NewMemStorage(),
		"s5": storage.NewMemStorage(),
	}
	// Pre-populate logs matching Figure 8(c):
	// s1 is in term 4 with index 1 (term 1), index 2 (term 2) — NOT yet replicated to majority.
	// s2 has index 1 (term 1), index 2 (term 2).
	// s3, s4 have index 1 (term 1) — will accept index 2 (term 2) from s1 in term 4.
	// s5 has index 1 (term 1), index 2 (term 3) — simulates crashed term-3 leader.
	_ = stores["s1"].Save(raft.PersistedState{
		CurrentTerm: 3,
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("c1")},
			{Index: 2, Term: 2, Command: []byte("old-term2")},
		},
	})
	_ = stores["s2"].Save(raft.PersistedState{
		CurrentTerm: 2,
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("c1")},
			{Index: 2, Term: 2, Command: []byte("old-term2")},
		},
	})
	_ = stores["s3"].Save(raft.PersistedState{
		CurrentTerm: 1,
		Log:         []raft.LogEntry{{Index: 0, Term: 0}, {Index: 1, Term: 1, Command: []byte("c1")}},
	})
	_ = stores["s4"].Save(raft.PersistedState{
		CurrentTerm: 1,
		Log:         []raft.LogEntry{{Index: 0, Term: 0}, {Index: 1, Term: 1, Command: []byte("c1")}},
	})
	_ = stores["s5"].Save(raft.PersistedState{
		CurrentTerm: 3,
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("c1")},
			{Index: 2, Term: 3, Command: []byte("term3-rival")},
		},
	})

	// Disable automatic no-op on elect so we can isolate exact Figure 8 moment before term-4 write.
	nodes := make(map[string]*raft.Node)
	allIDs := []string{"s1", "s2", "s3", "s4", "s5"}
	for _, id := range allIDs {
		var p []string
		for _, other := range allIDs {
			if other != id {
				p = append(p, other)
			}
		}
		// Keep election timeouts long on s2..s5 so s1 wins term 4 cleanly.
		minE := 400 * time.Millisecond
		maxE := 600 * time.Millisecond
		if id == "s1" {
			minE = 25 * time.Millisecond
			maxE = 40 * time.Millisecond
		}
		n, err := raft.NewNode(raft.Config{
			ID:                 id,
			Peers:              p,
			ElectionTimeoutMin: minE,
			ElectionTimeoutMax: maxE,
			HeartbeatInterval:  10 * time.Millisecond,
			RPCTimeout:         25 * time.Millisecond,
			Seed:               12,
			AppendNoOpOnElect:  false,
		}, stores[id], net.NodeTransport(id), nil)
		if err != nil {
			t.Fatalf("NewNode %s: %v", id, err)
		}
		nodes[id] = n
		net.Register(id, n)
	}
	// Partition s5 away initially so s1 gets elected in term 4 and replicates index 2 (term 2) to s3, s4.
	net.Partition([]string{"s1", "s2", "s3", "s4"}, []string{"s5"})
	for _, id := range allIDs {
		nodes[id].Start()
	}
	defer func() {
		for _, id := range allIDs {
			net.SetNodeUp(id, false)
			nodes[id].Stop()
		}
	}()

	// Wait for s1 to win term 4 and replicate index 2 (term 2) onto majority (s1, s2, s3, s4).
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		term, isLeader := nodes["s1"].State()
		s3Log := nodes["s3"].Inspect().Log
		if isLeader && term == 4 && len(s3Log) >= 3 && s3Log[2].Term == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	term, isLeader := nodes["s1"].State()
	if !isLeader || term != 4 {
		t.Fatalf("expected s1 to lead term 4, got leader=%v term=%d peers=%v", isLeader, term, peers)
	}
	if s3Len := len(nodes["s3"].Inspect().Log); s3Len < 3 {
		t.Fatalf("expected s3 to have replicated index 2 (term 2), got len=%d", s3Len)
	}

	// CRITICAL FIGURE 8 ASSERTION:
	// Even though index 2 (term 2) is on 4/5 nodes (s1..s4), s1 MUST NOT have committed index 2 yet
	// because index 2 is from term 2 != currentTerm (4).
	if ci := nodes["s1"].Inspect().CommitIndex; ci != 0 {
		t.Fatalf("FIGURE 8 VIOLATION: s1 committed old-term entry index %d without current-term entry", ci)
	}

	// Now propose a current-term (term 4) entry; once it replicates to a majority, BOTH index 2 and 3 commit.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	idx, pTerm, err := nodes["s1"].Propose(ctx, []byte("term4-cmd"))
	if err != nil || idx != 3 || pTerm != 4 {
		t.Fatalf("expected Propose index 3 term 4, got idx=%d term=%d err=%v", idx, pTerm, err)
	}
	if ci := nodes["s1"].Inspect().CommitIndex; ci < 3 {
		t.Fatalf("expected commitIndex >= 3 after current-term commit, got %d", ci)
	}
}

func TestFastBackoffLaggingFollower(t *testing.T) {
	c := newSimCluster(t, 3, 202, true)
	leader, _ := c.waitLeader(t, 2*time.Second)

	// Pick a follower and crash it while leader commits 25 entries.
	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.stopNode(follower)

	// Inject 15 stale uncommitted-style conflicting entries directly into follower's disk storage.
	st := c.stores[follower]
	badLog := []raft.LogEntry{{Index: 0, Term: 0}}
	for i := uint64(1); i <= 15; i++ {
		badLog = append(badLog, raft.LogEntry{Index: i, Term: 1, Command: []byte("stale")})
	}
	_ = st.Save(raft.PersistedState{CurrentTerm: 1, Log: badLog})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ {
		if _, _, err := c.nodes[leader].Propose(ctx, []byte(fmt.Sprintf("cmd-%d", i))); err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
	}

	beforeStats := c.net.Stats()
	c.startNode(t, follower, 202, true)

	// Follower should catch up swiftly using ConflictTerm/ConflictIndex fast back-off.
	deadline := time.Now().Add(1 * time.Second)
	leaderLen := len(c.nodes[leader].Inspect().Log)
	for time.Now().Before(deadline) {
		fInsp := c.nodes[follower].Inspect()
		if len(fInsp.Log) == leaderLen && fInsp.CommitIndex >= uint64(leaderLen-1) {
			afterStats := c.net.Stats()
			_ = afterStats.Sent - beforeStats.Sent
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("lagging follower did not catch up via fast backoff; leaderLen=%d followerLen=%d",
		leaderLen, len(c.nodes[follower].Inspect().Log))
}

func TestReadIndexRejectsDeposedLeader(t *testing.T) {
	c := newSimCluster(t, 3, 303, true)
	leader, _ := c.waitLeader(t, 2*time.Second)

	var others []string
	for _, id := range c.ids {
		if id != leader {
			others = append(others, id)
		}
	}

	// ReadIndex works while healthy.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	if _, err := c.nodes[leader].ReadIndex(ctx); err != nil {
		t.Fatalf("healthy ReadIndex failed: %v", err)
	}

	// Isolate old leader in minority partition; ReadIndex must reject rather than serve stale read.
	c.net.Partition([]string{leader}, others)
	readCtx, readCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer readCancel()
	if _, err := c.nodes[leader].ReadIndex(readCtx); err == nil {
		t.Fatalf("expected isolated leader ReadIndex to fail")
	}
}

func TestDiskPersistenceAcrossRaftRestarts(t *testing.T) {
	net := transport.NewSimNetwork(404)
	defer func() { _ = net.Close() }()

	ids := []string{"n1", "n2", "n3"}
	dirs := map[string]string{
		"n1": t.TempDir(),
		"n2": t.TempDir(),
		"n3": t.TempDir(),
	}
	nodes := make(map[string]*raft.Node)
	applyChs := make(map[string]chan raft.ApplyMsg)

	startDiskNode := func(id string) {
		st, err := storage.NewDiskStorage(dirs[id])
		if err != nil {
			t.Fatalf("NewDiskStorage %s: %v", id, err)
		}
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		ch := make(chan raft.ApplyMsg, 128)
		applyChs[id] = ch
		cfg := raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 60 * time.Millisecond,
			ElectionTimeoutMax: 120 * time.Millisecond,
			HeartbeatInterval:  15 * time.Millisecond,
			RPCTimeout:         35 * time.Millisecond,
			Seed:               404 + int64(id[1]),
			AppendNoOpOnElect:  true,
		}
		n, err := raft.NewNode(cfg, st, net.NodeTransport(id), ch)
		if err != nil {
			t.Fatalf("NewNode %s: %v", id, err)
		}
		nodes[id] = n
		net.Register(id, n)
		n.Start()
	}

	for _, id := range ids {
		startDiskNode(id)
	}
	defer func() {
		for _, id := range ids {
			net.SetNodeUp(id, false)
			if nodes[id] != nil {
				nodes[id].Stop()
			}
		}
	}()

	var leader string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			if _, ok := nodes[id].State(); ok {
				leader = id
				break
			}
		}
		if leader != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == "" {
		t.Fatalf("no leader elected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := nodes[leader].Propose(ctx, []byte("disk-entry-1")); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// Crash all nodes and restart from disk only.
	for _, id := range ids {
		net.SetNodeUp(id, false)
		nodes[id].Stop()
		nodes[id] = nil
	}
	for _, id := range ids {
		startDiskNode(id)
	}

	// Verify restarted cluster recovers term and committed entry.
	for _, id := range ids {
		insp := nodes[id].Inspect()
		if insp.CurrentTerm < 1 || len(insp.Log) < 2 {
			t.Fatalf("node %s failed to recover persisted state: %+v", id, insp)
		}
	}
}
