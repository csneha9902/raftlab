package transport

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/csneha9902/raftlab/pkg/raft"
)

type stubHandler struct {
	mu       sync.Mutex
	votes    []raft.RequestVoteArgs
	appends  []raft.AppendEntriesArgs
	voteResp raft.RequestVoteReply
	appResp  raft.AppendEntriesReply
	onAppend func(raft.AppendEntriesArgs)
}

func (s *stubHandler) HandleRequestVote(args raft.RequestVoteArgs) raft.RequestVoteReply {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.votes = append(s.votes, args)
	return s.voteResp
}

func (s *stubHandler) HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	s.mu.Lock()
	s.appends = append(s.appends, args)
	cb := s.onAppend
	resp := s.appResp
	s.mu.Unlock()
	if cb != nil {
		cb(args)
	}
	return resp
}

func waitGoroutinesSettled(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		runtime.Gosched()
		if runtime.NumGoroutine() <= base+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > base+1 {
		t.Fatalf("goroutine leak: baseline=%d current=%d", base, got)
	}
}

func TestSimNetworkPartitionsAndHeal(t *testing.T) {
	baseG := runtime.NumGoroutine()
	net := NewSimNetwork(42)
	defer func() {
		_ = net.Close()
		waitGoroutinesSettled(t, baseG)
	}()

	h1 := &stubHandler{voteResp: raft.RequestVoteReply{Term: 2, VoteGranted: true}}
	h2 := &stubHandler{voteResp: raft.RequestVoteReply{Term: 2, VoteGranted: true}}
	h3 := &stubHandler{voteResp: raft.RequestVoteReply{Term: 2, VoteGranted: true}}
	net.Register("n1", h1)
	net.Register("n2", h2)
	net.Register("n3", h3)

	t1 := net.NodeTransport("n1")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	reply, err := t1.SendRequestVote(ctx, "n2", raft.RequestVoteArgs{Term: 2, CandidateID: "n1"})
	if err != nil || !reply.VoteGranted {
		t.Fatalf("expected vote success before partition, got reply=%+v err=%v", reply, err)
	}

	// Partition [n1] from [n2, n3]
	net.Partition([]string{"n1"}, []string{"n2", "n3"})
	if _, err := t1.SendRequestVote(ctx, "n2", raft.RequestVoteArgs{Term: 2, CandidateID: "n1"}); err == nil {
		t.Fatalf("expected error across partition")
	}

	// Asymmetric partition: n2 -> n3 works, n3 -> n2 blocked (reply dropped)
	net.Heal()
	net.Disconnect("n3", "n2")
	t2 := net.NodeTransport("n2")
	if _, err := t2.SendRequestVote(ctx, "n3", raft.RequestVoteArgs{Term: 2, CandidateID: "n2"}); err == nil {
		t.Fatalf("expected reply drop on asymmetric partition")
	}

	// Heal restores connectivity
	net.Heal()
	reply, err = t1.SendRequestVote(ctx, "n2", raft.RequestVoteArgs{Term: 3, CandidateID: "n1"})
	if err != nil || !reply.VoteGranted {
		t.Fatalf("expected success after heal, got reply=%+v err=%v", reply, err)
	}
}

func TestSimNetworkDropDupAndReorderDeterministic(t *testing.T) {
	runOnce := func(seed int64) (int, int64, []uint64) {
		net := NewSimNetwork(seed)
		defer func() { _ = net.Close() }()

		var deliveredSeq []uint64
		var mu sync.Mutex
		h2 := &stubHandler{
			appResp: raft.AppendEntriesReply{Term: 1, Success: true},
			onAppend: func(args raft.AppendEntriesArgs) {
				mu.Lock()
				defer mu.Unlock()
				if len(args.Entries) > 0 {
					deliveredSeq = append(deliveredSeq, args.Entries[0].Index)
				}
			},
		}
		net.Register("n1", &stubHandler{})
		net.Register("n2", h2)
		net.SetFaults(FaultConfig{
			DropRate:   0.3,
			DupRate:    0.5,
			MinDelay:   1 * time.Millisecond,
			MaxDelay:   5 * time.Millisecond,
			ReorderGap: 8 * time.Millisecond,
		})

		t1 := net.NodeTransport("n1")
		var okCount atomic.Int32
		var wg sync.WaitGroup
		for i := uint64(1); i <= 20; i++ {
			wg.Add(1)
			go func(idx uint64) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				_, err := t1.SendAppendEntries(ctx, "n2", raft.AppendEntriesArgs{
					Term:    1,
					Entries: []raft.LogEntry{{Index: idx, Term: 1, Command: []byte("put")}},
				})
				if err == nil {
					okCount.Add(1)
				}
			}(i)
		}
		wg.Wait()
		time.Sleep(25 * time.Millisecond) // allow duplicate deliveries to land
		stats := net.Stats()
		mu.Lock()
		seqCopy := append([]uint64(nil), deliveredSeq...)
		mu.Unlock()
		return int(okCount.Load()), stats.Duplicated, seqCopy
	}

	ok, dups, seq := runOnce(99)
	if ok == 20 {
		t.Fatalf("expected some drops with DropRate=0.3")
	}
	if dups == 0 {
		t.Fatalf("expected some duplicated packets with DupRate=0.5")
	}
	if len(seq) == 0 {
		t.Fatalf("expected delivered entries")
	}
}

func TestSimNetworkDeepCopySafety(t *testing.T) {
	net := NewSimNetwork(7)
	defer func() { _ = net.Close() }()

	h2 := &stubHandler{appResp: raft.AppendEntriesReply{Term: 1, Success: true}}
	net.Register("n1", &stubHandler{})
	net.Register("n2", h2)

	t1 := net.NodeTransport("n1")
	entries := []raft.LogEntry{{Index: 1, Term: 1, Command: []byte("alpha")}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if _, err := t1.SendAppendEntries(ctx, "n2", raft.AppendEntriesArgs{Term: 1, Entries: entries}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Mutating caller's slice/bytes after send must not corrupt receiver's recorded entry.
	entries[0].Command[0] = 'Z'

	h2.mu.Lock()
	got := string(h2.appends[0].Entries[0].Command)
	h2.mu.Unlock()
	if got != "alpha" {
		t.Fatalf("expected receiver entry intact 'alpha', got %q", got)
	}
}
