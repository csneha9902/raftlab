package transport

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/csneha9902/raftlab/pkg/raft"
)

func TestNetTransportRoundTripAndClose(t *testing.T) {
	baseG := runtime.NumGoroutine()

	h1 := &stubHandler{voteResp: raft.RequestVoteReply{Term: 4, VoteGranted: true}}
	h2 := &stubHandler{
		voteResp: raft.RequestVoteReply{Term: 5, VoteGranted: true},
		appResp:  raft.AppendEntriesReply{Term: 5, Success: true},
	}

	peers1 := make(map[string]string)
	t1, err := NewNetTransport("127.0.0.1:0", peers1, h1)
	if err != nil {
		t.Fatalf("NewNetTransport t1: %v", err)
	}
	t2, err := NewNetTransport("127.0.0.1:0", map[string]string{"n1": t1.Addr()}, h2)
	if err != nil {
		_ = t1.Close()
		t.Fatalf("NewNetTransport t2: %v", err)
	}

	// Register n2 on t1 via a fresh transport or test t2 -> t1 and reconnect.
	t1.mu.Lock()
	t1.peers["n2"] = t2.Addr()
	t1.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	vr, err := t1.SendRequestVote(ctx, "n2", raft.RequestVoteArgs{Term: 5, CandidateID: "n1"})
	if err != nil || !vr.VoteGranted || vr.Term != 5 {
		t.Fatalf("RequestVote failed: reply=%+v err=%v", vr, err)
	}

	ar, err := t1.SendAppendEntries(ctx, "n2", raft.AppendEntriesArgs{
		Term:         5,
		LeaderID:     "n1",
		PrevLogIndex: 0,
		Entries:      []raft.LogEntry{{Index: 1, Term: 5, Command: []byte("set x=1")}},
	})
	if err != nil || !ar.Success {
		t.Fatalf("AppendEntries failed: reply=%+v err=%v", ar, err)
	}

	// Bidirectional check t2 -> t1
	vr2, err := t2.SendRequestVote(ctx, "n1", raft.RequestVoteArgs{Term: 4, CandidateID: "n2"})
	if err != nil || vr2.Term != 4 {
		t.Fatalf("t2->t1 RequestVote failed: reply=%+v err=%v", vr2, err)
	}

	if err := t1.Close(); err != nil {
		t.Fatalf("t1.Close: %v", err)
	}
	if err := t2.Close(); err != nil {
		t.Fatalf("t2.Close: %v", err)
	}
	waitGoroutinesSettled(t, baseG)
}
