package kv_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/csneha9902/raftlab/pkg/client"
	"github.com/csneha9902/raftlab/pkg/kv"
	"github.com/csneha9902/raftlab/pkg/raft"
	"github.com/csneha9902/raftlab/pkg/storage"
	"github.com/csneha9902/raftlab/pkg/transport"
)

type simEndpoint struct {
	mu      sync.RWMutex
	net     *transport.SimNetwork
	servers map[string]*kv.Server
}

func (e *simEndpoint) Call(ctx context.Context, nodeID string, cmd kv.Command) (kv.Reply, error) {
	if !e.net.IsNodeUp(nodeID) {
		return kv.Reply{}, errors.New("node down")
	}
	e.mu.RLock()
	srv := e.servers[nodeID]
	e.mu.RUnlock()
	if srv == nil {
		return kv.Reply{}, errors.New("unknown server")
	}
	return srv.Execute(ctx, cmd), nil
}

type kvTestCluster struct {
	net      *transport.SimNetwork
	ids      []string
	nodes    map[string]*raft.Node
	servers  map[string]*kv.Server
	stores   map[string]*storage.MemStorage
	endpoint *simEndpoint
}

func newKVTestCluster(t *testing.T, count int, seed int64, readMode kv.ReadMode) *kvTestCluster {
	t.Helper()
	net := transport.NewSimNetwork(seed)
	ids := make([]string, count)
	for i := 0; i < count; i++ {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}
	c := &kvTestCluster{
		net:     net,
		ids:     ids,
		nodes:   make(map[string]*raft.Node, count),
		servers: make(map[string]*kv.Server, count),
		stores:  make(map[string]*storage.MemStorage, count),
		endpoint: &simEndpoint{
			net:     net,
			servers: make(map[string]*kv.Server, count),
		},
	}

	for _, id := range ids {
		c.stores[id] = storage.NewMemStorage()
		c.startNode(t, id, seed, readMode)
	}

	t.Cleanup(func() {
		for _, id := range ids {
			c.stopNode(id)
		}
		_ = net.Close()
	})
	return c
}

func (c *kvTestCluster) startNode(t *testing.T, id string, seed int64, readMode kv.ReadMode) {
	t.Helper()
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	applyCh := make(chan raft.ApplyMsg, 256)
	cfg := raft.Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		Seed:               seed + int64(id[len(id)-1]),
		AppendNoOpOnElect:  true,
	}
	node, err := raft.NewNode(cfg, c.stores[id], c.net.NodeTransport(id), applyCh)
	if err != nil {
		t.Fatalf("NewNode %s: %v", id, err)
	}
	srv := kv.NewServer(node, applyCh, readMode)
	c.nodes[id] = node
	c.servers[id] = srv
	c.endpoint.mu.Lock()
	c.endpoint.servers[id] = srv
	c.endpoint.mu.Unlock()
	c.net.Register(id, node)
	node.Start()
}

func (c *kvTestCluster) stopNode(id string) {
	c.net.SetNodeUp(id, false)
	if srv, ok := c.servers[id]; ok && srv != nil {
		srv.Close()
		c.servers[id] = nil
	}
	c.endpoint.mu.Lock()
	delete(c.endpoint.servers, id)
	c.endpoint.mu.Unlock()
}

func (c *kvTestCluster) waitLeader(t *testing.T) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if n := c.nodes[id]; n != nil {
				if _, ok := n.State(); ok {
					return id
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no leader elected")
	return ""
}

func TestKVExactOnceDeduplication(t *testing.T) {
	c := newKVTestCluster(t, 3, 11, kv.ReadViaReadIndex)
	leader := c.waitLeader(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Directly execute duplicate Append commands with the same (ClientID, SeqNum).
	cmd := kv.Command{Op: kv.OpAppend, Key: "k", Value: "A", ClientID: 9001, SeqNum: 1}
	for i := 0; i < 3; i++ {
		rep := c.servers[leader].Execute(ctx, cmd)
		if rep.Err != "" {
			t.Fatalf("duplicate Execute %d unexpected err: %s", i, rep.Err)
		}
	}

	// Stale seq must be rejected without mutating state.
	cmd2 := kv.Command{Op: kv.OpAppend, Key: "k", Value: "B", ClientID: 9001, SeqNum: 2}
	if rep := c.servers[leader].Execute(ctx, cmd2); rep.Err != "" {
		t.Fatalf("cmd2 err: %s", rep.Err)
	}
	stale := kv.Command{Op: kv.OpAppend, Key: "k", Value: "Z", ClientID: 9001, SeqNum: 1}
	if rep := c.servers[leader].Execute(ctx, stale); rep.Err != kv.ErrStaleSeq {
		t.Fatalf("expected ErrStaleSeq, got %+v", rep)
	}

	clerk := client.NewClerk(c.ids, c.endpoint)
	got, found, err := clerk.Get(ctx, "k")
	if err != nil || !found || got != "AB" {
		t.Fatalf("expected exactly-once 'AB', got=%q found=%v err=%v", got, found, err)
	}
}

func TestKVReadLinearizabilityAcrossPartition(t *testing.T) {
	for _, mode := range []kv.ReadMode{kv.ReadViaReadIndex, kv.ReadViaLog} {
		name := "ReadViaReadIndex"
		if mode == kv.ReadViaLog {
			name = "ReadViaLog"
		}
		t.Run(name, func(t *testing.T) {
			c := newKVTestCluster(t, 3, 55, mode)
			oldLeader := c.waitLeader(t)

			clerk := client.NewClerk(c.ids, c.endpoint)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			if err := clerk.Put(ctx, "x", "v1"); err != nil {
				t.Fatalf("Put v1: %v", err)
			}

			// Isolate oldLeader; write v2 on majority.
			var maj []string
			for _, id := range c.ids {
				if id != oldLeader {
					maj = append(maj, id)
				}
			}
			c.net.Partition([]string{oldLeader}, maj)

			if err := clerk.Put(ctx, "x", "v2"); err != nil {
				t.Fatalf("Put v2 across failover: %v", err)
			}

			// Isolated oldLeader MUST NOT serve stale "v1" on direct Get.
			staleCtx, staleCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			staleRep := c.servers[oldLeader].Execute(staleCtx, kv.Command{Op: kv.OpGet, Key: "x"})
			staleCancel()
			if staleRep.Err == "" {
				t.Fatalf("isolated old leader served stale read: %+v", staleRep)
			}

			val, found, err := clerk.Get(ctx, "x")
			if err != nil || !found || val != "v2" {
				t.Fatalf("expected linearizable 'v2', got=%q found=%v err=%v", val, found, err)
			}
		})
	}
}

func TestKVIdenticalAppliedSequenceAcrossCrashRestart(t *testing.T) {
	c := newKVTestCluster(t, 3, 88, kv.ReadViaReadIndex)
	leader := c.waitLeader(t)

	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.stopNode(follower)

	clerk := client.NewClerk(c.ids, c.endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for i := 0; i < 10; i++ {
		if err := clerk.Append(ctx, "log", fmt.Sprintf("%d,", i)); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	c.startNode(t, follower, 88, kv.ReadViaReadIndex)

	// Wait for restarted follower to catch up and apply all entries.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m0, h0 := c.servers[leader].SnapshotState()
		m1, h1 := c.servers[follower].SnapshotState()
		if len(h1) == len(h0) && m1["log"] == m0["log"] {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	m0, h0 := c.servers[leader].SnapshotState()
	m1, h1 := c.servers[follower].SnapshotState()
	t.Fatalf("restarted follower state diverged: leader=%v (%d) follower=%v (%d)", m0, len(h0), m1, len(h1))
}
