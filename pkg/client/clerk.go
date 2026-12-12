package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"time"

	"github.com/csneha9902/raftlab/pkg/kv"
)

// Endpoint abstracts sending a KV Command to a specific node ID.
type Endpoint interface {
	Call(ctx context.Context, nodeID string, cmd kv.Command) (kv.Reply, error)
}

// Clerk is a linearizable, retrying KV client with automatic deduplication.
type Clerk struct {
	reqMu    sync.Mutex
	mu       sync.Mutex
	clientID int64
	seqNum   atomic.Int64
	nodes    []string
	endpoint Endpoint
	leader   int
}

// NewClerk creates a Clerk targeting the given ordered list of node IDs.
func NewClerk(nodes []string, endpoint Endpoint) *Clerk {
	return &Clerk{
		clientID: randomClientID(),
		nodes:    append([]string(nil), nodes...),
		endpoint: endpoint,
	}
}

func randomClientID() int64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	id := int64(binary.BigEndian.Uint64(b[:]) & ((1 << 62) - 1))
	if id == 0 {
		id = 1
	}
	return id
}

// Get returns the current value for key (and whether it exists) with linearizable semantics.
func (c *Clerk) Get(ctx context.Context, key string) (string, bool, error) {
	reply, err := c.do(ctx, kv.OpGet, key, "")
	if err != nil {
		return "", false, err
	}
	return reply.Value, reply.Found, nil
}

// Put sets key to value with exactly-once semantics across retries.
func (c *Clerk) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, kv.OpPut, key, value)
	return err
}

// Append concatenates value onto key's current value with exactly-once semantics across retries.
func (c *Clerk) Append(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, kv.OpAppend, key, value)
	return err
}

func (c *Clerk) do(ctx context.Context, op kv.OpType, key, value string) (kv.Reply, error) {
	if len(c.nodes) == 0 {
		return kv.Reply{}, errors.New("client: no cluster nodes configured")
	}

	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	seq := c.seqNum.Add(1)
	cmd := kv.Command{
		Op:       op,
		Key:      key,
		Value:    value,
		ClientID: c.clientID,
		SeqNum:   seq,
	}

	c.mu.Lock()
	idx := c.leader
	c.mu.Unlock()

	for {
		if ctx.Err() != nil {
			return kv.Reply{}, ctx.Err()
		}

		target := c.nodes[idx]
		reqTimeout := 300 * time.Millisecond
		if dl, ok := ctx.Deadline(); ok {
			if rem := time.Until(dl); rem < reqTimeout {
				reqTimeout = rem
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, reqTimeout)
		reply, err := c.endpoint.Call(callCtx, target, cmd)
		cancel()

		if err == nil && reply.Err == "" {
			c.mu.Lock()
			c.leader = idx
			c.mu.Unlock()
			return reply, nil
		}

		// Use LeaderHint if provided and recognized, otherwise round-robin.
		advanced := false
		if err == nil && reply.LeaderHint != "" && reply.LeaderHint != target {
			for i, id := range c.nodes {
				if id == reply.LeaderHint {
					idx = i
					advanced = true
					break
				}
			}
		}
		if !advanced {
			idx = (idx + 1) % len(c.nodes)
		}

		// Brief backoff only after trying a full cycle so failover settles without spinning CPU.
		if idx == 0 {
			timer := time.NewTimer(15 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return kv.Reply{}, ctx.Err()
			case <-timer.C:
			}
		}
	}
}

// NetEndpoint implements Endpoint over TCP net/rpc to live raftd nodes.
type NetEndpoint struct {
	mu      sync.Mutex
	addrs   map[string]string
	clients map[string]*rpc.Client
}

// NewNetEndpoint creates a TCP net/rpc KV client endpoint.
func NewNetEndpoint(addrs map[string]string) *NetEndpoint {
	cp := make(map[string]string, len(addrs))
	for k, v := range addrs {
		cp[k] = v
	}
	return &NetEndpoint{
		addrs:   cp,
		clients: make(map[string]*rpc.Client),
	}
}

func (e *NetEndpoint) Call(ctx context.Context, nodeID string, cmd kv.Command) (kv.Reply, error) {
	c, err := e.getOrDial(ctx, nodeID)
	if err != nil {
		return kv.Reply{}, err
	}
	var reply kv.Reply
	call := c.Go("KVRPC.Execute", cmd, &reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		e.drop(nodeID, c)
		return kv.Reply{}, ctx.Err()
	case done := <-call.Done:
		if done.Error != nil {
			e.drop(nodeID, c)
			return kv.Reply{}, done.Error
		}
		return reply, nil
	}
}

func (e *NetEndpoint) getOrDial(ctx context.Context, nodeID string) (*rpc.Client, error) {
	e.mu.Lock()
	if c, ok := e.clients[nodeID]; ok {
		e.mu.Unlock()
		return c, nil
	}
	addr, ok := e.addrs[nodeID]
	e.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unknown node %q", nodeID)
	}
	conn, err := (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	e.mu.Lock()
	if existing, ok := e.clients[nodeID]; ok {
		e.mu.Unlock()
		_ = c.Close()
		return existing, nil
	}
	e.clients[nodeID] = c
	e.mu.Unlock()
	return c, nil
}

func (e *NetEndpoint) drop(nodeID string, target *rpc.Client) {
	e.mu.Lock()
	if cur, ok := e.clients[nodeID]; ok && cur == target {
		delete(e.clients, nodeID)
	} else {
		target = nil
	}
	e.mu.Unlock()
	if target != nil {
		_ = target.Close()
	}
}

// Status queries a node's Raft inspection metadata over TCP net/rpc.
func (e *NetEndpoint) Status(ctx context.Context, nodeID string) (kv.NodeStatus, error) {
	c, err := e.getOrDial(ctx, nodeID)
	if err != nil {
		return kv.NodeStatus{}, err
	}
	var st kv.NodeStatus
	call := c.Go("KVRPC.Status", struct{}{}, &st, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		e.drop(nodeID, c)
		return kv.NodeStatus{}, ctx.Err()
	case done := <-call.Done:
		if done.Error != nil {
			e.drop(nodeID, c)
			return kv.NodeStatus{}, done.Error
		}
		return st, nil
	}
}

// Close shuts down all cached client connections.
func (e *NetEndpoint) Close() error {
	e.mu.Lock()
	clients := make([]*rpc.Client, 0, len(e.clients))
	for k, c := range e.clients {
		clients = append(clients, c)
		delete(e.clients, k)
	}
	e.mu.Unlock()
	for _, c := range clients {
		_ = c.Close()
	}
	return nil
}
