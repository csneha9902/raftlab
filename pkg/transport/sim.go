package transport

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/csneha9902/raftlab/pkg/raft"
)

var (
	ErrNodeDown    = errors.New("transport: node unreachable or down")
	ErrNetworkDrop = errors.New("transport: message dropped by fault injector")
	ErrClosed      = errors.New("transport: network closed")
)

// FaultConfig configures link-level fault injection for SimNetwork.
type FaultConfig struct {
	DropRate   float64       // Probability [0, 1] of dropping request or reply
	DupRate    float64       // Probability [0, 1] of delivering a duplicate request RPC
	MinDelay   time.Duration // Minimum one-way latency
	MaxDelay   time.Duration // Maximum one-way latency (jitter > 0 induces reordering)
	ReorderGap time.Duration // Extra bounded jitter added randomly to force out-of-order arrivals
}

// Stats records packet delivery counters on SimNetwork.
type Stats struct {
	Sent       int64
	Delivered  int64
	Dropped    int64
	Duplicated int64
}

type linkKey struct {
	from string
	to   string
}

// SimNetwork is an in-process, seed-reproducible fault-injecting RPC network.
type SimNetwork struct {
	mu          sync.Mutex
	rng         *rand.Rand
	handlers    map[string]raft.RPCHandler
	up          map[string]bool
	blockedLink map[linkKey]bool
	faults      FaultConfig
	closed      bool
	closeCh     chan struct{}
	wg          sync.WaitGroup

	sent       atomic.Int64
	delivered  atomic.Int64
	dropped    atomic.Int64
	duplicated atomic.Int64
}

// NewSimNetwork creates a fault-injecting simulated network driven by seed.
func NewSimNetwork(seed int64) *SimNetwork {
	return &SimNetwork{
		rng:         rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x9e3779b97f4a7c15)),
		handlers:    make(map[string]raft.RPCHandler),
		up:          make(map[string]bool),
		blockedLink: make(map[linkKey]bool),
		closeCh:     make(chan struct{}),
	}
}

// SetFaults updates the global fault injection configuration.
func (n *SimNetwork) SetFaults(cfg FaultConfig) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults = cfg
}

// Register attaches or replaces a node handler and marks the node up.
func (n *SimNetwork) Register(nodeID string, h raft.RPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[nodeID] = h
	n.up[nodeID] = true
}

// SetNodeUp marks a node up or down (simulating crash/stop without wiping partitions).
func (n *SimNetwork) SetNodeUp(nodeID string, isUp bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.up[nodeID] = isUp
	if !isUp {
		delete(n.handlers, nodeID)
	}
}

// IsNodeUp reports whether nodeID is currently marked running on the simulated network.
func (n *SimNetwork) IsNodeUp(nodeID string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.closed && n.up[nodeID]
}

// Disconnect blocks directed traffic from src to dst.
func (n *SimNetwork) Disconnect(src, dst string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLink[linkKey{from: src, to: dst}] = true
}

// DisconnectBidirectional blocks traffic in both directions between a and b.
func (n *SimNetwork) DisconnectBidirectional(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLink[linkKey{from: a, to: b}] = true
	n.blockedLink[linkKey{from: b, to: a}] = true
}

// Partition splits nodes into isolated groups; nodes in different groups cannot communicate.
func (n *SimNetwork) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLink = make(map[linkKey]bool)
	for i := range groups {
		for j := range groups {
			if i == j {
				continue
			}
			for _, a := range groups[i] {
				for _, b := range groups[j] {
					n.blockedLink[linkKey{from: a, to: b}] = true
				}
			}
		}
	}
}

// Heal removes all link partitions.
func (n *SimNetwork) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedLink = make(map[linkKey]bool)
}

// Stats returns a snapshot of network packet counters.
func (n *SimNetwork) Stats() Stats {
	return Stats{
		Sent:       n.sent.Load(),
		Delivered:  n.delivered.Load(),
		Dropped:    n.dropped.Load(),
		Duplicated: n.duplicated.Load(),
	}
}

// NodeTransport returns a Transport bound to a specific source node ID.
func (n *SimNetwork) NodeTransport(nodeID string) *SimNodeTransport {
	return &SimNodeTransport{
		net:    n,
		nodeID: nodeID,
	}
}

// Close marks the network closed and waits for in-flight simulated RPCs to drain.
func (n *SimNetwork) Close() error {
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		close(n.closeCh)
	}
	n.mu.Unlock()
	n.wg.Wait()
	return nil
}

type simDecision struct {
	closed     bool
	dropReq    bool
	dropReply  bool
	dupReq     bool
	reqDelay   time.Duration
	replyDelay time.Duration
	dupDelay   time.Duration
	handler    raft.RPCHandler
}

func (n *SimNetwork) planRPC(from, to string) simDecision {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed {
		return simDecision{closed: true}
	}
	if !n.up[from] || !n.up[to] || n.blockedLink[linkKey{from: from, to: to}] {
		return simDecision{dropReq: true}
	}
	h, ok := n.handlers[to]
	if !ok || h == nil {
		return simDecision{dropReq: true}
	}

	d := simDecision{handler: h}
	if n.faults.DropRate > 0 && n.rng.Float64() < n.faults.DropRate {
		d.dropReq = true
		return d
	}
	if n.faults.DropRate > 0 && n.rng.Float64() < n.faults.DropRate {
		d.dropReply = true
	}
	// If return link is partitioned or sender died, reply cannot arrive.
	if n.blockedLink[linkKey{from: to, to: from}] {
		d.dropReply = true
	}

	d.reqDelay = n.sampleDelayLocked()
	d.replyDelay = n.sampleDelayLocked()
	if n.faults.DupRate > 0 && n.rng.Float64() < n.faults.DupRate {
		d.dupReq = true
		d.dupDelay = d.reqDelay + n.sampleDelayLocked() + time.Millisecond
	}
	return d
}

func (n *SimNetwork) sampleDelayLocked() time.Duration {
	delay := n.faults.MinDelay
	if n.faults.MaxDelay > n.faults.MinDelay {
		span := n.faults.MaxDelay - n.faults.MinDelay
		delay += time.Duration(n.rng.Int64N(int64(span) + 1))
	}
	if n.faults.ReorderGap > 0 && n.rng.IntN(3) == 0 {
		delay += time.Duration(n.rng.Int64N(int64(n.faults.ReorderGap) + 1))
	}
	return delay
}

func (n *SimNetwork) isReachableReply(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false
	}
	return n.up[from] && n.up[to] && !n.blockedLink[linkKey{from: to, to: from}]
}

func (n *SimNetwork) sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return false
		case <-n.closeCh:
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-n.closeCh:
		return false
	case <-timer.C:
		return true
	}
}

// SimNodeTransport implements raft.Transport for one node on a SimNetwork.
type SimNodeTransport struct {
	net    *SimNetwork
	nodeID string
}

func (t *SimNodeTransport) SendRequestVote(ctx context.Context, peer string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	return sendSimRPC(ctx, t.net, t.nodeID, peer, func(h raft.RPCHandler) raft.RequestVoteReply {
		return h.HandleRequestVote(args)
	})
}

func (t *SimNodeTransport) SendAppendEntries(ctx context.Context, peer string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	clonedArgs := args
	clonedArgs.Entries = raft.CloneEntries(args.Entries)
	return sendSimRPC(ctx, t.net, t.nodeID, peer, func(h raft.RPCHandler) raft.AppendEntriesReply {
		// Each delivery gets its own deep copy to prevent shared-slice races across retries/dups.
		req := clonedArgs
		req.Entries = raft.CloneEntries(clonedArgs.Entries)
		return h.HandleAppendEntries(req)
	})
}

// Close is a no-op for an individual node transport; SimNetwork.Close shuts down the fabric.
func (t *SimNodeTransport) Close() error {
	return nil
}

func sendSimRPC[Resp any](
	ctx context.Context,
	net *SimNetwork,
	from, to string,
	invoke func(raft.RPCHandler) Resp,
) (Resp, error) {
	var zero Resp
	net.sent.Add(1)

	plan := net.planRPC(from, to)
	if plan.closed {
		return zero, ErrClosed
	}
	if plan.dropReq {
		net.dropped.Add(1)
		// Wait briefly or until ctx cancels so dropped RPCs resemble network timeouts.
		net.sleepCtx(ctx, plan.reqDelay)
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, ErrNodeDown
	}

	if plan.dupReq {
		net.duplicated.Add(1)
		net.wg.Add(1)
		go func(h raft.RPCHandler, delay time.Duration) {
			defer net.wg.Done()
			if !net.sleepCtx(context.Background(), delay) {
				return
			}
			// Re-check node up before duplicate delivery.
			net.mu.Lock()
			ok := !net.closed && net.up[to] && !net.blockedLink[linkKey{from: from, to: to}]
			curH := net.handlers[to]
			net.mu.Unlock()
			if ok && curH != nil {
				_ = invoke(curH)
			}
		}(plan.handler, plan.dupDelay)
	}

	type result struct {
		resp Resp
		err  error
	}
	ch := make(chan result, 1)

	net.wg.Add(1)
	go func() {
		defer net.wg.Done()
		if !net.sleepCtx(ctx, plan.reqDelay) {
			ch <- result{err: ctx.Err()}
			return
		}
		net.mu.Lock()
		ok := !net.closed && net.up[to] && !net.blockedLink[linkKey{from: from, to: to}]
		curH := net.handlers[to]
		net.mu.Unlock()
		if !ok || curH == nil {
			net.dropped.Add(1)
			ch <- result{err: ErrNodeDown}
			return
		}
		net.delivered.Add(1)
		resp := invoke(curH)

		if plan.dropReply || !net.isReachableReply(from, to) {
			net.dropped.Add(1)
			ch <- result{err: ErrNetworkDrop}
			return
		}
		if !net.sleepCtx(ctx, plan.replyDelay) {
			ch <- result{err: ctx.Err()}
			return
		}
		if !net.isReachableReply(from, to) {
			net.dropped.Add(1)
			ch <- result{err: ErrNetworkDrop}
			return
		}
		ch <- result{resp: resp}
	}()

	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case res := <-ch:
		return res.resp, res.err
	}
}
