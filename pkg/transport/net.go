package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/csneha9902/raftlab/pkg/raft"
)

// RaftRPC is the net/rpc-exported adapter wrapping a raft.RPCHandler.
type RaftRPC struct {
	handler raft.RPCHandler
}

func (r *RaftRPC) RequestVote(args raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	*reply = r.handler.HandleRequestVote(args)
	return nil
}

func (r *RaftRPC) AppendEntries(args raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	*reply = r.handler.HandleAppendEntries(args)
	return nil
}

// NetTransport implements raft.Transport over TCP using Go's net/rpc.
type NetTransport struct {
	mu       sync.Mutex
	addr     string
	peers    map[string]string // peerID -> host:port
	clients  map[string]*rpc.Client
	conns    map[net.Conn]struct{}
	listener net.Listener
	server   *rpc.Server
	closed   bool
	wg       sync.WaitGroup
}

// NewNetTransport binds a TCP listener on listenAddr and serves RPCs to handler.
// peers maps peer IDs to TCP addresses ("host:port").
func NewNetTransport(listenAddr string, peers map[string]string, handler raft.RPCHandler) (*NetTransport, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("RaftRPC", &RaftRPC{handler: handler}); err != nil {
		return nil, fmt.Errorf("register rpc service: %w", err)
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", listenAddr, err)
	}

	peersCopy := make(map[string]string, len(peers))
	for k, v := range peers {
		peersCopy[k] = v
	}

	t := &NetTransport{
		addr:     ln.Addr().String(),
		peers:    peersCopy,
		clients:  make(map[string]*rpc.Client),
		conns:    make(map[net.Conn]struct{}),
		listener: ln,
		server:   srv,
	}

	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr returns the bound listener address (useful when listenAddr uses port :0).
func (t *NetTransport) Addr() string {
	return t.addr
}

func (t *NetTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			t.mu.Lock()
			closed := t.closed
			t.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = conn.Close()
			return
		}
		t.conns[conn] = struct{}{}
		t.mu.Unlock()

		t.wg.Add(1)
		go func(c net.Conn) {
			defer t.wg.Done()
			defer func() {
				t.mu.Lock()
				delete(t.conns, c)
				t.mu.Unlock()
				_ = c.Close()
			}()
			t.server.ServeConn(c)
		}(conn)
	}
}

func (t *NetTransport) getOrDialClient(ctx context.Context, peer string) (*rpc.Client, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrClosed
	}
	if c, ok := t.clients[peer]; ok {
		t.mu.Unlock()
		return c, nil
	}
	addr, ok := t.peers[peer]
	t.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unknown peer %q", peer)
	}

	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = c.Close()
		return nil, ErrClosed
	}
	if existing, ok := t.clients[peer]; ok {
		t.mu.Unlock()
		_ = c.Close()
		return existing, nil
	}
	t.clients[peer] = c
	t.mu.Unlock()
	return c, nil
}

func (t *NetTransport) dropClient(peer string, target *rpc.Client) {
	t.mu.Lock()
	cur, ok := t.clients[peer]
	if ok && cur == target {
		delete(t.clients, peer)
	} else {
		target = nil
	}
	t.mu.Unlock()
	if target != nil {
		_ = target.Close()
	}
}

func (t *NetTransport) callRPC(ctx context.Context, peer, method string, args any, reply any) error {
	c, err := t.getOrDialClient(ctx, peer)
	if err != nil {
		return err
	}

	call := c.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		// Evict possibly wedged connection on timeout/cancel.
		t.dropClient(peer, c)
		return ctx.Err()
	case done := <-call.Done:
		if done.Error != nil {
			t.dropClient(peer, c)
			return done.Error
		}
		return nil
	}
}

func (t *NetTransport) SendRequestVote(ctx context.Context, peer string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var reply raft.RequestVoteReply
	err := t.callRPC(ctx, peer, "RaftRPC.RequestVote", args, &reply)
	return reply, err
}

func (t *NetTransport) SendAppendEntries(ctx context.Context, peer string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var reply raft.AppendEntriesReply
	err := t.callRPC(ctx, peer, "RaftRPC.AppendEntries", args, &reply)
	return reply, err
}

// Close closes the listener, all client connections, and waits for serve goroutines to exit.
func (t *NetTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	ln := t.listener
	clients := make([]*rpc.Client, 0, len(t.clients))
	for k, c := range t.clients {
		clients = append(clients, c)
		delete(t.clients, k)
	}
	conns := make([]net.Conn, 0, len(t.conns))
	for c := range t.conns {
		conns = append(conns, c)
		delete(t.conns, c)
	}
	t.mu.Unlock()

	var firstErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			firstErr = err
		}
	}
	for _, c := range clients {
		_ = c.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	t.wg.Wait()
	return firstErr
}
