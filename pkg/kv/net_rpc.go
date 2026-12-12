package kv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// NodeStatus summarizes Raft and KV progress for diagnostics and benchmarks.
type NodeStatus struct {
	ID          string `json:"id"`
	Role        string `json:"role"`
	Term        uint64 `json:"term"`
	CommitIndex uint64 `json:"commit_index"`
	LastApplied uint64 `json:"last_applied"`
	LogLen      int    `json:"log_len"`
}

// KVRPC exposes Server.Execute and Server.Status over Go net/rpc for real-network clusters.
type KVRPC struct {
	server *Server
}

func (k *KVRPC) Execute(cmd Command, reply *Reply) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	*reply = k.server.Execute(ctx, cmd)
	return nil
}

func (k *KVRPC) Status(_ struct{}, status *NodeStatus) error {
	insp := k.server.raft.Inspect()
	*status = NodeStatus{
		ID:          insp.ID,
		Role:        insp.Role.String(),
		Term:        insp.CurrentTerm,
		CommitIndex: insp.CommitIndex,
		LastApplied: insp.LastApplied,
		LogLen:      len(insp.Log),
	}
	return nil
}

// NetServer serves KV RPCs over TCP for one cluster node.
type NetServer struct {
	mu       sync.Mutex
	addr     string
	listener net.Listener
	rpcSrv   *rpc.Server
	conns    map[net.Conn]struct{}
	closed   bool
	wg       sync.WaitGroup
}

// NewNetServer binds listenAddr and serves KV requests to srv.
func NewNetServer(listenAddr string, srv *Server) (*NetServer, error) {
	rs := rpc.NewServer()
	if err := rs.RegisterName("KVRPC", &KVRPC{server: srv}); err != nil {
		return nil, fmt.Errorf("register KVRPC: %w", err)
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	ns := &NetServer{
		addr:     ln.Addr().String(),
		listener: ln,
		rpcSrv:   rs,
		conns:    make(map[net.Conn]struct{}),
	}
	ns.wg.Add(1)
	go ns.acceptLoop()
	return ns, nil
}

// Addr returns the bound TCP listener address.
func (ns *NetServer) Addr() string {
	return ns.addr
}

func (ns *NetServer) acceptLoop() {
	defer ns.wg.Done()
	for {
		conn, err := ns.listener.Accept()
		if err != nil {
			ns.mu.Lock()
			closed := ns.closed
			ns.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		ns.mu.Lock()
		if ns.closed {
			ns.mu.Unlock()
			_ = conn.Close()
			return
		}
		ns.conns[conn] = struct{}{}
		ns.mu.Unlock()

		ns.wg.Add(1)
		go func(c net.Conn) {
			defer ns.wg.Done()
			defer func() {
				ns.mu.Lock()
				delete(ns.conns, c)
				ns.mu.Unlock()
				_ = c.Close()
			}()
			ns.rpcSrv.ServeConn(c)
		}(conn)
	}
}

// Close shuts down the KV TCP listener and active client connections.
func (ns *NetServer) Close() error {
	ns.mu.Lock()
	if ns.closed {
		ns.mu.Unlock()
		return nil
	}
	ns.closed = true
	ln := ns.listener
	conns := make([]net.Conn, 0, len(ns.conns))
	for c := range ns.conns {
		conns = append(conns, c)
		delete(ns.conns, c)
	}
	ns.mu.Unlock()

	var firstErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			firstErr = err
		}
	}
	for _, c := range conns {
		_ = c.Close()
	}
	ns.wg.Wait()
	return firstErr
}
