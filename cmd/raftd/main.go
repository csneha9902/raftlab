package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/csneha9902/raftlab/pkg/kv"
	"github.com/csneha9902/raftlab/pkg/raft"
	"github.com/csneha9902/raftlab/pkg/storage"
	"github.com/csneha9902/raftlab/pkg/transport"
)

type lazyHandler struct {
	target atomic.Pointer[raft.Node]
}

func (l *lazyHandler) HandleRequestVote(args raft.RequestVoteArgs) raft.RequestVoteReply {
	if n := l.target.Load(); n != nil {
		return n.HandleRequestVote(args)
	}
	return raft.RequestVoteReply{}
}

func (l *lazyHandler) HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	if n := l.target.Load(); n != nil {
		return n.HandleAppendEntries(args)
	}
	return raft.AppendEntriesReply{}
}

func parsePeers(raw string) (map[string]string, []string, error) {
	peers := make(map[string]string)
	var ids []string
	if strings.TrimSpace(raw) == "" {
		return peers, ids, nil
	}
	for _, item := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, nil, fmt.Errorf("invalid peer spec %q (want id=host:port)", item)
		}
		peers[parts[0]] = parts[1]
		ids = append(ids, parts[0])
	}
	return peers, ids, nil
}

func main() {
	var (
		id          = flag.String("id", "n1", "node ID")
		raftAddr    = flag.String("raft-addr", "127.0.0.1:9001", "Raft RPC TCP listen address")
		kvAddr      = flag.String("kv-addr", "127.0.0.1:9101", "KV RPC TCP listen address")
		peersRaw    = flag.String("peers", "", "comma-separated peer list id=host:port")
		dataDir     = flag.String("data-dir", "./data/n1", "directory for durable Raft state")
		electionMin = flag.Duration("election-min", 150*time.Millisecond, "minimum election timeout")
		electionMax = flag.Duration("election-max", 300*time.Millisecond, "maximum election timeout")
		heartbeat   = flag.Duration("heartbeat", 40*time.Millisecond, "leader heartbeat interval")
		rpcTimeout  = flag.Duration("rpc-timeout", 80*time.Millisecond, "per-RPC deadline")
		readModeStr = flag.String("read-mode", "readindex", "read path: readindex or log")
		seed        = flag.Int64("seed", 1, "PRNG seed for election jitter")
		debug       = flag.Bool("debug", false, "enable debug structured logs")
	)
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	peerMap, peerIDs, err := parsePeers(*peersRaw)
	if err != nil {
		logger.Error("invalid peers", "err", err)
		os.Exit(1)
	}

	readMode := kv.ReadViaReadIndex
	if *readModeStr == "log" {
		readMode = kv.ReadViaLog
	}

	store, err := storage.NewDiskStorage(*dataDir)
	if err != nil {
		logger.Error("failed to open disk storage", "err", err)
		os.Exit(1)
	}

	router := &lazyHandler{}
	netTrans, err := transport.NewNetTransport(*raftAddr, peerMap, router)
	if err != nil {
		logger.Error("failed to start raft transport", "err", err)
		os.Exit(1)
	}

	applyCh := make(chan raft.ApplyMsg, 512)
	cfg := raft.Config{
		ID:                 *id,
		Peers:              peerIDs,
		ElectionTimeoutMin: *electionMin,
		ElectionTimeoutMax: *electionMax,
		HeartbeatInterval:  *heartbeat,
		RPCTimeout:         *rpcTimeout,
		Seed:               *seed,
		Logger:             logger,
		AppendNoOpOnElect:  true,
	}
	node, err := raft.NewNode(cfg, store, netTrans, applyCh)
	if err != nil {
		_ = netTrans.Close()
		logger.Error("failed to create raft node", "err", err)
		os.Exit(1)
	}
	router.target.Store(node)

	kvSrv := kv.NewServer(node, applyCh, readMode)
	kvNet, err := kv.NewNetServer(*kvAddr, kvSrv)
	if err != nil {
		kvSrv.Close()
		_ = netTrans.Close()
		logger.Error("failed to start kv server", "err", err)
		os.Exit(1)
	}

	node.Start()
	logger.Info("raftd started", "node", *id, "raft_addr", netTrans.Addr(), "kv_addr", kvNet.Addr(), "read_mode", *readModeStr)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutting down raftd", "node", *id)
	_ = kvNet.Close()
	kvSrv.Close()
	_ = netTrans.Close()
}
