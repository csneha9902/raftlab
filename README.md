# raftlab

[![CI](https://github.com/csneha9902/raftlab/actions/workflows/ci.yml/badge.svg)](https://github.com/csneha9902/raftlab/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

See [docs/DECISIONS.md](docs/DECISIONS.md) for all 9 Architectural Decision Records (`DECISIONS.md`), trade-offs, and rejected alternatives.

---

## 1. Problem

Distributed key-value stores must keep state linearizable and durable even when leaders crash, messages drop or reorder, and networks split into isolated partitions. `raftlab` implements the Raft consensus protocol in Go alongside a seeded fault-injection chaos harness and Porcupine linearizability verifier so every claim is backed by reproducible tests rather than happy-path runs.

---

## 2. Architecture

```mermaid
flowchart LR
    C["Client (Clerk: ClientID + SeqNum)"] -->|Get / Put / Append| KV["pkg/kv (State Machine + Dedup Table)"]
    KV -->|Propose / ReadIndex| R["pkg/raft (Election, Log, Figure 8 Commit, Apply Loop)"]
    R -->|Persist term, vote, log| S["pkg/storage (Atomic Rename + CRC32 + F_FULLFSYNC)"]
    R -->|RPC| T{"pkg/transport.Transport"}
    T -->|Chaos Matrix| SIM["SimNetwork (Drop, Delay, Reorder, Dup, Partition)"]
    T -->|Demo & Bench| NET["NetTransport (net/rpc over TCP)"]
    CH["pkg/chaos (Invariants + Porcupine)"] -.->|Asserts safety & linearizability| KV
    CH -.->|Injects faults| SIM
```

**Prior Art & Credits:** Built from scratch in Go by studying the extended Raft paper (*In Search of an Understandable Consensus Algorithm*, Ongaro & Ousterhout), the public MIT 6.5840 lab specifications, and checked using [Porcupine](https://github.com/anishathalye/porcupine) (`v1.3.1`). `raftlab` adds an explicit `Transport` split (`SimNetwork` vs TCP `NetTransport`), disk crash-point hook verification (`pkg/storage`), a dual linearizability cross-check (`CheckLinearizableCustom`), and a 3-to-5 node real-network cluster CLI (`raftd` / `raftctl`).

---

## 3. Quickstart

```bash
git clone https://github.com/csneha9902/raftlab.git && cd raftlab
ulimit -n 10240 # macOS open-file limit for multi-node/chaos runs
go test -race -short ./...
python3 scripts/cluster_demo.py --nodes 3
```

*(Demo recording: [demo.cast](demo.cast) — play locally with `asciinema play demo.cast` or re-record with `asciinema rec -c "python3 scripts/demo_session.py" demo.cast`.)*

---

## 4. Measured Results

### Chaos Fault Matrix (`pkg/chaos`, 5-node cluster, `go test -race`)

Command: `caffeinate -i go test -race -v -count=1 ./pkg/chaos -runs=100` (commit `66eb5f4`, Go `1.27.5` `darwin/arm64`, base seed `1000`, `ReadIndex` enabled).

| Scenario | Seeded Runs | Passed | Failed | Wall Time (`-race`) | Notes |
| --- | ---: | ---: | ---: | ---: | --- |
| `LeaderCrash` | 100 | 100 | 0 | 34.54s | Repeated leader kills + restarts under 4 concurrent clients |
| `FollowerCrashRestart` | 100 | 100 | 0 | 41.60s | Follower crashes + fast back-off catch-up |
| `MinorityPartition` | 100 | 100 | 0 | 36.58s | 2-vs-3 partition isolating leader; stale `ReadIndex` rejected |
| `PartitionAndHeal` | 100 | 100 | 0 | 49.14s | Alternating random splits and heals |
| `RepeatedRandomCrashes` | 100 | 100 | 0 | 28.15s | Up to 2 simultaneous node crashes + restarts |
| `PacketLossReorderDup` | 100 | 100 | 0 | 31.52s | `DropRate=0.15`, `DupRate=0.20`, `1-7ms` delay + `10ms` reorder jitter |
| **Dual-oracle & adversarial sanity** | 1 | 1 | 0 | 0.34s | Rejects stale-read trace; custom checker matches Porcupine on seed `12345` |

**What the suite missed / did not cover:**
- All 600 chaos runs used in-process `SimNetwork` + `MemStorage` rather than real kernel packet drops (`pfctl`/`tc`) or mid-chaos disk power loss (disk crash points are verified separately in `pkg/storage` across 5 crash hooks and in `TestDiskPersistenceAcrossRaftRestarts`).
- Continuous runs above `runs=100` per scenario were not executed in this baseline.

### 3-Node Loopback Benchmarks (Apple M2, Localhost Only)

Command: `caffeinate -i python3 scripts/bench.py` (commit `a229bb6`, Apple M2, 8.0 GB RAM, `macOS 27.2.1` `arm64`, AC Power, `go1.27.5 darwin/arm64`, warm directory cache, `F_FULLFSYNC` enabled on APFS).

> **Honesty disclaimer:** These numbers are single-machine loopback measurements on an Apple M2 laptop and are **not** comparable to multi-host x86 Linux servers.

| Metric | Reps | Median | Min | Max |
| --- | ---: | ---: | ---: | ---: |
| Leader crash → next committed write | 5 | **460.06 ms** | 202.25 ms | 469.92 ms |
| Crashed node restart → full catch-up (`last_applied >= commit_index`) | 5 | **48.97 ms** | 28.23 ms | 63.79 ms |
| Throughput (`ReadIndex`, 8 clients, 400 mixed ops) | 5 | **111.65 ops/s** | 92.53 ops/s | 154.24 ops/s |
| Latency p50 / p95 (`ReadIndex`) | 5 | **69.73 ms / 116.36 ms** | 58.82 / 75.93 ms | 90.89 / 145.94 ms |
| Throughput (`ReadViaLog`, 8 clients, 400 mixed ops) | 5 | **74.15 ops/s** | 56.13 ops/s | 106.84 ops/s |
| Latency p50 / p95 (`ReadViaLog`) | 5 | **100.06 ms / 136.88 ms** | 70.28 / 96.92 ms | 108.88 / 480.71 ms |

### Bug Journal (Real Defects Found & Fixed)

| # | Symptom | Root Cause | Fix & Verification |
| --- | --- | --- | --- |
| 1 | `ReadIndex` leaked a goroutine waiting on `<-ctx.Done()` whenever `commitWaiter` woke early on normal commits | Inline `go func()` waiting on `ctx.Done()` inside `sync.Cond.Wait()` loop had no unregister mechanism | Replaced with `context.AfterFunc` + `defer stopAfter()` in [pkg/raft/node.go](pkg/raft/node.go) |
| 2 | `NetTransport.Close()` could hang in `wg.Wait()` while peer clients held open TCP connections | `net.Listener.Close()` stops new accepts but leaves active `ServeConn` sockets open | Tracked accepted `net.Conn`s and closed them in `Close()`; verified by `waitGoroutinesSettled` in [pkg/transport/net_test.go](pkg/transport/net_test.go) |
| 3 | Concurrent calls on a shared `Clerk` could submit `SeqNum=2` before `SeqNum=1`, triggering `ErrStaleSeq` retries | `seqNum` incremented atomically without per-session request serialization | Added `reqMu` serialization in [pkg/client/clerk.go](pkg/client/clerk.go) |
| 4 | `golangci-lint` (`errcheck`) failed on `defer d.Close()` in `syncDir` | Directory close error ignored after `d.Sync()` | Explicit `defer func() { _ = d.Close() }()` across `pkg/storage/sync_*.go` |
| 5 | Initial `bench.py` recovery timer polled the cluster-wide `get` endpoint and read the healthy leader instead of the restarted follower | No per-node inspection RPC existed over TCP | Added `KVRPC.Status` + `raftctl -op status` so `bench.py` waits for the restarted node's `last_applied >= target_commit` |
| 6 | Clean-clone verification failed with `cmd/raftd: directory not found` | Unanchored `raftd` and `raftctl` entries in `.gitignore` matched and excluded `cmd/raftd/` and `cmd/raftctl/` | Anchored binary ignores to `/raftd` and `/raftctl` in `.gitignore` and verified clean `git clone` build + demo |

---

## 5. Limitations

- **No log compaction or snapshots:** Raft logs grow unboundedly in memory and on disk; `DiskStorage` rewrites the full state file atomically per `Save()`.
- **No dynamic membership changes:** Cluster node IDs and peer addresses are static at startup.
- **No Byzantine faults or bitrot healing:** Crash-stop/network-fault model only; CRC32 detects corrupted state files (`ErrCorruptState`) rather than repairing them.
- **Simulated network for chaos matrix:** Fault tests run over `SimNetwork`; real-socket runs (`raftd`/`NetTransport`) test loopback failover and throughput without kernel packet shaping.
- **Educational implementation:** Not production-ready.

---

## 6. Reproducing Tests & Benchmarks

```bash
# macOS prerequisites: raise open-file limit and keep machine plugged in / awake
ulimit -n 10240

# 1. Static checks, secret scan, and unit tests (with race detector)
make lint
go test -race -v -count=1 ./pkg/transport ./pkg/storage ./pkg/raft ./pkg/kv ./pkg/client

# 2. Full 100-seed chaos matrix (600 seeded runs + Porcupine linearizability)
caffeinate -i go test -race -v -count=1 ./pkg/chaos -runs=100 -timeout 15m

#    Replay any single seed:
#    go test -race -v ./pkg/chaos -run ^TestChaosLeaderCrash$ -seed=1000 -runs=1

# 3. Real-network 3-node cluster demo & loopback benchmarks
python3 scripts/cluster_demo.py --nodes 3
caffeinate -i python3 scripts/bench.py
```
