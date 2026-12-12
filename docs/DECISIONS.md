# Architectural Decision Records (`DECISIONS.md`)

> **Human-First Ownership & Invariant Boundary:**
> The core consensus and safety mechanisms in `pkg/raft` (`HandleRequestVote`, `HandleAppendEntries`, `advanceCommitLocked` Figure 8 rule, `sendAppendToPeer` fast back-off, `ReadIndex`), `pkg/storage` (atomic write-sync-rename + crash hooks), and `pkg/kv` (single-goroutine `applyLoop` + `(ClientID, SeqNum)` deduplication) follow Figure 2 and Section 8 of Ongaro & Ousterhout directly. AI assistance was used for review, test/chaos harness scaffolding, and documentation checks.

---

## ADR-001: `Transport` Interface with `SimNetwork` and `net/rpc` over TCP

- **Context:** Fault-injection tests need deterministic packet drops, delays, reordering, duplication, and asymmetric partitions across hundreds of seeded runs, while the demo cluster and benchmarks need real loopback/TCP RPCs without duplicating Raft logic.
- **Decision:** Define a single `raft.Transport` interface implemented by `transport.SimNetwork` (in-process) and `transport.NetTransport` (`net/rpc` over TCP).
- **Rejected Alternatives:**
  - *gRPC + Protobuf:* Industry-standard wire format and streaming, but adds `protoc` codegen, generated-file drift, and heavy dependency trees for an educational implementation.
  - *Single TCP transport + `iptables`/`tc` netem:* Real OS network stacks require root privileges, differ sharply between macOS `pfctl` and Linux `tc`, and cannot run 600 seeded chaos histories in under a minute.
- **Trade-offs & Failure Modes:** `net/rpc` uses Go `gob` encoding (Go-only, not cross-language) and lacks built-in HTTP/2 multiplexing. `NetTransport` mitigates head-of-line failures by evicting pooled `*rpc.Client` connections on RPC timeouts or errors and closing all accepted sockets on `Close()`.

---

## ADR-002: Atomic Temp-Write + Rename + `F_FULLFSYNC` Verification on macOS

- **Context:** Raft requires `(currentTerm, votedFor, log[])` to survive power loss before replying to any RPC. On macOS APFS, plain POSIX `fsync(2)` flushes only to the drive cache rather than physical non-volatile media.
- **Decision:** Persist Raft state via temp-file write (CRC32-checksummed binary frame `RFT1`), `syncFile()`, `os.Rename()`, and `syncDir()` behind OS-specific wrappers (`pkg/storage/sync_darwin.go`, `pkg/storage/sync_linux.go`).
- **Rejected Alternatives:**
  - *Direct `os.WriteFile` in place:* A crash mid-write leaves a truncated or torn state file, violating durability.
  - *Raw `syscall.SYS_FCNTL` wrapper bypassing stdlib:* Unnecessary in Go `1.27.5` because inspection of `GOROOT/src/internal/poll/fd_fsync_darwin.go` confirms `os.File.Sync()` already issues `unix.Fcntl(fd.Sysfd, syscall.F_FULLFSYNC, 0)` (falling back to `fsync` only on `ENOTSUP`).
- **Trade-offs & Failure Modes:** Full-state rewrite with `F_FULLFSYNC` on every append/vote is simple and crash-atomic at every write point, but scales as `O(log_len)` per write. Without log compaction/snapshots, write amplification grows linearly with log length (documented in Limitations).

---

## ADR-003: Single-Mutex Consensus State (`Node.mu -> Storage.mu`) vs Actor Event Loop

- **Context:** Raft nodes handle concurrent RPCs, election timers, per-peer replicators, client proposals, and the apply loop. Deadlocks and data races are the most common bugs in Go Raft implementations.
- **Decision:** Protect all Raft consensus state with a single `Node.mu`, document strict acyclic lock order (`Node.mu -> Storage.mu`), and forbid holding `Node.mu` across any network RPC or `applyCh` send.
- **Rejected Alternatives:**
  - *Single actor goroutine multiplexing all events via `select`:* Eliminates locks, but makes synchronous RPC handler responses (`HandleRequestVote`, `HandleAppendEntries`) require per-call reply channels and awkward backpressure handling.
- **Trade-offs & Failure Modes:** Re-checking `n.role == Leader && n.currentTerm == term` after every unlocked RPC is mandatory; missing that check after waking from `SendAppendEntries` or `SendRequestVote` causes stale-term state corruption.

---

## ADR-004: Leader No-Op Entry on Election & Strict Figure 8 Commit Rule

- **Context:** Per Raft Figure 8, a leader must never commit entries from previous terms solely by counting replicas; an old-term entry can still be overwritten by a future leader unless a current-term entry commits after it. Additionally, a newly elected leader does not know the exact `commitIndex` for reads until an entry from its own term commits.
- **Decision:** Enforce `n.log[idx].Term == n.currentTerm` inside `advanceCommitLocked()`, and append a zero-payload no-op entry immediately on `becomeLeaderLocked()` (`AppendNoOpOnElect: true`).
- **Rejected Alternatives:**
  - *Wait for the next client write to commit old-term entries:* Leaves previously committed entries unapplied indefinitely under read-only workloads and stalls `ReadIndex`.
- **Trade-offs & Failure Modes:** Adds 1 extra log index per term change (handled transparently as `IsNoOp` by `applyLoop` without entering `kv.Server.appliedSeq`), and requires a `AppendNoOpOnElect` toggle so unit tests (`TestFigure8CommitRule`) can still isolate pre-no-op Figure 8 states.

---

## ADR-005: `ReadIndex` Quorum Heartbeat Confirmation vs Reads-Through-Log

- **Context:** Serving `Get` directly from a leader's local map violates linearizability when a network partition isolates a deposed leader that has not yet noticed a higher term.
- **Decision:** Default `Get` to `ReadViaReadIndex`: wait until a current-term entry commits, capture `readIdx = commitIndex`, confirm leadership via a majority heartbeat round (`confirmQuorumHeartbeat`), wait until `lastApplied >= readIdx`, and read local KV state. Retain `ReadViaLog` as a configurable baseline for comparison.
- **Rejected Alternatives:**
  - *Leader leases based on wall-clock time:* Violates linearizability if clock drift or OS scheduling pauses (`caffeinate`/VM pauses) exceed the lease margin.
  - *Reads-through-log only:* Simpler (zero extra protocol), but pays disk `F_FULLFSYNC` and log growth for every read.
- **Trade-offs & Failure Modes:** `ReadIndex` still requires `1` network RTT to a majority per read, avoiding disk syncs while remaining safe under arbitrary clock skew and partitions (`TestKVReadLinearizabilityAcrossPartition` and `TestReadIndexRejectsDeposedLeader`).

---

## ADR-006: Exactly-Once Client Semantics via `(ClientID, SeqNum)` Table & Serialized `Clerk`

- **Context:** Retrying `Append` after an RPC timeout or leader crash risks executing the same append twice if the original request already committed.
- **Decision:** Every `Clerk` carries a random 62-bit `ClientID` and monotonically increasing `SeqNum` (serialized per `Clerk` instance with `reqMu`). `kv.Server` stores `lastOp[ClientID] = {SeqNum, CachedReply}` inside the state machine applied in log order.
- **Rejected Alternatives:**
  - *Deduplicating only in the leader's volatile memory:* Lost on leader crash; retries to the new leader would re-apply `Append`.
  - *Storing a set of all seen `(ClientID, SeqNum)` pairs:* Memory grows unboundedly with every request instead of `O(active_clients)`.
- **Trade-offs & Failure Modes:** Retaining only the latest `SeqNum` per `ClientID` keeps memory `O(clients)`, assuming sequential per-session requests (enforced by `Clerk.reqMu`). Out-of-order stale sequence numbers (`SeqNum < rec.seq`) are safely rejected (`ErrStaleSeq`) without mutating state.

---

## ADR-007: Fast Log Back-Off (`ConflictTerm`, `ConflictIndex`) & Stale `AppendEntries` Guard

- **Context:** Decrementing `nextIndex` by 1 per failed `AppendEntries` wastes many RTTs when a restarted follower has dozens of conflicting entries. Meanwhile, reordered `AppendEntries` RPCs with a matching prefix can accidentally truncate a longer valid log if written naively.
- **Decision:** Followers return `(ConflictTerm, ConflictIndex)` on log mismatch; leaders jump past `ConflictTerm` in one RTT per conflicting term. Followers truncate `n.log` **only** when an entry at the same index has a different term.
- **Rejected Alternatives:**
  - *Single-step `nextIndex--` back-off:* Simple, but fails fast-catch-up under realistic lag (`TestFastBackoffLaggingFollower`).
- **Trade-offs & Failure Modes:** Requires careful index bounds (`ConflictIndex >= 1`) so index `0` (sentinel) is never overwritten.

---

## ADR-008: Configurable Timeouts & Seeded `SimNetwork` vs Real-Network Chaos

- **Context:** Chaos tests need 100+ randomized runs per scenario under `-race` on both laptop and slower GitHub Actions runners without becoming flaky or taking hours.
- **Decision:** Expose all Raft timeouts in `raft.Config` (tight ~40–85ms election windows in `pkg/chaos`, standard 150–300ms defaults in `raftd`) and drive `SimNetwork` fault decisions with an explicit `int64` seed.
- **Rejected Alternatives:**
  - *Hardcoded 150–300ms timeouts everywhere:* 600+ seeded runs with real sleeps would exceed CI budgets and invite timing flakes.
- **Trade-offs & Failure Modes:** `SimNetwork` seeds all fault decisions deterministically, while Go's goroutine scheduler remains concurrent; failures are reproduced via `-seed=<N>` + correlated `(node, term, role)` logs rather than claiming single-threaded scheduler determinism.

---

## ADR-009: Dual Linearizability Verification (Porcupine + Custom Backtracking Checker)

- **Context:** Passing a linearizability check with a buggy `Model` creates false confidence.
- **Decision:** Validate every chaos history with `porcupine.CheckOperationsVerbose` (key-partitioned `KVModel`) and cross-check bounded histories against `CheckLinearizableCustom`, asserting both reject adversarial stale-read traces (`TestPorcupineAndCustomCheckerSanity`).
- **Rejected Alternatives:**
  - *Final-state equality checks only:* Misses intermediate stale reads or non-linearizable anomalies that later converge.
- **Trade-offs & Failure Modes:** `CheckLinearizableCustom` is exponential on wide concurrent key windows (`n <= 64` memoized), so Porcupine handles the full chaos matrix while the custom checker acts as an independent model sanity oracle.

---

## Blank-File Invariant Sketch (Interview Checkpoint)

1. **Election Safety:** At most 1 leader per term (`votedFor` persisted once per term; majority quorum `(N/2)+1`).
2. **Log Up-to-Date Rule:** Grant vote iff `args.LastLogTerm > myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)`.
3. **Log Matching:** Same `(index, term)` implies identical prefix `[0..index]` (`PrevLogIndex`/`PrevLogTerm` induction).
4. **Leader Commit Rule (Figure 8):** Advance `commitIndex` to `N` only when `log[N].Term == currentTerm` and `replicas(N) >= majority`.
5. **Linearizable Reads:** Capture `readIdx = commitIndex` after current-term no-op commits, confirm leadership via majority heartbeat acks, wait `lastApplied >= readIdx`.
