# Raft-Sharded-KV: Linearizable Sharded Distributed Key-Value Store in Go

<p align="center">
  <b>English</b> | <a href="./README_zh.md">简体中文</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.22+-00ADD8?logo=go&logoColor=white" alt="Go" />
  <img src="https://img.shields.io/badge/Consensus-Raft-2563EB" alt="Raft" />
  <img src="https://img.shields.io/badge/Race%20Detector-0%20Races-16A34A" alt="Race Free" />
  <img src="https://img.shields.io/badge/License-MIT-blue" alt="License" />
</p>

A fault-tolerant, linearizable, **dynamically sharded distributed key-value storage system** implemented from scratch in Go — spanning **Raft consensus (with log compaction snapshots)**, **single-group linearizable KV (`kvraft`)**, **replicated configuration control plane (`shardctrler`)**, **multi-group sharded KV with online shard migration & garbage collection (`shardkv`)**, and a fault-tolerant **MapReduce engine (`mr`)**.

---

## System Architecture

![Raft-Sharded-KV Architecture](./assets/architecture.png)

### Core Capabilities

1. **Raft Consensus Engine (`pkg/raft`)**
   - Leader election with randomized timeouts and up-to-date log restriction.
   - Fast conflict-term/index log backtracking (`XTerm` / `XIndex` / `XLen`) for rapid recovery under network partitions.
   - Crash-safe state persistence and **log compaction / `InstallSnapshot` RPC**.
   - **Immediate Asynchronous Replication**: Eliminates periodic ticker wait latency by triggering peer replication immediately after `Start()` persists the log entry while preserving strict Raft quorum commit semantics.

2. **Replicated Configuration Control Plane (`pkg/shardctrler`)**
   - Linearizable cluster membership management (`Join`, `Leave`, `Move`, `Query`) backed by its own Raft group.
   - **Deterministic Minimum-Migration Rebalancer (`balance.go`)**: Reassigns the 10 logical shards across active replica groups with minimal shard movement and deterministic tie-breaking by GID across all replicas.

3. **Sharded Key-Value Data Plane (`pkg/shardkv`)**
   - **Per-Shard State Machine**: Tracks shard lifecycle across config versions (`SERVING`, `PULLING`, `BE_PULLING`, `GC_CLEANUP`) so **unaffected shards continue serving reads/writes concurrently even when a source group for another shard is offline** (*Partial Handoff*).
   - **End-to-End Linearizability & Idempotency**: `(ClientID, SeqNum)` duplicate-detection tables are migrated atomically alongside shard key-value maps and snapshotted together to survive restarts and network partitions without duplicate `Append` application.
   - **Asynchronous Shard Garbage Collection**: Once a receiving group commits an installed shard, background workers notify the source group to reclaim migrated data, keeping persisted snapshot footprint strictly bounded.
   - **Concurrency Optimizations**: Non-blocking event channel wakeup (`kv.wake`) paired with 45 ms fallback tick, source-group batched parallel migration outside state locks, and client-side Leader/config caching.

4. **Additional Distributed Modules**
   - **`pkg/kvraft`**: Linearizable single-group Raft-backed KV service with snapshot compaction.
   - **`pkg/mr` & `cmd/mrapps`**: Fault-tolerant MapReduce coordinator and worker framework with task timeout recovery and atomic file output.

---

## Performance Benchmarks & Verification

![Throughput & Suite Runtime Benchmarks](./assets/throughput_benchmark.png)

| Benchmark / Verification Suite | Result | Details |
| :--- | :---: | :--- |
| **Concurrent Write Throughput (`TestThroughput`)** | **13,617 ops/s (+86.3%)** | 10 clients × 1,000 linearizable `Append`s; improved from 7,310 ops/s periodic baseline (`benchmarks/periodic_baseline.patch`) |
| **Full ShardKV 13-Test Suite (3 Rounds)** | **39 / 39 PASS** | Mean wall time **89.60s** (vs. 94.83s baseline), passing `TestChallenge1Delete` (GC cap ≤ 117 KB), `TestChallenge2Unaffected`, `TestChallenge2Partial` |
| **Go Race Detector (`go test -race`)** | **0 Data Races** | Verified across `pkg/mr`, `pkg/shardctrler`, and `pkg/shardkv` (incl. `TestHandoffTrace`) |
| **Raft Regression Suite (2A/2B/2C/2D)** | **25 / 25 PASS** | Full election, unreliable network, crash recovery, and snapshot install coverage |
| **Partial Handoff Trace (`TestHandoffTrace`)** | **PASS (3/3 + `-race`)** | Verified live serving on shards `4–9` while G100 (source of shards `0–3`) is offline |

### Live Partial-Handoff State Trace (`go test -tags lab4trace -v -run '^TestHandoffTrace$' ./pkg/shardkv`)

```text
initial  v1 G100=SSSSS..... G101=.....SSSSS G102=..........
balanced v2 G100=SSSS...... G101=.....SSS.. G102=....S...SS
partial  v3 G100=-          G101=PPPPSSSSSS G102=..........
G100 offline: Get/Append/Get passed on shards 4-9 (18 operations)
shard 0 read pending after 250 ms
recovered v3 G100=.......... G101=SSSSSSSSSS G102=..........
all keys verified: [v0 v1 v2 v3 v4+ v5+ v6+ v7+ v8+ v9+]
--- PASS: TestHandoffTrace (1.28s)
```
*(Legend: `S` = Serving, `P` = Pulling, `.` = Not owned, `-` = Group offline)*

---

## Quick Start

Requires **Go 1.22+** (no external server deployment required; simulated unreliable RPC clusters run in-process).

```bash
# 1. Run MapReduce & ShardCtrler unit tests
go test -count=1 -v ./pkg/mr ./pkg/shardctrler

# 2. Run full ShardKV test suite (including GC & partial-handoff challenges)
go test -count=1 -v -timeout=240s ./pkg/shardkv

# 3. Run with Go race detector (Linux/macOS or Windows with GCC/CGO)
go test -race -count=1 -v -timeout=300s ./pkg/shardctrler ./pkg/shardkv

# 4. Run concurrent write throughput benchmark & partial handoff trace
go test -tags lab4extra -count=1 -v -run '^TestThroughput$' ./pkg/shardkv
go test -tags lab4trace -count=1 -v -run '^TestHandoffTrace$' ./pkg/shardkv

# 5. Run full Raft & KV-Raft regression suites
go test -count=1 -v -timeout=360s ./pkg/raft
go test -count=1 -v -timeout=240s ./pkg/kvraft
```

To reproduce the A/B comparison against the periodic replication baseline:

```bash
git apply benchmarks/periodic_baseline.patch
go test -tags lab4extra -count=1 -v -run '^TestThroughput$' ./pkg/shardkv
git apply -R benchmarks/periodic_baseline.patch
```

---

## Repository Structure

```text
raft-sharded-kv/
├── pkg/
│   ├── raft/           # Raft consensus engine (election, replication, persistence, snapshots)
│   ├── kvraft/         # Linearizable single-group KV store on Raft
│   ├── shardctrler/    # Replicated shard configuration manager & min-migration rebalancer
│   ├── shardkv/        # Multi-group sharded KV store, migration, GC & throughput benchmarks
│   └── mr/             # Fault-tolerant MapReduce coordinator & worker engine
├── internal/           # Simulated RPC (labrpc), gob encoder checks & Porcupine linearizability checker
├── cmd/mrapps/         # MapReduce plugin workloads (WordCount, Indexer, Crash)
├── benchmarks/         # Benchmark summary JSON & A/B baseline diff patch
├── scripts/            # Benchmark chart generator
├── assets/             # Architecture diagram & throughput benchmark plots
├── docs/design.md      # Deep-dive notes on state transitions, linearizability & failure debugging
└── Makefile            # Convenience targets for test suites & benchmarks
```

## Acknowledgements

- The simulated RPC harness (`internal/labrpc`), gob verification wrapper (`internal/labgob`), and Porcupine linearizability model/checker (`internal/porcupine`) originate from the [MIT 6.824 Distributed Systems](https://pdos.csail.mit.edu/6.824/) testing framework.
