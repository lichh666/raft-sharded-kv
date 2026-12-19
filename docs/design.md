# Architecture & Design Deep Dive — `raft-sharded-kv`

This document summarizes the key consistency invariants, per-shard state transitions, concurrency optimizations, and fault-isolation cases verified during system development.

## 1. Per-Shard State Machine & Partial Handoff

To allow unaffected shards to serve requests without blocking on slow or offline peer groups during cluster reconfiguration, each shard maintains an independent lifecycle state bound to configuration number `ConfigNum`:

```mermaid
stateDiagram-v2
    [*] --> NOT_OWNED
    NOT_OWNED --> SERVING: Initial assignment (v1)
    NOT_OWNED --> PULLING: New config assigns shard from Group X
    PULLING --> SERVING: FetchShard succeeds & InstallShard committed in Raft
    SERVING --> BE_PULLING: New config moves shard out to Group Y
    BE_PULLING --> NOT_OWNED: DeleteShard GC RPC received & committed in Raft
    SERVING --> SERVING: Unchanged ownership across configs
```

- **Strict Apply-Time Re-Verification**: Even if a client request passed Leader ownership checks when submitted to Raft, a concurrent reconfiguration may commit earlier in the log. The `apply` loop always re-validates both shard ownership and `SERVING` state at apply time; shards still in `PULLING` return `ErrNotReady` so clients retry cleanly without violating linearizability.
- **Sequential Config Advancement**: A replica group only polls `Config(cur.Num + 1)` once all shards for `cur.Num` have completed migration (`PULLING` / `GC_CLEANUP` cleared), preventing skipped epochs or orphaned shard states.

## 2. Linearizability & At-Most-Once Semantics

- Every write (`Put` / `Append`) carries a unique `(ClientID, SeqNum)` pair.
- Each shard stores its own `lastApplied[ClientID]` deduplication table alongside its key-value map.
- During `FetchShard`, both the shard's key-value pairs and its per-shard deduplication table are deep-copied and transferred atomically.
- If a partitioned stale Leader accepts a write that times out, the client retries on the new Leader with the **same `SeqNum`**. Even if the original log entry later commits or gets overwritten, the state machine guarantees at-most-once execution.

## 3. Concurrency & Throughput Optimizations

1. **Immediate Asynchronous Log Replication (`pkg/raft/raft.go`)**:
   - In the periodic-ticker baseline, a newly persisted entry in `Start()` waited until the next heartbeat/replication tick before being sent to followers.
   - Triggering `rf.replicate(time.Now())` immediately after persistence in `Start()` boosted 10-client concurrent `Append` throughput from **7,310 ops/s** to **13,617 ops/s (+86.3%)** while keeping Raft's quorum commit invariant untouched (verified by all 25 Raft regression tests).
2. **Non-Blocking Event Wakeup (`pkg/shardkv/server.go`, `migration.go`)**:
   - State or config changes send non-blocking signals to `kv.wake`, allowing background monitors to advance pull/GC stages immediately instead of idling for the 45 ms fallback timer.
3. **Batched Lock-Free Cross-Group RPCs**:
   - Migration tasks are grouped by source GID under lock, then executed concurrently by independent goroutines outside the state lock so a partitioned or slow peer group never stalls healthy migrations.
4. **Client Leader & Config Caching (`pkg/shardkv/client.go`)**:
   - Clients cache the last responsive Leader per GID and only refresh cluster configs from `ShardCtrler` upon `ErrWrongGroup`.

## 4. Real Fault Diagnosis Cases

| Observed Symptom | Root Cause | Fix & Verification |
| :--- | :--- | :--- |
| Group 101 owned all shards in v3, yet `Get(d)` blocked indefinitely. | Old Group 100 went offline before handoff; shards 0–3 remained `PULLING` on all 3 replicas of Group 101. | Re-check shard state at apply time and return `ErrNotReady`; once Group 100 recovered, `Get(d)` returned `v0` with zero data loss (`TestHandoffTrace`). |
| Stale isolated Leader accepted an `Append`, causing ~500 ms client stall. | Partitioned Leader could not reach quorum while remaining reachable to clients. | Bounded server-side wait timeout; client switches replicas keeping the original `SeqNum`, guaranteeing single application upon partition heal. |
| Periodic baseline suffered capped short-burst write throughput. | `Start()` relied on periodic ticker loop for follower replication. | Added immediate replication trigger post-persistence; verified +86.3% throughput gain and 0 races under `go test -race`. |
