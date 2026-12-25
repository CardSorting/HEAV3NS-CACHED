<!-- [LAYER: UI] -->
# PB-006: DMA Drain Timeout, Copy-Engine Poisoning & Graceful Shutdown

**Severity:** P1 — DMA Transport Safety & Clean Shutdown  
**Scope:** [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs), [`src/session.rs`](../../src/session.rs), [`specs/CopyEngineGate.tla`](../../specs/CopyEngineGate.tla), [`specs/AsyncTransfer.tla`](../../specs/AsyncTransfer.tla)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| Copy-engine calls immediately fail with `Error::Poisoned` | `engine.copy_gate().is_poisoned() == true` | Unrecoverable DMA / CUDA graph fault triggered `CopyEngineGate::poison(reason)` | Read poison reason from `CopyEngineGate` error / logs |
| Peer graph / H2D stall approaching timeout | `enter_peer_graph` waiting toward `PEER_GRAPH_GATE_TIMEOUT` (120s) | Background offload batch failed to drop `OffloadBatchGuard` or hardware stream wedged | Inspect `copy_gate.stats()` for active offload vs. peer waiters |
| Graceful shutdown blocks or times out | `close_gracefully(drain_timeout)` reports remaining in-flight transfers | Host-to-device or device-to-host DMA worker did not complete before deadline | Check active `AsyncTransferPipeline` inflight count and `DrainGuard<T>` status |
| Multi-rank restore hangs before completion | `MultiRankBarrier` never reaches quorum | One tensor-parallel rank aborted or failed I/O while peers waited | Inspect per-rank errors; abort barrier to release peer ranks |
| Failed inbound restore leaves GPU cache broken | Restore error during H2D copy | Verify Pass 7 fix: failed inbound restores preserve parent GPU checkpoints | Run `engine.cache().verify_invariants()` after restore failure |

```mermaid
flowchart TD
    Start["DMA Stall / CopyEngineGate Fault"] --> Q1{"copy_gate.is_poisoned()\n== true?"}
    Q1 -- "Yes" --> Recycle["FAIL-CLOSED: Stop ingress\nclose_gracefully() -> Recycle worker"]
    Q1 -- "No" --> Q2{"MultiRankBarrier\nquorum stuck?"}
    Q2 -- "Yes" --> AbortB["Inspect failed rank error\nAbort barrier to release peers"]
    Q2 -- "No" --> Q3{"Shutdown drain\nstill inflight?"}
    Q3 -- "Yes" --> Drain["Let DrainGuard<T> leak SlabPool\n(Zero DMA UAF) -> Flush .catalog"]
    Q3 -- "No" --> Verify["Verify copy_gate.stats()\n& reconcile_and_settle(fence)"]
```

---

## Remediation steps

### 1. Diagnose `CopyEngineGate` state and fairness counters

Inspect live gate telemetry without blocking the hot path:

```rust
let gate = engine.copy_gate();
let poisoned = gate.is_poisoned();
let stats = gate.stats();
```

Key verified invariants from [`src/copy_gate.rs`](../../src/copy_gate.rs) and [`specs/CopyEngineGate.tla`](../../specs/CopyEngineGate.tla):
- `MAX_PEER_STREAK_URGENT = 4` — bounds peer graph bursts when urgent H2D restores are waiting.
- `MAX_PEER_STREAK_BACKGROUND = 64` — preserves high GPU peer throughput during normal background D2H offload.
- `URGENT_BACKGROUND_WAVE_DUTY_NUM / URGENT_BACKGROUND_WAVE_DUTY_DEN = 1 / 5` (`MAX_URGENT_BACKGROUND_WAVE_DURATION = 8ms`) — bounds background wave slices when pressure escalates.
- `PEER_GRAPH_GATE_TIMEOUT = 120s` — fail-closed ceiling so a wedged copy queue cannot deadlock the host forever.

### 2. Handle a poisoned `CopyEngineGate` (Fail-Closed Policy)

> [!CAUTION]
> **Never reset or ignore a poisoned `CopyEngineGate`.** Poisoning occurs only when a peer CUDA graph or DMA copy stream enters an unrecoverable state (e.g., dropped guard mid-fault or explicit `PeerGraphGuard::poison(reason)`), meaning subsequent GPU/host DMA addresses cannot be trusted.

Remediation when `gate.is_poisoned() == true`:
1. Stop admitting new sessions to the affected worker process.
2. Execute `close_gracefully` to abort waiting sessions, flush any healthy `.catalog` and `H3CONT01` continuation snapshots to disk, and release host locks.
3. Recycle the GPU worker process so CUDA contexts and pinned `SlabPool` registrations are rebuilt cleanly.

### 3. Execute zero-leak graceful shutdown (`close_gracefully`)

Always terminate `KvCacheEngine` / `SharedKvCacheEngine` via `close_gracefully` rather than hard-dropping active transfers:

```rust
let shutdown = shared_engine.close_gracefully(
    completed_fence,
    Some(Path::new("/var/lib/heav3ns-cache/continuations.h3cont")),
)?;
```

`close_gracefully` guarantees:
1. All active sessions are aborted cleanly with RAII pin release and `Condvar` wakeups.
2. `DrainGuard<T>` prevents raw pinned `SlabPool` memory from being unmapped while an async DMA copy is still in flight (leaking rather than UAF if a transfer cannot drain before drop).
3. `DiskStore::save_catalog()` flushes the `FLRCAT01` fast-boot index.
4. `ContinuationStore::save_snapshot(...)` atomically writes the `H3CONT01` CRC32 vault if a path is provided.

### 4. Recover from a failed inbound restore without parent corruption

If an H2D transfer fails mid-flight (I/O error or `MultiRankBarrier` abort):
- `KvCacheEngine` cancels only the failed inbound publication (`cancel_publication`) and preserves all existing ready parent checkpoints in `PrefixCheckpointCache` (Pass 7 guarantee).
- Subsequent requests sharing the parent prefix immediately hit the intact GPU parent checkpoint without re-prefilling from token 0.

---

## Verification

Run the copy-engine gate, async transfer pipeline, drain guard, multi-rank barrier, and graceful shutdown tests:

```bash
cargo test copy_gate
cargo test transfer
cargo test drain_guard
cargo test close_gracefully
```

Confirm after recovery:
- `engine.copy_gate().is_poisoned()` is `false` on the restarted worker.
- `engine.reconcile_and_settle(fence)?.leaked_pages == 0`.
- Zero `UAF` or dangling slab unmaps under `--release` and `cargo test --no-default-features`.
