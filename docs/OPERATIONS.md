<!-- [LAYER: UI] -->
# Master Operations Runbook

Production operations manual for running, monitoring, auditing, and safely shutting down `heav3ns-cache` inside single-GPU and multi-rank LLM / agent inference fleets.

---

## 1. Operational Lifecycle Loop

Every healthy inference worker executing `SharedKvCacheEngine` follows five recurring operational rhythms:

| Cadence | Operation | API Call | Failure Mode Prevented |
|---|---|---|---|
| **Every Request** | Atomic replay or single-flight admission | `shared.admit_or_reuse_settled(req)` | Duplicate prefill compute & retry TOCTOU races |
| **During Long Prefills** | Leader heartbeat renewal | `lease.heartbeat()` | Premature leader reaping on long context windows |
| **Every Completed GPU Step** | Fence advancement & triple-invariant finality | `shared.reconcile_and_settle(completed_fence)` | Masked `junk_pages` retention, stale host restore hints, silent invariant drift |
| **Every 5–15 Seconds** | Stale session reaping & TTL sweep | `shared.reap_expired_sessions(max_idle)` + `disk.sweep_expiry_tracking(...)` | Hung leader follower stalls, orphaned VRAM pins, expired disk bloat |
| **On Speculative Fork Completion** | Multi-hop LCA branch pruning | `shared.reconcile_divergent_branches(winner, &losers)` | Speculative context leaks across parallel agents |
| **On Process Termination** | Zero-UAF graceful drain & persistence | `shared.close_gracefully(fence, snapshot_path)` | DMA UAF on `SlabPool`, missing `.catalog`, lost `H3CONT01` continuations |

---

## 2. Key Telemetry & Alert Thresholds (`EngineTelemetry`)

Inspect `shared.telemetry()`, `shared.snapshot_quote_pool()`, and `engine.copy_gate().stats()`:

| Metric / Signal | Healthy Baseline | Action Threshold | Escalation Playbook |
|---|---|---|---|
| `leaked_pages` (from `FinalityReport`) | Strictly `0` | Any value `> 0` (**P0**) | [PB-001](playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md) |
| `copy_gate.is_poisoned()` | `false` | `true` (**P1 — Fail-Closed**) | [PB-006](playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) |
| `disk.in_backoff()` | `false` | `true` for `> 60s` (**P2**) | [PB-004](playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) |
| `prefill_dedup_hits` + `trunk_dedup_hits` | Rising under concurrent fan-out | `0` during multi-agent burst (**P2**) | [PB-002](playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) |
| `*.ckpt.corrupt` count in L2 directory | `0` on clean host | Rapid growth on live NVMe (**P2**) | [PB-003](playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) |
| `active_session_count()` vs. live requests | `1:1` parity | Sustained drift `> 5%` (**P1**) | [PB-002](playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) |

---

## 3. Startup & Recovery Procedure

1. Acquire directory lock automatically via `DiskStore::open(...)` (`DirectoryLock::acquire`).
2. `scan_directory` validates `.catalog` (`FLRCAT01`) and `.ckpt` (`FLARECKP v3/v4`) records, automatically quarantining any crash-corrupted files (`*.corrupt`) without blocking startup.
3. If using `CompositeStore::new(memory, disk)`, verify `composite.verify_subset_invariant()?`.
4. If persisting agent session DAGs across restarts, load the CRC32-verified continuation vault via `shared.load_continuations(snapshot_path)?`.
5. For tensor-parallel fleets, intersect per-rank recovered records via `agree_sharded_records(...)` before serving requests.

---

## 4. Graceful Shutdown Procedure (Zero UAF / Zero Data Loss)

Never `SIGKILL` a worker holding pinned DMA slabs unless an emergency abort is unavoidable. On `SIGTERM`:
1. Stop accepting new ingress requests.
2. Call `shared.close_gracefully(latest_completed_fence, Some(continuation_snapshot_path))`.
3. Verify `.catalog` and `H3CONT01` snapshot timestamps updated cleanly and no orphaned `.tmp` files remain.

---

## 5. Incident Playbook Routing

- **VRAM / Aliased Snapshot Exhaustion:** [PB-001](playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md)
- **Single-Flight Leader Stall / Suffix Stampede:** [PB-002](playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md)
- **Disk `.ckpt` / `.catalog` Corruption:** [PB-003](playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md)
- **`CompositeStore` / `ENOSPC` / Slab Drift:** [PB-004](playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md)
- **Continuation Tamper / CAS / Divergent Forks:** [PB-005](playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md)
- **DMA Drain Timeout / `CopyEngineGate` Poisoning:** [PB-006](playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md)
