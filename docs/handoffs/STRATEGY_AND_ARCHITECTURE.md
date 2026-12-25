<!-- [LAYER: UI] -->
<!-- [DOC-VERSION: v1.0.0] -->
# Passes 1–7 — Ceiling-Raising Strategy & Architecture Doctrine

<p align="center">
  <a href="README.md">Handoffs Hub</a> ·
  <a href="ENGINEERING_HANDOFF_DOCKET.md">Engineering Docket</a> ·
  <a href="AGENT_HANDOFF.md">Agent Handoff</a> ·
  <a href="STAKEHOLDER_HANDOFF.md">Stakeholder Handoff</a> ·
  <a href="../visuals/VISUAL_GUIDE.md">Visual Guide</a>
</p>

This strategy document records **why each architectural ceiling existed** across the salvaged Hyperflare KV-cache codebase, **how Passes 1–7 raised every ceiling structurally without monkey patches**, and **which mechanical tests prove each ceiling is permanently broken**.

---

## 1. Pass-by-Pass Ceiling Analysis & Structural Resolutions

| Pass | Ceiling Identified | Root Cause | Structural Resolution | Verification Proof |
| :---: | :--- | :--- | :--- | :--- |
| **Pass 1–2** | KV-cache algorithms locked inside a monolithic serving engine (`tokio`, `tonic`, `prost`, HTTP/gRPC) | Serving, tokenization, and RPC layers intertwined with prefix trees, codecs, and TLA+ protocols | Distilled 15 cohesive Rust modules (`21,947` LOC), 2 lossless codecs (`ZKV1`/`GKV1`), 8 TLA+ specs, and 6 pure trait seams with strictly 4 core crates | `cargo test` & `--no-default-features` baseline green |
| **Pass 3** | Single-threaded engine lacked multi-rank transfer framing, panic-safe sessions, and branch pruning | `transfer.rs` not yet salvaged; raw `KvCacheEngine` leaked pins on worker panic and lacked CAS/reconciliation | Salvaged `AsyncTransferPipeline`, `MultiRankBarrier`, `SliceLayout`, `WindowCoverage`, `ExportChain`; built `SharedKvCacheEngine`, RAII `SessionLease`, `compare_and_swap`, `reconcile_divergent_branches`, `reap_expired_sessions` | `multithreaded_shared_engine_raii_session_lease_panic_and_chaos` |
| **Pass 4** | $O(N)$ prefix lookup, busy-spin waits, missing disk codec/replication, OOM length headers, NaN rates | Linear scan over GPU checkpoints; no shared-trunk coalescing; unguarded length prefixes and float samples | Built $O(L/64)$ GPU bucket lookup, shared-trunk coalescing (`160 -> 48` pages), zero-spin `Condvar` `wait_until_ready`, `DiskStore` codec + multi-rank + `.catalog` + `v4` byte-window coalescing, async-fence `pending_own_checkpoint`, OOM pre-alloc guards, NaN/Inf `Rate` sanitization, bounds-checked `InMemoryKvBackend` | `shared_trunk_coalescing_8_diverging_subagents_*`, `red_team_gpu_bucket_lookup_*`, `red_team_bounds_dos_*` |
| **Pass 5** | Post-trunk suffix stampedes; delta spill parent cannibalization; volatile continuation DAG; shallow LCA | Single-stage trunk wakeup released identical suffixes concurrently; disk eviction lacked self-parent pinning; continuations lived only in RAM | Built 2-stage hierarchical single-flight (`claim_post_wait_execution` / `claim_remaining_prefill` / `wait_until_claimed`: **`96 -> 32` pages**, `0` dup trunk/suffix), `HostStore::on_compacted`, `CompositeStore` self-parent pinning + post-order cascade, durable CRC32 `H3CONT01` vault, multi-hop `find_common_ancestor` pruning, malformed rANS32 bounds checks | `hierarchical_multi_stage_single_flight_*`, `continuation_snapshot_persistence_*`, `nested_multi_hop_lca_*` |
| **Pass 6** | Aliased KV writes threatening snapshot tails; retry TOCTOU races; DMA unmap UAF risk; $O(N)$ branch evict | KV-first allocation encroached on aliased tail; check-then-act retries; raw `SlabPool` drop on active DMA; un-offered intermediate compaction blindspot | Built snapshot-first `allocate_snapshot_preserving_pages` + unaliased-first `allocate_writable_pages`, exact host hits + `require_uncached_tail_token` + `lookup_below` + Stage-2 `join_matching_inbound` + Stage-4 `RestoreProfitability`, atomic $O(1)$ `admit_or_reuse_settled`, `compacted_ancestors_for`, bucketized $O(\sum L_h/64)$ `evict_branch`, leak-over-UAF `DrainGuard<T>`, `agree_sharded_records`, `close_gracefully` | `pass6_aliased_vram_*`, `pass6_exact_host_hit_*`, `pass6_idempotent_*`, `pass6_drain_guard_*` |
| **Pass 7** | Single corrupt `.ckpt` aborted cold startup; failed L1 offload leaked `SlabPool` slots; stale `offered_keys`; failed inbound restore risked GPU parent | Fail-stop `scan_directory`; non-transactional L1 error path; missing eviction cleanup on `offered_keys`; missing orchestrator inspection helpers | Made `scan_directory` self-healing (`.corrupt` quarantine + `.tmp` rollback), enforced atomic `MemoryStore` slot rollback, cleared `offered_keys` on eviction, preserved GPU parent checkpoints on failed inbound restores, added `is_covered_endpoint` + `inspect_session` / `plan_session_cuts` / `snapshot_quote_pool` / `select_demotable_checkpoints` / `commit_page_migration` | `pass7_self_healing_*`, `pass7_memory_store_atomic_slot_rollback_*`, `pass7_failed_inbound_*`, `pass7_orchestrator_*` |

---

## 2. Core Architectural Doctrines Enforced

1. **Never Hold Metadata Locks Across Compute or DMA:** `SharedKvCacheEngine` transitions single-flight and pin state inside its `Mutex`, releases it immediately, and runs GPU prefill, codec encoding, disk I/O, and `CopyEngineGate` / `MultiRankBarrier` waits completely outside the lock.
2. **Producer-Before-Consumer Invariant Repair:** Allocator safety lives in `AliasedPagePool`, subset containment lives in `CompositeStore`, atomic slot rollback lives in `MemoryStore`, and suffix re-election lives in `SingleFlightCoordinator` — callers cannot violate invariants by forgetting a convention.
3. **Triple-Ring Finality Closure:** Every lifecycle closes through `reconcile_and_settle(fence)` proving `CacheOwnership` + `AliasedPagePool` + `HostStore` coherence with `leaked_pages == 0`.
