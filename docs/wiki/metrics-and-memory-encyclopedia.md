<!-- [LAYER: UI] -->
# Metrics, Formulas & Memory Encyclopedia

<p align="center">
  <a href="README.md">Wiki Hub</a> ·
  <a href="mental-models.md">Mental Models</a> ·
  <a href="formal-tla-specifications-and-invariants.md">TLA+ Specs</a> ·
  <a href="lossless-codecs-and-record-wire-format.md">Codecs &amp; Wire Formats</a> ·
  <a href="../papers/whitepaper.md">Whitepaper</a>
</p>

Quantitative formulas, hard constants, byte-alignment rules, and exact telemetry struct schemas across `heav3ns-cache` (`v0.1.0`).

---

## 1. Hard Architectural Constants & Memory Bounds

| Constant | Verified Value | Defining Module | Purpose |
|---|---:|---|---|
| `HASH_BLOCK_TOKENS` | `64` | [`src/types.rs`](../../src/types.rs) | Aligned token stride for incremental `BLAKE2b-128` prefix hashing |
| `BLOCK_BYTES` / `HEADER_BYTES` | `4,096` bytes (`4 KiB`) | [`src/types.rs`](../../src/types.rs), [`src/record.rs`](../../src/record.rs) | Plane alignment, Direct-I/O boundary, and `FLARECKP` record header size |
| `WINDOW_PAGES` | `64` pages | [`src/types.rs`](../../src/types.rs) | Maximum KV pages coalesced into one transfer window |
| `REUSE_PRIORITY_MULTIPLIER` | `4` | [`src/cache.rs`](../../src/cache.rs) | GDSF priority boost applied to checkpoints with $\ge 1$ reuse hit |
| `MAX_PEER_STREAK_URGENT` | `4` steps | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Peer graph streak cap while urgent H2D restores are waiting |
| `MAX_PEER_STREAK_BACKGROUND` | `64` steps | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Peer graph streak cap during background D2H waves |
| `URGENT_BACKGROUND_WAVE_DUTY` | `1 / 5` (`8 ms` max) | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Background offload duty cycle (`URGENT_BACKGROUND_WAVE_DUTY_NUM / DEN`, `MAX_URGENT_BACKGROUND_WAVE_DURATION`) |
| `GATED_BACKGROUND_BATCH_BYTES` | `4 MiB` (`1 MiB` min) | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Default gated background D2H batch quantum |
| `PEER_GRAPH_GATE_TIMEOUT` | `120 s` | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Fail-closed wait ceiling preventing indefinite host deadlock |
| `CAT_MAX_BYTES` | `512 MiB` | [`src/record.rs`](../../src/record.rs) | Pre-allocation ceiling for `FLRCAT01` `.catalog` sidecar loading |
| `DEFAULT_MAX_CONTINUATIONS` | `1,024` entries | [`src/session.rs`](../../src/session.rs) | Default `ContinuationStore` cardinality cap |
| `DEFAULT_MAX_CONTINUATION_BYTES` | `1 GiB` | [`src/session.rs`](../../src/session.rs) | Default `ContinuationStore` estimated memory ceiling |

---

## 2. Core Algorithmic Equations

### Offload-Aware GDSF Eviction Priority (`src/cache.rs`)

$$\text{GDSF}(n) = L_{\text{base}}(n) + \left\lfloor \frac{\text{miss\_cost\_ns}(n) \times M_{\text{reuse}}(n)}{\text{freed\_pages}(n)} \right\rfloor$$

- $\text{miss\_cost\_ns}(n) = \min(\text{prefill\_ns}(n), \text{host\_restore\_ns}(n))$ when backed on host storage.
- $M_{\text{reuse}}(n) = 4$ if `node.reused == true`, else $1$.
- $\text{freed\_pages}(n) = \max(1, |\text{tail\_pages}| + \text{snap})$ for leaves, $\max(1, \text{snap})$ for internal nodes.
- Total eviction order (`eviction_key`): `(gdsf_priority, RetentionRank(use_epoch, role, consumed_tokens), CheckpointId)` — smallest evicted first.

### Restore Profitability Threshold (`src/rates.rs`)
`RestoreProfitability` compares projected host-to-GPU restore duration (from the NaN/Inf-sanitized 3-sample median `Rate` estimator with exponential recovery) against `prefill_ns_per_token * tokens`, skipping host restores when restore cost exceeds half the equivalent GPU prefill cost (`host_restores_skipped_unprofitable`).

### Aliased VRAM Non-Overlap Invariant (`src/reservation.rs`)

$$\forall p \in \text{AllocatedKvPages}, \quad p < \text{writable\_limit} \le \min\left(\text{SnapshotBackingPages}\right)$$

---

## 3. Verbatim Telemetry Struct Schemas

### `EngineTelemetry` (`src/session.rs`)
Point-in-time snapshot returned by `KvCacheEngine::telemetry()` / `SharedKvCacheEngine::telemetry()`:

| Field Group | Exact Struct Fields |
|---|---|
| **GPU Capacity & Cache** | `gpu_cache: CacheStats`, `free_pages`, `free_writable_pages`, `allocated_kv_pages`, `free_snapshots` |
| **Live Concurrency** | `active_sessions`, `active_prefill_flights`, `active_trunk_flights`, `active_inbound_flights` |
| **Hit / Dedup Counters** | `gpu_exact_hits`, `gpu_partial_hits`, `gpu_misses`, `gpu_hit_rate`, `prefill_dedup_hits`, `trunk_dedup_hits`, `inbound_dedup_hits`, `leader_failovers` |
| **Tokens Saved** | `tokens_saved_gpu`, `tokens_saved_dedup`, `tokens_saved_host` |
| **Lifecycle & Reconciliation** | `total_settled_turns`, `total_aborted_sessions`, `total_reaped_sessions`, `total_side_leaves_pruned`, `total_reconciliations`, `compactions_forwarded`, `host_restores_skipped_unprofitable` |
| **Continuations & Host Tier** | `continuations_count`, `continuations_bytes`, `host_store: Option<StoreStats>` |

### `CacheStats` (`src/cache.rs`)
`published_checkpoints`, `pending_checkpoints`, `cached_pages`, `pinned_cached_pages`, `idle_cached_pages`, `retired_pages`, `retired_snapshots`, `owned_pages`, `owned_snapshots`.

### `CopyGateStats` (`src/copy_gate.rs`)
`background_wait_ns`, `background_quanta`, `background_batch_bytes`.

### `StoreStats` (`src/tiered.rs`)
`lookups`, `hits`, `reused_tokens`, `stored`, `fetched`, `fetch_failed`, `bytes_out`, `bytes_in`, `memory_records`, `slots_used`, `slots_total`, `disk_records`, `disk_bytes`, `parked_records`, `dram_only_records`, `spill_skipped_unprofitable`, `disk_windows_read`, `coalesced_windows`, `outbound_rate`, `inbound_rate`, `active_inbound_rate`, `disk_write_backoff`.

### `FinalityReport` & `ReconciliationAuditEntry` (`src/session.rs`)
- **`FinalityReport`**: `completed_fence`, `published_checkpoints`, `reclaimed_pages`, `reclaimed_snapshots`, `settled_inbound_ok`, `settled_inbound_failed`, `awakened_inbound_sessions`, `failed_inbound_sessions`, `settled_host_stores`, `active_sessions`, `active_prefill_flights`, `active_inbound_flights`, `prefill_dedup_hits`, `inbound_dedup_hits`, `side_leaves_pruned`, `leaked_pages`, `host_invariants_ok`, `invariants_ok`.
- **`ReconciliationAuditEntry`**: `sequence`, `winner_continuation_id`, `winner_checkpoint`, `pruned_continuations`, `retired_pages`, `retired_snapshots`, `promoted_offloadable`.
