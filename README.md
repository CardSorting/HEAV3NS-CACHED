<!-- [LAYER: UI] -->
<!-- [DOC-VERSION: v1.0.0] -->
<div align="center">

```text
██╗  ██╗███████╗ █████╗ ██╗   ██╗██████╗ ███╗   ██╗███████╗      ██████╗ █████╗  ██████╗██╗  ██╗███████╗
██║  ██║██╔════╝██╔══██╗██║   ██║╚════██╗████╗  ██║██╔════╝     ██╔════╝██╔══██╗██╔════╝██║  ██║██╔════╝
███████║█████╗  ███████║██║   ██║ █████╔╝██╔██╗ ██║███████╗████╗██║     ███████║██║     ███████║█████╗  
██╔══██║██╔══╝  ██╔══██║╚██╗ ██╔╝ ╚═══██╗██║╚██╗██║╚════██║╚═══╝██║     ██╔══██║██║     ██╔══██║██╔══╝  
██║  ██║███████╗██║  ██║ ╚████╔╝ ██████╔╝██║ ╚████║███████║     ╚██████╗██║  ██║╚██████╗██║  ██║███████╗
╚═╝  ╚═╝╚══════╝╚═╝  ╚═╝  ╚═══╝  ╚═════╝ ╚═╝  ╚═══╝╚══════╝      ╚═════╝╚═╝  ╚═╝ ╚═════╝╚═╝  ╚═╝╚══════╝
```

**Distilled, Generalized, Hardware-Agnostic Multi-Tier KV-Cache Substrate & Multi-Agent Single-Flight Bridge in Rust**

![Rust Edition 2024](https://img.shields.io/badge/Rust-Edition_2024_%7C_MSRV_1.88-0F172A?style=flat-square&logo=rust&logoColor=F97316)
![Core Dependencies](https://img.shields.io/badge/Core_Deps-4_Zero--Bloat-0F172A?style=flat-square&color=22D3EE)
![Verified Tests](https://img.shields.io/badge/Tests-65%2F65_Default_%7C_60%2F60_Pure--Rust-0F172A?style=flat-square&color=34D399)
![Formal Specs](https://img.shields.io/badge/Formal_Specs-8_TLA%2B_%7C_8K%2B_Fuzz_Steps-0F172A?style=flat-square&color=A78BFA)
![Docs Sovereignty](https://img.shields.io/badge/Docs_Sovereignty-GALXAI_100%25-0F172A?style=flat-square&color=F59E0B)
![License](https://img.shields.io/badge/License-Apache--2.0-0F172A?style=flat-square&color=64748B)

**One zero-bloat Rust crate (`21,947` LOC Rust · `3,152` LOC native SIMD/CUDA codecs · `8` formal TLA+ models) consolidating salted 64-token prefix trees, snapshot-first aliased VRAM, offload-aware GDSF eviction, two-tier VMM migration, starvation-free `CopyEngineGate` DMA arbitration, lossless `ZKV1`/`GKV1` codecs, strict `Memory ⊆ Disk` self-healing storage, and two-stage hierarchical single-flight multi-agent session orchestration with CRC32 `H3CONT01` continuations and multi-hop LCA finality.**

</div>

# HEAV3NS-CACHE

---

## Quick Navigation

- [Start With What You Came Here To Do](#start-with-what-you-came-here-to-do)
- [30-Second Quickstart](#30-second-quickstart)
- [The Core Problem](#the-core-problem)
- [Industry Standards Today vs. Our Strategy](#industry-standards-today-vs-our-strategy)
- [Capabilities & Hardening Matrix (Passes 1–7)](#capabilities--hardening-matrix-passes-17)
- [Key Empirical Evidence](#key-empirical-evidence)
- [Five-Tier Sovereign Architecture](#five-tier-sovereign-architecture)
- [For Maintainers: Where Does My Code Go & Guardrail Decoder](#for-maintainers-where-does-my-code-go--guardrail-decoder)
- [System Implementation Boundary](#system-implementation-boundary)
- [Public API Surface](#public-api-surface)
- [Documentation Portal & Deep Dives](#documentation-portal--deep-dives)
- [Workspace Verification & Standards](#workspace-verification--standards)

---

## Start With What You Came Here To Do

| Goal | Jump Directly To | Time |
|---|---|---:|
| Build, test & embed `SharedKvCacheEngine` in 5 minutes | [Getting Started](docs/GETTING_STARTED.md) | 5 min |
| Understand all 6 physical subsystems visually | [Visual Architecture Guide (6 Plates)](docs/visuals/VISUAL_GUIDE.md) | 2 min |
| Read the executive brief, philosophy, whitepaper & empirical proofs | [Companion Brief](docs/papers/companion-brief.md) · [Technical Whitepaper](docs/papers/whitepaper.md) · [Empirical Benchmarking](docs/papers/empirical-benchmarking.md) | 10 min |
| Inspect public Rust exports, 6 traits & `Error` taxonomy | [Public API Surface](docs/api/public-api.md) · [Error Taxonomy](docs/api/errors.md) · [Metrics Encyclopedia](docs/wiki/metrics-and-memory-encyclopedia.md) | 5 min |
| Triage a live VRAM, single-flight, disk, or DMA incident | [Master Operations Runbook](docs/OPERATIONS.md) · [Symptom Matrix](docs/knowledgebase/symptom-diagnosis-matrix.md) · [Playbooks (PB-001..006)](docs/playbooks/README.md) | 5 min |
| Audit formal TLA+ invariants & Pass 1–7 forensic reconciliation | [Formal TLA+ Specs](docs/wiki/formal-tla-specifications-and-invariants.md) · [Forensic Proof Ledger](docs/reports/PASS-1-TO-7-FORENSIC-RECONCILIATION-REPORT.md) | 10 min |
| Take over maintenance or onboard an autonomous coding agent | [Engineering Handoff Docket](docs/handoffs/ENGINEERING_HANDOFF_DOCKET.md) · [Ceiling-Raising Strategy](docs/handoffs/STRATEGY_AND_ARCHITECTURE.md) · [AGENTS.md](AGENTS.md) | 5 min |

---

## 30-Second Quickstart

Zero external daemons, zero GPU drivers, and zero credentials required:

```bash
# 1. Run full default test suite (65/65 tests: unit + integration + TLA+ fuzzers + doc-test)
cargo test

# 2. Run pure-Rust minimal suite (60/60 tests: zero C++ toolchain, strictly 4 runtime crates)
cargo test --no-default-features

# 3. Verify zero compiler/clippy/rustdoc warnings and zero documentation drift
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

> [!NOTE]
> **Hardware Boundary:** All 5 control-plane tiers, L1/L2 persistence (`MemoryStore`, `DiskStore`, `CompositeStore`), codecs (`ZKV1`/`GKV1`), formal invariant checkers (`verify_invariants()`, `reconcile_and_settle()`), and `InMemoryKvBackend` (`PageTransfer`) execute natively on CPU (macOS/Linux). Production GPU runtimes plug CUDA driver streams and pinned-memory registration into `PageTransfer` and `MemoryRegistrar`.

---

## The Core Problem

Modern multi-agent LLM inference suffers from four compounding failure modes when KV-cache management is bolted onto serving frameworks as an afterthought:

1. **Duplicate & Triple Agent Prefill Storms:** Concurrent sibling agents sharing a long system/document trunk and overlapping sub-task suffixes compute identical KV blocks in parallel, multiplying VRAM and GPU prefill cost by $N$.
2. **Aliased VRAM & Eviction Thrashing:** Hybrid Transformer + SSM/Mamba engines alias recurrent state snapshots against KV page pools; naive KV-first allocation poisons snapshot ranges while LRU evicts expensive system prefixes behind cheap bursts.
3. **Multi-Tier Coherence & Crash Fragility:** Independent L1 DRAM and L2 NVMe caches drift during GPU row compaction, cannibalize delta parents under disk pressure, leak pinned slabs on offload errors, or abort cold startup on a single power-loss truncated `.ckpt`.
4. **Orphaned Speculative Branches & Runaway Context Leaks:** Parallel agent forks and dropped client connections leak GPU pins and dead branches unless governed by RAII leases, atomic leader failover, multi-hop LCA pruning, and mechanical finality checks.

```mermaid
flowchart LR
    Agents["Concurrent Multi-Agent Sessions"] --> S0["admit_or_reuse_settled\nO(1) Replay"]
    S0 --> SF["Two-Stage Single-Flight\n(Trunk + claim_remaining_prefill)"]
    SF --> GPU["GPU Prefix Tree · O(L/64)\nAliasedPagePool · GDSF 4x"]
    GPU <--> Gate["CopyEngineGate\n(Urgent H2D · 1:5 Bg D2H)"]
    Gate <--> Tier["CompositeStore\n(Memory ⊆ Disk · ZKV1/GKV1)"]
    SF --> Recon["LCA Reconciliation · H3CONT01\nreconcile_and_settle (0 leaks)"]
```

---

## Industry Standards Today vs. Our Strategy

| Everyday Systems Question | Typical Serving-Engine KV Cache | Our Strategy in `HEAV3NS-CACHE` | What Changes Structurally |
| :--- | :--- | :--- | :--- |
| **Can you embed it anywhere?** | Coupled to `tokio`, `tonic`, `prost`, HTTP routers & serving binaries | **Single 4-dep pure-Rust crate** (+ optional `codec`) & **6 pure traits** | Drops into any sync/async scheduler or C++/CUDA bridge with zero bloat |
| **How are concurrent agents deduplicated?** | Independent prefills or 1-stage trunk wait causing suffix stampedes | **Two-stage hierarchical single-flight** (`admit_or_reuse_settled` + `Condvar` + `claim_remaining_prefill`) | **`96 -> 32` pages** (`3x`), **`160 -> 48` pages** (`3.33x`), `0` dup trunk/suffix |
| **How are hybrid SSM snapshots protected?** | KV-first free-list allocation risking alias overlap or deadlock | **Snapshot-first `AliasedPagePool`** (`writable_limit` + `junk_pages` fence masking) | **`0` overlap** proven across `2,000`-step fuzzer & `CheckpointReservation.tla` |
| **How are L1 DRAM & L2 NVMe kept coherent?** | Independent LRU pools that drift on compaction or abort on corrupt `.ckpt` | **Strict `Memory ⊆ Disk` `CompositeStore`**, `on_compacted`, atomic slot rollback & self-healing `.corrupt` quarantine | Zero slab leaks, zero delta-parent cannibalization, zero crash-boot aborts |
| **How is GPU DMA safety enforced?** | Best-effort drops and lock-free races under peer CUDA graph contention | **Starvation-free `CopyEngineGate`** (fail-closed `Poisoned`) + **leak-over-UAF `DrainGuard<T>`** | Never unmaps DMA-active pinned RAM; never continues on corrupted copy contexts |
| **How do you prove zero leaked context?** | Hope and manual periodic restarts | **Multi-hop LCA `reconcile_divergent_branches`** + triple-ring **`reconcile_and_settle(fence)`** | Mechanical **`leaked_pages == 0`** & immutable `settlement_ledger` audit trail |

---

## Capabilities & Hardening Matrix (Passes 1–7)

| Subsystem | Hardened Mechanism | Verified Guarantee | Owning Module(s) |
|---|---|---|---|
| **Prefix Hashing** | Incremental 64-token salted `BLAKE2b-128` (`PrefixHistory`) + $O(L/64)$ bucket indexing | Deterministic tenant isolation (`cache_salt`); linear-in-blocks lookup | [`src/hash.rs`](src/hash.rs), [`src/cache.rs`](src/cache.rs) |
| **Aliased VRAM & GDSF** | Snapshot-first `allocate_snapshot_preserving_pages`, unaliased-first `allocate_writable_pages`, `junk_pages` fence masking, offload-aware GDSF (`4x` reuse + `min(prefill_ns, host_restore_ns)`) | `0` overlap between KV writes and `snapshot_backing_pages`; `CheckpointReservation.tla` & `ReclaimedPageMasking.tla` | [`src/reservation.rs`](src/reservation.rs), [`src/cache.rs`](src/cache.rs) |
| **VMM & DMA Transport** | Two-tier `KvMigrationController`, starvation-free `CopyEngineGate` (`4-step` urgent H2D, `1:5` bg D2H, fail-closed poison), `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier` | Zero DMA UAF (leak-over-UAF on drain timeout); `KvMigration.tla`, `CopyEngineGate.tla`, `AsyncTransfer.tla` | [`src/migration.rs`](src/migration.rs), [`src/copy_gate.rs`](src/copy_gate.rs), [`src/transfer.rs`](src/transfer.rs) |
| **L1/L2 Storage & Codecs** | 4 KiB `SlabPool`, `MemoryStore` atomic slot rollback, `DiskStore` (`FLARECKP v3/v4` + `FLRCAT01` `.catalog`), self-healing `scan_directory`, `CompositeStore` (`Memory ⊆ Disk` + self-parent pinning + `on_compacted`), lossless `ZKV1/v1` & `GKV1/v2` | Survives power-loss `.ckpt` corruption; pre-allocation OOM DoS bounds; `OffloadTransfer.tla` | [`src/slab.rs`](src/slab.rs), [`src/record.rs`](src/record.rs), [`src/tiered.rs`](src/tiered.rs), [`src/codec/mod.rs`](src/codec/mod.rs) |
| **Session Bridge & Finality** | `SharedKvCacheEngine`, RAII `SessionLease`, zero-spin `Condvar` two-stage single-flight, atomic `O(1)` `admit_or_reuse_settled`, `H3CONT01` CRC32 vault + `compare_and_swap`, multi-hop LCA `reconcile_divergent_branches`, `reconcile_and_settle` | `0` duplicate trunk/suffix prefill; `leaked_pages == 0`; append-only `settlement_ledger`; `SharedResident.tla` | [`src/session.rs`](src/session.rs) |

---

## Key Empirical Evidence

All metrics below are **directly measured** via executed workspace commands and deterministic integration tests (see [`VALIDATION_REPORT.md`](VALIDATION_REPORT.md) and [`docs/papers/empirical-benchmarking.md`](docs/papers/empirical-benchmarking.md)):

| Verified Measurement | Result | Reproducible Command / Test |
|---|---|---|
| **4-Agent Hierarchical Branching Dedup** (`Trunk + TaskA` × 2, `Trunk + TaskB` × 2) | **`96 -> 32` GPU KV pages** (`3x` reduction; `0` dup trunk, `0` dup suffix) | `cargo test hierarchical_multi_stage_single_flight` |
| **8-Sibling Shared-Trunk Coalescing** (256-token trunk + 8 distinct suffixes) | **`160 -> 48` GPU KV pages** (`3.33x` reduction; zero-spin `Condvar`) | `cargo test shared_trunk_coalescing` |
| **Formal TLA+ State-Space Fuzzers** (`CacheOwnership` + `AsyncTransfer` + `AliasedPagePool`) | **`8,000+` randomized steps** with `0` invariant violations | `cargo test tla_fuzzer` |
| **Default Test Matrix (`codec` enabled, Debug & Release)** | **65 / 65 passing** (`28` unit + `36` integration + `1` doc-test) | `cargo test && cargo test --release` |
| **Pure-Rust Minimal Matrix (`--no-default-features`)** | **60 / 60 passing** (`24` unit + `35` integration + `1` doc-test) | `cargo test --no-default-features` |
| **Compiler, Linter & Rustdoc Hygiene** | **0 warnings** across both feature flags | `cargo clippy --all-targets -- -D warnings` |

> [!IMPORTANT]
> **Evidence Transparency:** Deduplication ratios (`96 -> 32`, `160 -> 48`), `8,000+`-step TLA+ fuzzers, real filesystem `.ckpt`/`.catalog`/`H3CONT01` crash tests, and zero-leak finality assertions execute deterministically in-process using `InMemoryKvBackend` (`PageTransfer`). End-to-end PCIe/NVMe wall-clock bandwidth benchmarks depend on host CUDA driver bindings tracked in [`docs/roadmap/now.md`](docs/roadmap/now.md).

---

## Five-Tier Sovereign Architecture

![Plate 1 — HEAV3NS-CACHE Multi-Tier KV Architecture](docs/visuals/01_heav3ns_cache_5tier_architecture_v1.0.0.jpg)

![Plate 2 — Hierarchical Single-Flight Dedup Funnel](docs/visuals/02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg)

![Plate 3 — Aliased VRAM and GDSF Eviction Machine](docs/visuals/03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg)

![Plate 4 — Reconciliation, Settlement and Finality Vault](docs/visuals/04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg)

![Plate 5 — CopyEngineGate and Zero-UAF DMA Drain](docs/visuals/05_copy_engine_gate_and_dma_drain_safety_v1.0.0.jpg)

![Plate 6 — CompositeStore Subset and Self-Healing Disk](docs/visuals/06_composite_store_subset_and_self_healing_ckpt_v1.0.0.jpg)

See [`docs/architecture/current.md`](docs/architecture/current.md) and [`docs/visuals/VISUAL_GUIDE.md`](docs/visuals/VISUAL_GUIDE.md) for full component topology, module DAG, and one-sentence physical takeaways for all 6 plates.

---

## For Maintainers: Where Does My Code Go & Guardrail Decoder

### 10-Second "Where Does My Code Go?" Map

```mermaid
flowchart LR
    New["New Code or Fix"] --> Q0{"Newtype, Error, Hash,\nGeometry, or Rate?"}
    Q0 -- "Yes" --> T0["Tier 0:\ntypes · hash · geometry · rates"]
    Q0 -- "No" --> Q1{"GPU Prefix Tree, GDSF,\nAliased Pool, or VMM?"}
    Q1 -- "Yes" --> T1["Tier 1:\ncache · reservation · migration"]
    Q1 -- "No" --> Q2{"DMA Gate, DrainGuard,\nor Multi-Rank Slices?"}
    Q2 -- "Yes" --> T2["Tier 2:\ncopy_gate · transfer"]
    Q2 -- "No" --> Q3{"SlabPool, .ckpt, Codecs,\nor L1/L2 Stores?"}
    Q3 -- "Yes" --> T3["Tier 3:\nindex · slab · record · tiered · codec/"]
    Q3 -- "No" --> T4["Tier 4:\nsession.rs (Single-Flight · H3CONT01 · LCA)"]
```

### 5 Hands-On Zero-Key Verification Drills

| # | What You Prove | Command to Run | Verified Outcome |
| :---: | :--- | :--- | :--- |
| **1** | **Two-stage hierarchical single-flight (`96 -> 32` pages)** | `cargo test hierarchical_multi_stage_single_flight` | `0` dup trunk, `0` dup suffix, `leaked_pages == 0` |
| **2** | **`8,000+`-step formal TLA+ state-machine fuzzing** | `cargo test tla_fuzzer` | `3,000` ownership + `3,000` transfer + `2,000` aliased pool steps green |
| **3** | **Self-healing crash `.ckpt` quarantine & slab rollback** | `cargo test pass7_` | Corrupt/truncated/swapped `.ckpt` isolated; `0` leaked `SlabPool` slots |
| **4** | **Pure-Rust zero-C++ minimal crate parity** | `cargo test --no-default-features` | **60 / 60 passed** using strictly 4 core crates |
| **5** | **GALXAI zero-drift documentation sovereignty** | `node bin/docs-roll.mjs --check --json && node bin/docs-check.mjs . --strict-readme` | `0` errors across links, `#anchors`, templates, indexes & SARIF |

### "Wait — Why Did It Return That Error?" (Guardrail Decoder)

| Error Returned | Why `HEAV3NS-CACHE` Stopped (Protecting You) | 1-Step Fix / Playbook |
| :--- | :--- | :--- |
| `Error::Capacity` | VRAM, aliased snapshot tail, `SlabPool`, or disk budget reached ceiling | Advance fence via `reconcile_and_settle(fence)` or reap stale sessions ([PB-001](docs/playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md)) |
| `Error::Poisoned` | `CopyEngineGate` latched permanently fail-closed after a peer DMA/CUDA graph fault | Never reset — call `close_gracefully()` and recycle worker ([PB-006](docs/playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md)) |
| `Error::Checksum` | Bit-rot, truncation, or tampering caught across `Stored`, `Original`, `Header`, `Catalog`, or `RawXxh3` | Quarantine corrupt artifact; healthy `.ckpt` files survive automatically ([PB-003](docs/playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md)) |
| `Error::State` on `compare_and_swap` | Another concurrent agent settled the same continuation branch first (optimistic CAS guard) | Re-read `continuations.get(id)` or reconcile competing branches ([PB-005](docs/playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md)) |
| `Error::Timeout` | Leader hung past `wait_until_claimed` deadline or `PEER_GRAPH_GATE_TIMEOUT` (`120 s`) | Run `reap_expired_sessions(max_idle)` for atomic leader failover ([PB-002](docs/playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md)) |

---

## System Implementation Boundary

| Capability | Status | Scope & Notes |
|---|---|---|
| GPU Prefix Tree, GDSF, Row Compaction, `AliasedPagePool`, `junk_pages`, VMM Controller | **Full In-Process** | 100% pure Rust, deterministic, formally modeled in `specs/*.tla` |
| `CopyEngineGate`, `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier`, `agree_sharded_records` | **Full In-Process** | Thread-safe `Condvar` arbitration, fail-closed poison, zero-UAF drain semantics |
| L1 `MemoryStore` (`SlabPool`), L2 `DiskStore` (`.ckpt v3/v4`, `.catalog`), `CompositeStore` (`Memory ⊆ Disk`) | **Full In-Process** | Real OS `flock`, atomic `.tmp -> fsync -> rename`, self-healing `.corrupt` quarantine |
| Lossless `ZKV1/v1` (SIMD f32 predictor + Zstd) & `GKV1/v2` (32-way rANS32 CPU) | **Dual-Mode (`codec` feature)** | Enabled by default; cleanly omitted under `--no-default-features` |
| `SharedKvCacheEngine`, RAII `SessionLease`, 2-Stage Single-Flight, `H3CONT01` Vault, Multi-Hop LCA | **Full In-Process** | Verified `96 -> 32` & `160 -> 48` page dedup, CRC32 durability, `reconcile_and_settle` |
| CUDA Driver DMA Dispatch & `native/kv_codec_gpu.cu` Kernel Execution | **Trait Boundary + Reference Kernel** | Plugs into `PageTransfer` & `MemoryRegistrar`; CPU `InMemoryKvBackend` ships for tests |

---

## Public API Surface

| Layer | Primary Public Symbols | Detailed Reference |
|---|---|---|
| **Session & Finality Bridge** | `SharedKvCacheEngine`, `KvCacheEngine`, `SessionLease`, `admit_or_reuse_settled`, `claim_remaining_prefill`, `reconcile_divergent_branches`, `reconcile_and_settle`, `ContinuationStore`, `close_gracefully` | [`docs/api/public-api.md`](docs/api/public-api.md) |
| **GPU Cache, Alias & VMM** | `PrefixCheckpointCache`, `AliasedPagePool`, `SnapshotQuotePool`, `CheckpointBudgeter`, `KvMigrationController`, `select_snapshots_with_limit` | [`docs/api/public-api.md`](docs/api/public-api.md) |
| **DMA & Multi-Tier Stores** | `CopyEngineGate`, `AsyncTransferPipeline`, `DrainGuard<T>`, `SlabPool`, `MemoryStore`, `DiskStore`, `CompositeStore`, `WindowCoalescer`, `RecordHeader` | [`docs/api/public-api.md`](docs/api/public-api.md) |
| **Pure Trait Seams (6)** | `History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore` | [`docs/api/public-api.md`](docs/api/public-api.md) |
| **Errors & Integrity Domains** | `Error::{InvalidInput, Capacity, State, NotFound, Poisoned, Timeout, Checksum, Io}`, `ChecksumDomain::{Stored, Original, Header, Catalog, RawXxh3}` | [`docs/api/errors.md`](docs/api/errors.md) |

---

## Documentation Portal & Deep Dives

```text
docs/
├── README.md                  # Master Diátaxis & Institutional Memory Portal
├── DOCS_GUIDE.md              # GALXAI sovereignty rules & docs-check diagnostics
├── GETTING_STARTED.md         # 5-minute build & SharedKvCacheEngine tutorial
├── OPERATIONS.md              # Production lifecycle, telemetry & shutdown runbook
├── PRE_DEPLOYMENT_CHECKLIST.md# Fail-closed production readiness gate
├── PROJECT_MAP.md             # Full repository file & LOC inventory
├── CODE_TO_DOC_MAP.md         # Mandatory source-to-doc synchronization matrix
├── CONSTITUTION.md            # Non-negotiable architectural red lines
├── CODEBASE_STANDARDS.md      # Rust Edition 2024, unsafe & testing standards
├── MAINTAINER.md              # Maintainer workflow, autorolling & visual QA
├── GLOSSARY.md                # Canonical KV-cache & reconciliation terms
├── SECURITY_BEST_PRACTICES.md # cache_salt isolation, OOM bounds & DMA safety
├── RELEASING.md               # SemVer release & docs-roll cut workflow
├── CI_INTEGRATION.md          # Dual-feature Rust + GALXAI SARIF CI contract
├── papers/                    # Companion Brief, Philosophy, Whitepaper & Benchmarks
├── reports/                   # Pass 1–7 Forensic Reconciliation & Proof Ledger
├── architecture/              # Current 5-tier system architecture
├── api/                       # Public API surface & Error/ChecksumDomain catalog
├── adr/                       # 9 Architecture Decision Records (ADR-0001..ADR-0009)
├── playbooks/                 # 6 Incident Playbooks w/ Mermaid Triage Trees (PB-001..PB-006)
├── post-mortems/              # 4 Blameless Post-Mortems (PM-001..PM-004)
├── knowledgebase/             # Reconciliation architecture, symptom matrix & FAQ
├── wiki/                      # Mental models, 8 TLA+ specs, codecs & Metrics Encyclopedia
├── handoffs/                  # Engineering Docket, Ceiling Strategy, Agent & Stakeholder Handoffs
├── visuals/                   # 6 pixel-QA'd 16:9 dark-mode Show-Don't-Tell plates
├── roadmap/                   # Autorolled horizon slices -> ROADMAP.md
└── changelog/                 # Autorolled release slices -> CHANGELOG.md
```

Start browsing at [`docs/README.md`](docs/README.md) or review the sovereignty rules in [`docs/DOCS_GUIDE.md`](docs/DOCS_GUIDE.md).

---

## Workspace Verification & Standards

Every change MUST exit `0` across the full Rust dual-feature and GALXAI documentation sovereignty matrix:

```bash
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo test --release
cargo test --no-default-features
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

- **Governance & Agent Shims:** [`AGENTS.md`](AGENTS.md) · [`SOUL.md`](SOUL.md) · [`CLAUDE.md`](CLAUDE.md) · [`GEMINI.md`](GEMINI.md) · [`.github/copilot-instructions.md`](.github/copilot-instructions.md) · [`ROADMAP.md`](ROADMAP.md) · [`CHANGELOG.md`](CHANGELOG.md) · [`VALIDATION_REPORT.md`](VALIDATION_REPORT.md) · [`SECURITY.md`](SECURITY.md) · [`CONTRIBUTING.md`](CONTRIBUTING.md)
- **License:** Licensed under the Apache License, Version 2.0 ([`LICENSE`](LICENSE), [`NOTICE`](NOTICE)).
