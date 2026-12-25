<!-- [LAYER: UI] -->
# HEAV3NS-CACHE Documentation Portal

Documentation for **HEAV3NS-CACHE** (`heav3ns-cache v0.1.0`, Rust Edition `2024`, MSRV `1.88`), the distilled, hardware-agnostic multi-tier KV-cache substrate and multi-agent single-flight session bridge. Organized under the **Diátaxis + Institutional Memory** architecture ([ADR-0009](adr/ADR-0009-diataxis-documentation-sovereignty-and-zero-drift-ci-guardrails.md)) and mechanically verified by [`bin/docs-check.mjs`](../bin/docs-check.mjs) and [`bin/docs-roll.mjs`](../bin/docs-roll.mjs).

<p align="center">
  <a href="GETTING_STARTED.md">Getting Started</a> ·
  <a href="visuals/VISUAL_GUIDE.md">Visual Plates (6)</a> ·
  <a href="papers/README.md">Papers</a> ·
  <a href="wiki/README.md">Wiki</a> ·
  <a href="adr/README.md">ADRs</a> ·
  <a href="playbooks/README.md">Playbooks</a> ·
  <a href="post-mortems/README.md">Post-Mortems</a> ·
  <a href="knowledgebase/README.md">Knowledge Base</a> ·
  <a href="api/README.md">API Reference</a> ·
  <a href="handoffs/README.md">Handoffs</a> ·
  <a href="reports/README.md">Forensic Reports</a> ·
  <a href="../README.md">Repository README</a>
</p>

---

## Table of contents

- [At a glance](#at-a-glance)
- [Documentation architecture (Diátaxis + Institutional Memory)](#documentation-architecture-diátaxis--institutional-memory)
- [How HEAV3NS-CACHE differs](#how-heav3ns-cache-differs)
- [Project configuration](#project-configuration)
- [Reading paths by audience](#reading-paths-by-audience)
- [Core Documentation Collections](#core-documentation-collections)
- [Governance, Guides & Operations Index](#governance-guides--operations-index)
- [Where to document what](#where-to-document-what)
- [Release & policy](#release--policy)
- [Local development](#local-development)
- [Principles](#principles)

---

## At a glance

Workspace-verified figures (`v0.1.0` — Passes 1–7 Consolidated & GALXAI Documentation Sovereignty):

| Metric | Verified Value | Source / Verification |
| :--- | :--- | :--- |
| **Crate version & edition** | `heav3ns-cache` **v0.1.0** (`Edition 2024`, MSRV `1.88`, Apache-2.0) | [`Cargo.toml`](../Cargo.toml) |
| **Core runtime dependencies** | **4** (`blake2`, `crc32fast`, `libc`, `twox-hash`) + optional `codec` (`rayon`, `zstd-safe`, `cc`) | [`Cargo.toml`](../Cargo.toml) · [ADR-0001](adr/ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md) |
| **Engineered source footprint** | **18** Rust files (`21,947` LOC) + **2** native codecs (`3,152` LOC) + **8** TLA+ specs (`2,149` LOC) + **1** integration suite (`4,897` LOC) = **`32,145` LOC** | [`docs/PROJECT_MAP.md`](PROJECT_MAP.md) · [`PASS-1-TO-7-FORENSIC-RECONCILIATION-REPORT.md`](reports/PASS-1-TO-7-FORENSIC-RECONCILIATION-REPORT.md) |
| **Hardware / storage trait seams** | **6** pure traits (`History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore`) | [`src/lib.rs`](../src/lib.rs) |
| **Rust dual-feature test suites** | **65 / 65** default (`codec`, debug & `--release`) · **60 / 60** pure-Rust (`--no-default-features`) · **0** clippy & rustdoc warnings | `cargo test && cargo test --release && cargo test --no-default-features` |
| **TLA+ randomized state fuzzing** | **`8,000+` steps** (`3,000` `CacheOwnership` + `3,000` `AsyncTransfer` + `2,000` `AliasedPagePool`) | [`tests/integration.rs`](../tests/integration.rs) · [Empirical Benchmarking](papers/empirical-benchmarking.md) |
| **Multi-agent dedup savings** | **`96 -> 32` pages** (`3.00×`, `0` dup trunk/suffix) & **`160 -> 48` pages** (`3.33×`, zero-spin `Condvar`) | [Visual Plate 2](visuals/VISUAL_GUIDE.md#plate-2--hierarchical-single-flight-dedup-funnel) · [Empirical Benchmarking](papers/empirical-benchmarking.md) |
| **Documentation taxonomy** | **9** ADRs · **6** Playbooks (with Mermaid triage trees) · **4** Post-Mortems · **4** Papers · **4** Wiki guides · **3** KB articles · **4** Handoffs · **6** 16:9 Visual Plates | `node bin/docs-check.mjs . --strict-readme` (`0` errors) |

---

## Documentation architecture (Diátaxis + Institutional Memory)

| Quadrant / Pillar | Purpose | Entry Hub |
| :--- | :--- | :--- |
| **1. Tutorials (Learning)** | Hands-on 5-minute build, dual-feature check, and `SharedKvCacheEngine` embedding guide | [Getting Started](GETTING_STARTED.md) |
| **2. Playbooks (Task / Incident)** | Step-by-step incident triage (`PB-001`..`PB-006`) with triage cards, Mermaid decision trees & recovery commands | [Playbooks Hub](playbooks/README.md) · [Master Operations Runbook](OPERATIONS.md) |
| **3. Reference (Information)** | Public crate exports, 6 pure trait seams, `Error` / `ChecksumDomain` taxonomy & Pre-Deployment Gate | [API Reference](api/README.md) · [Pre-Deployment Checklist](PRE_DEPLOYMENT_CHECKLIST.md) |
| **4. Wiki & Papers (Explanation)** | Mental models, 8 TLA+ specs, binary wire formats, Metrics Encyclopedia, Whitepaper, Philosophy & Benchmarks | [Engineering Wiki](wiki/README.md) · [Papers Hub](papers/README.md) |
| **5. ADRs (Decision Provenance)** | Immutable MADR decisions (`ADR-0001`..`ADR-0009`) documenting architectural rationale & trade-offs | [ADR Registry](adr/README.md) |
| **6. Post-Mortems (Reliability Memory)** | Blameless root-cause reviews (`PM-001`..`PM-004`) tracing structural failures to permanent fixes | [Post-Mortems Hub](post-mortems/README.md) |
| **7. Knowledge Base (Operational Memory)** | Reconciliation/finality architecture, symptom-to-playbook matrix & integration FAQ | [Knowledge Base Hub](knowledgebase/README.md) |
| **8. Handoffs, Reports & Visuals** | Engineering Docket, Pass 1–7 Ceiling Strategy, Agent & Stakeholder Handoffs, Forensic Proof Ledger & 6 dark-mode Visual Plates | [Handoffs Hub](handoffs/README.md) · [Forensic Reports](reports/README.md) · [Visual Guide](visuals/VISUAL_GUIDE.md) |

---

## How HEAV3NS-CACHE differs

| Typical Framework-Coupled KV Cache | `HEAV3NS-CACHE` (`v0.1.0`) |
| :--- | :--- |
| Hard-wired to `tokio`, `tonic`, `prost`, HTTP routers & serving binaries | **Standalone 4-dependency Rust crate** (+ optional `codec`), embeddable in any sync/async scheduler |
| Naive KV-first VRAM allocation that collides with SSM/recurrent snapshots | **Snapshot-first `AliasedPagePool`** clamping `writable_limit` (`0 overlap`) + fence-masked `junk_pages` |
| Pure LRU eviction discarding expensive system prefixes behind cheap bursts | **Offload-aware GDSF** (`4x` reuse + `min(prefill_ns, host_restore_ns)` + `Anchor > Message > Endpoint`) |
| Single-stage or missing request dedup causing post-trunk suffix stampedes | **Two-stage hierarchical single-flight** (`admit_or_reuse_settled` + zero-spin `Condvar` + `claim_remaining_prefill`: `96 -> 32` pages) |
| Independent L1/L2 pools that drift on compaction or abort startup on bad `.ckpt` | **Strict `Memory ⊆ Disk` `CompositeStore`**, `on_compacted` forwarding, atomic `SlabPool` rollback & self-healing `.corrupt` quarantine |
| Unverified cleanup heuristics and raw buffer drops during live DMA | **Triple-ring `reconcile_and_settle(fence)`** (`leaked_pages == 0`), **8 TLA+ specs**, fail-closed `CopyEngineGate`, & leak-over-UAF `DrainGuard<T>` |

```mermaid
flowchart TB
  subgraph docs ["docs/ — Diátaxis + Institutional Memory (14 Indexed Collections)"]
    PORTAL["docs/README.md (Central Portal)"]
    PAP["papers/ (Brief · Philosophy · Whitepaper · Benchmarks)"]
    WIKI["wiki/ (Mental Models · 8 TLA+ Specs · Codecs · Encyclopedia)"]
    MEM["adr/ (0001..0009) · playbooks/ (PB-001..006) · post-mortems/ (PM-001..004) · knowledgebase/"]
    OPS["OPERATIONS.md · PRE_DEPLOYMENT_CHECKLIST.md · handoffs/ · reports/ · visuals/ (6 Plates)"]
    MAP["PROJECT_MAP.md · CODE_TO_DOC_MAP.md · api/ · roadmap/ · changelog/"]
  end
  subgraph code ["src/ (18 Rust Files · 21,947 LOC) · native/ (2) · specs/ (8 TLA+)"]
    T0["Tier 0: types · hash · geometry · rates"]
    T1["Tier 1: cache · reservation · migration"]
    T2["Tier 2: copy_gate · transfer"]
    T3["Tier 3: index · slab · record · tiered · codec/ + native/"]
    T4["Tier 4: session (SharedKvCacheEngine · SessionLease · H3CONT01)"]
    TLA["specs/*.tla + tests/integration.rs (8,000+ fuzzer steps)"]
  end
  PORTAL --> PAP
  PORTAL --> WIKI
  PORTAL --> MEM
  PORTAL --> OPS
  PORTAL --> MAP
  MAP -. "1-to-1 sync" .-> code
  T0 --> T1 --> T2 --> T3 --> T4
  TLA -. "verifies" .-> T4
```

---

## Project configuration

- **Language & Toolchain:** Rust Edition `2024`, MSRV `1.88` ([`Cargo.toml`](../Cargo.toml)); optional C++17 (`cc`) for `ZKV1` SIMD predictor (`native/kv_codec_cpu.cpp`).
- **Agent Operating Rules:** [`AGENTS.md`](../AGENTS.md), [`SOUL.md`](../SOUL.md), [`CLAUDE.md`](../CLAUDE.md), [`GEMINI.md`](../GEMINI.md), [`.github/copilot-instructions.md`](../.github/copilot-instructions.md), and [`CONSTITUTION.md`](CONSTITUTION.md).
- **Documentation Guardrails:** [`.docs-check.json`](../.docs-check.json), [`bin/docs-check.mjs`](../bin/docs-check.mjs) (v3.0.0 Zenith), and [`bin/docs-roll.mjs`](../bin/docs-roll.mjs).

---

## Reading paths by audience

| Audience | Recommended Path | Time |
| :--- | :--- | :---: |
| **Coding agent (immediate task)** | [`AGENTS.md`](../AGENTS.md) → [`SOUL.md`](../SOUL.md) → [Agent Handoff](handoffs/AGENT_HANDOFF.md) → [Code-to-Doc Map](CODE_TO_DOC_MAP.md) | ~4 min |
| **Library integrator** | [Getting Started](GETTING_STARTED.md) → [Public API](api/public-api.md) → [Error Taxonomy](api/errors.md) → [FAQ](knowledgebase/faq-and-edge-cases.md) | ~8 min |
| **On-call SRE / operator** | [Master Operations Runbook](OPERATIONS.md) → [Symptom Matrix](knowledgebase/symptom-diagnosis-matrix.md) → [Playbooks](playbooks/README.md) → [Pre-Deployment Checklist](PRE_DEPLOYMENT_CHECKLIST.md) | ~12 min |
| **Systems architect / maintainer** | [Visual Guide (6 Plates)](visuals/VISUAL_GUIDE.md) → [Mental Models](wiki/mental-models.md) → [Whitepaper](papers/whitepaper.md) → [TLA+ Specs](wiki/formal-tla-specifications-and-invariants.md) → [Strategy](handoffs/STRATEGY_AND_ARCHITECTURE.md) | ~25 min |
| **Executive / platform stakeholder** | [Companion Brief](papers/companion-brief.md) → [Stakeholder Handoff](handoffs/STAKEHOLDER_HANDOFF.md) → [Empirical Benchmarking](papers/empirical-benchmarking.md) → [`ROADMAP.md`](../ROADMAP.md) | ~10 min |

---

## Core Documentation Collections

| Collection | Diátaxis / Operational Role | Entrypoint |
|---|---|---|
| **Architecture** | System topology, 5-tier breakdown & hardware trait seams | [`docs/architecture/README.md`](architecture/README.md) |
| **API Reference** | Crate exports, RAII session bridge & `Error` taxonomy | [`docs/api/README.md`](api/README.md) |
| **Papers & Theory** | Companion Brief, Philosophy, Technical Whitepaper & Empirical Benchmarking | [`docs/papers/README.md`](papers/README.md) |
| **Architecture Decision Records** | 9 immutable MADR decisions (`ADR-0001`..`ADR-0009`) | [`docs/adr/README.md`](adr/README.md) |
| **Operational Playbooks** | 6 incident runbooks with Mermaid triage trees (`PB-001`..`PB-006`) | [`docs/playbooks/README.md`](playbooks/README.md) |
| **Blameless Post-Mortems** | 4 permanent root-cause reviews (`PM-001`..`PM-004`) | [`docs/post-mortems/README.md`](post-mortems/README.md) |
| **Knowledge Base** | Reconciliation architecture, symptom matrix & FAQ | [`docs/knowledgebase/README.md`](knowledgebase/README.md) |
| **Engineering Wiki** | Mental models, 8 TLA+ specs, binary wire formats & Metrics Encyclopedia | [`docs/wiki/README.md`](wiki/README.md) |
| **Crystallized Handoffs** | Engineering Docket, Pass 1–7 Strategy, Agent Packet & Stakeholder Brief | [`docs/handoffs/README.md`](handoffs/README.md) |
| **Forensic Reports** | Pass 1–7 source inventory, lock-order graph & invariant proof ledger | [`docs/reports/README.md`](reports/README.md) |
| **Architectural Visuals** | 6 pixel-QA'd 16:9 dark-mode Show-Don't-Tell blueprint plates | [`docs/visuals/README.md`](visuals/README.md) |
| **Roadmap Slices** | Autorolled horizon files (`now`, `next`, `later`, `discovery`, `decision-log`, `archive`) | [`docs/roadmap/README.md`](roadmap/README.md) |
| **Changelog Slices** | Autorolled release slices (`unreleased`, `v0.1.0`) | [`docs/changelog/README.md`](changelog/README.md) |

---

## Governance, Guides & Operations Index

| Document | Purpose |
|---|---|
| [Documentation Guide](DOCS_GUIDE.md) | GALXAI documentation sovereignty rules, layer tags, templates & `docs-check.mjs` diagnostics |
| [Project Map](PROJECT_MAP.md) | Authoritative file inventory across `src/`, `native/`, `specs/`, `tests/`, `bin/`, and `docs/` |
| [Code-to-Doc Map](CODE_TO_DOC_MAP.md) | Mandatory change synchronization matrix mapping every source module to its owning docs |
| [Engineering Constitution](CONSTITUTION.md) | Non-negotiable architectural laws, red lines, and zero-drift enforcement clauses |
| [Codebase Standards](CODEBASE_STANDARDS.md) | Rust Edition 2024 conventions, `unsafe` boundaries, clippy `-D warnings` & testing standards |
| [Getting Started](GETTING_STARTED.md) | 5-minute quickstart for building, running dual feature matrices & wiring `SharedKvCacheEngine` |
| [Master Operations Runbook](OPERATIONS.md) | Production operations manual covering admission, fence advancement, disk health & graceful shutdown |
| [Pre-Deployment Checklist](PRE_DEPLOYMENT_CHECKLIST.md) | Fail-closed pre-production readiness gate covering security, single-flight, VRAM & alerting |
| [Maintainer Guide](MAINTAINER.md) | Maintainer lifecycle, PR audit checklist, autorolling, TLA+ alignment & visual QA workflow |
| [Glossary](GLOSSARY.md) | Canonical definitions of KV-cache, VRAM aliasing, GDSF, single-flight & reconciliation terminology |
| [Security Best Practices](SECURITY_BEST_PRACTICES.md) | Tenant `cache_salt` isolation, OOM DoS bounds, crash-safe `.ckpt` handling & `DrainGuard<T>` DMA safety |
| [Releasing Guide](RELEASING.md) | SemVer release checklist, autoroller release cut (`docs-roll.mjs --release`) & pre-tag verification |
| [CI Integration Guide](CI_INTEGRATION.md) | Reproducible CI pipeline stages for dual-feature Rust builds, rustdoc, autoroll checks & SARIF 2.1.0 |

---

## Where to document what

- **New Architectural Decision:** Add `docs/adr/ADR-XXXX-*.md` from [`0000-adr-template.md`](adr/0000-adr-template.md) and index in [`docs/adr/README.md`](adr/README.md).
- **Operational Recovery Procedure:** Add `docs/playbooks/PB-XXX-*.md` (including triage card + Mermaid tree + verification) and index in [`docs/playbooks/README.md`](playbooks/README.md).
- **Incident or Structural Defect:** File `docs/post-mortems/PM-XXX-*.md` from [`0000-postmortem-template.md`](post-mortems/0000-postmortem-template.md) and link in [`docs/knowledgebase/symptom-diagnosis-matrix.md`](knowledgebase/symptom-diagnosis-matrix.md).
- **Deep Conceptual or Formal Guide:** Add to [`docs/wiki/`](wiki/README.md), [`docs/papers/`](papers/README.md), or [`docs/reports/`](reports/README.md).
- **Milestone / Release Tracking:** Edit [`docs/roadmap/`](roadmap/README.md) or [`docs/changelog/unreleased.md`](changelog/unreleased.md) and run `node bin/docs-roll.mjs`.

---

## Release & policy

- **[Maintainer Guide](MAINTAINER.md):** Review standards, autorolling commands & visual asset maintenance.
- **[Releasing Guide](RELEASING.md):** SemVer tagging & `node bin/docs-roll.mjs --release <X.Y.Z>` release cut.
- **[CI Integration Guide](CI_INTEGRATION.md):** Automated dual-feature Rust + GALXAI SARIF 2.1.0 CI workflow ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)).
- **[Security Best Practices](SECURITY_BEST_PRACTICES.md) & [`SECURITY.md`](../SECURITY.md):** Vulnerability disclosure, `cache_salt` isolation, OOM bounds & DMA safety.

---

## Local development

```bash
# 1. Dual-feature Rust lint & rustdoc audit (0 warnings)
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# 2. Full debug, release & pure-Rust test execution (65/65 default, 60/60 minimal)
cargo test
cargo test --release
cargo test --no-default-features

# 3. Zero-drift GALXAI documentation sovereignty checks (0 errors)
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

---

## Principles

1. **Zero-Bloat Sovereignty:** One standalone Rust crate (`4` core deps + optional `codec`), zero async-runtime or RPC framework lock-in.
2. **Formal Invariants First:** All 8 TLA+ specs paired with runtime `verify_invariants()`, `verify_subset_invariant()`, and `reconcile_and_settle().leaked_pages == 0`.
3. **Fail-Closed Integrity, Self-Healing Storage:** Leak-over-UAF `DrainGuard<T>`, permanent `CopyEngineGate::poison`, pre-allocation decoder bounds, and `.corrupt` startup quarantine.
4. **Zero Duplicate Agent Work:** Atomic `O(1)` `admit_or_reuse_settled` + zero-spin `Condvar` two-stage hierarchical single-flight + multi-hop LCA pruning.
5. **Compiled Documentation Parity:** Every doc claim, link, `#anchor`, and metric mechanically verified in CI alongside Rust tests.
