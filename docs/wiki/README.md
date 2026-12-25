<!-- [LAYER: UI] -->
# Engineering Wiki

Deep conceptual and first-principles guides explaining *how* and *why* `heav3ns-cache` (`HEAV3NS-CACHE`) works under the hood—spanning physical mental models, formal TLA+ state-machine proofs, and lossless binary wire formats.

---

## Wiki Articles

| Guide | Topics Covered | Related Assets |
|---|---|---|
| [Maintainer Mental Models](mental-models.md) | 7 core physical mental models: 64-token salted prefix trees, snapshot-first aliased VRAM, `junk_pages` fence masking, offload-aware GDSF, `CopyEngineGate` wave fairness, `Memory ⊆ Disk` hierarchy, and hierarchical single-flight funnels | [Visual Guide](../visuals/VISUAL_GUIDE.md) |
| [Formal TLA+ Specifications & Invariants](formal-tla-specifications-and-invariants.md) | Complete index and invariant mapping for all 8 salvaged TLA+ specs in `specs/*.tla` and their corresponding runtime `verify_invariants()` checks | [`specs/`](../../specs/CacheOwnership.tla) |
| [Lossless Codecs & Record Wire Formats](lossless-codecs-and-record-wire-format.md) | Byte-level layout of `ZKV1/v1` (64-pivot f32 matrix predictor + Zstd), `GKV1/v2` (32-way rANS32 GPU/CPU lossless codec), `FLARECKP` `.ckpt v3/v4`, `FLRCAT01` `.catalog`, and `H3CONT01` continuation vaults | [`src/codec/mod.rs`](../../src/codec/mod.rs), [`src/record.rs`](../../src/record.rs) |
| [Metrics, Formulas & Memory Encyclopedia](metrics-and-memory-encyclopedia.md) | Exact GDSF & `RestoreProfitability` equations, alignment/gate constants, and verbatim `EngineTelemetry`, `CacheStats`, `CopyGateStats`, `StoreStats`, `FinalityReport` & `ReconciliationAuditEntry` schemas | [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs), [`src/tiered.rs`](../../src/tiered.rs) |

---

## Reading Order

New maintainers should start with [Maintainer Mental Models](mental-models.md) paired with [Visual Architecture Guide](../visuals/VISUAL_GUIDE.md), then read [Formal TLA+ Specifications & Invariants](formal-tla-specifications-and-invariants.md) before modifying any allocator, eviction, or concurrency code.
