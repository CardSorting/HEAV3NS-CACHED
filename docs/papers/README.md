<!-- [LAYER: UI] -->
# Papers & Theoretical Foundations

<p align="center">
  <a href="../README.md">Docs Hub</a> ·
  <a href="companion-brief.md">Companion Brief</a> ·
  <a href="philosophy.md">Philosophy</a> ·
  <a href="whitepaper.md">Technical Whitepaper</a> ·
  <a href="empirical-benchmarking.md">Empirical Benchmarking</a> ·
  <a href="../wiki/README.md">Wiki</a> ·
  <a href="../reports/README.md">Forensic Reports</a>
</p>

Theoretical doctrine, formal mathematical models, philosophical foundations, and workspace-verified empirical evidence for **HEAV3NS-CACHE** (`heav3ns-cache` v0.1.0).

---

## Papers Index

| Paper | Scope | Key Topics |
| :--- | :--- | :--- |
| **[Companion Brief](companion-brief.md)** | Executive & SRE Overview | Live workspace-verified footprint (`18` Rust files · `21,947` LOC, `2` native codecs · `3,152` LOC, `8` TLA+ specs · `2,149` LOC, `6` pure trait seams, `65/65` default & `60/60` pure-Rust tests) and operational value proposition. |
| **[Engineering Philosophy](philosophy.md)** | Design Values & Doctrine | Minimalist substrate sovereignty, formal invariants before optimization, leak-over-UAF hardware safety, zero-spin coordination, and mechanical finality over best-effort heuristics. |
| **[Technical Whitepaper](whitepaper.md)** | Formal Substrate Specification | Salted 64-token `BLAKE2b-128` prefix trees, offload-aware GDSF priority equations, snapshot-first aliased VRAM bounds, `CopyEngineGate` bounded fairness, lossless `ZKV1`/`GKV1` coding, strict `Memory ⊆ Disk` hierarchy, and two-stage hierarchical single-flight with multi-hop LCA finality. |
| **[Empirical Benchmarking & Verification](empirical-benchmarking.md)** | Proof Suite & Stress Dynamics | Reproducible measurements across `8,000+` randomized TLA+ state-machine fuzzer steps (`CacheOwnership`, `AliasedPagePool`, `AsyncTransferPipeline`), `96 -> 32` & `160 -> 48` single-flight dedup ratios, adversarial OOM/corruption proofs, and transparent hardware-boundary separation. |

---

## Reading Order

1. **Executives & Platform Evaluators:** Start with **[Companion Brief](companion-brief.md)** and **[Stakeholder Handoff](../handoffs/STAKEHOLDER_HANDOFF.md)**.
2. **Systems Architects:** Read **[Engineering Philosophy](philosophy.md)** followed by **[Technical Whitepaper](whitepaper.md)**.
3. **Performance & Verification Engineers:** Audit **[Empirical Benchmarking & Verification](empirical-benchmarking.md)** alongside **[Pass 1–7 Forensic Reconciliation Report](../reports/PASS-1-TO-7-FORENSIC-RECONCILIATION-REPORT.md)**.

---

## Verification

All quantitative metrics across these papers are directly reproducible from the workspace root:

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
