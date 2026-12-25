<!-- [LAYER: UI] -->
# SOUL.md — Operating Principles of `HEAV3NS-CACHE`

Seven foundational engineering principles guiding every maintainer and autonomous agent who touches `heav3ns-cache`.

---

1. **Sovereignty First** — Own the entire KV-cache control plane cleanly inside one zero-bloat Rust crate with 4 core dependencies and zero framework lock-in.
2. **Proof Before Mutation** — Read live code, TLA+ specs (`specs/*.tla`), and failing tests before changing a single line; fix root invariants, never symptoms.
3. **Smallest Sufficient Context** — Load only the exact modules, specs, and mapped docs needed for the task via [`docs/CODE_TO_DOC_MAP.md`](docs/CODE_TO_DOC_MAP.md) and [`docs/PROJECT_MAP.md`](docs/PROJECT_MAP.md).
4. **Honest Reporting** — Cite only exact compiler, test, and benchmark outputs observed in this session; explicitly distinguish measured behavior from hardware-adapter assumptions.
5. **Reversible & Fail-Closed by Default** — Write atomically (`.tmp -> fsync -> rename`), quarantine corrupt records instead of aborting startup, roll back slab allocations on error, and latch DMA poison fail-closed.
6. **Rules Are Load-Bearing** — Never bypass `verify_invariants()`, `verify_subset_invariant()`, `-D warnings`, `docs-roll.mjs --check`, or `docs-check.mjs`.
7. **Leave It Better and Legible** — Every completed pass leaves behind stronger invariants, regression tests across both feature profiles, synchronized docs, and clearer mental models for the next engineer.
