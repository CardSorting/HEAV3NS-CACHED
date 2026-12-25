<!-- [LAYER: UI] -->
# Engineering Philosophy — Distilled Substrate Sovereignty

<p align="center">
  <a href="README.md">Papers Hub</a> ·
  <a href="companion-brief.md">Companion Brief</a> ·
  <a href="whitepaper.md">Whitepaper</a> ·
  <a href="empirical-benchmarking.md">Empirical Benchmarking</a> ·
  <a href="../CONSTITUTION.md">Constitution</a>
</p>

Why `HEAV3NS-CACHE` refuses runtime bloat, monkey patches, heuristic cleanup, and silent failure — and what principles guided every decision across Passes 1–7.

---

## 1. Distillation Over Accumulation

Inference engines routinely accumulate HTTP routers, async runtimes, schema compilers, tokenizer tables, and UI servers around their KV cache until the cache cannot be extracted, tested deterministically, or embedded anywhere else.

`HEAV3NS-CACHE` reverses that entropy:
- **Salvage the mathematics, discard the scaffolding.** Preserve every hard-fought systems invariant — 64-token salted prefix hashing, offload-aware GDSF, aliased snapshot clamping, VMM migration, `CopyEngineGate`, `ZKV1`/`GKV1` codecs, `WindowCoalescer`, `CompositeStore`, and all 8 TLA+ specifications — while stripping every framework dependency.
- **Four core crates forever.** Keeping the pure-Rust core at `blake2`, `crc32fast`, `libc`, and `twox-hash` guarantees instant compilation, zero async-runtime lock-in, and complete portability from macOS laptops to Linux GPU clusters.

---

## 2. Formal Invariants Before Heuristics

Heuristics fail silently at 3:00 AM under tail pressure; state-machine invariants fail loudly in testing before shipping.

- Every critical resource lifecycle in `HEAV3NS-CACHE` maps directly to a TLA+ specification in [`specs/`](../../specs/CacheOwnership.tla) AND a runtime `verify_invariants()` method.
- Whenever Passes 4–7 uncovered a ceiling (such as KV-first allocation poisoning aliased snapshots in [PM-001](../post-mortems/PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md) or post-trunk suffix stampedes in [PM-003](../post-mortems/PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md)), we followed **Producer-Before-Consumer**: repair the underlying allocator, tier store, or single-flight coordinator rather than layering fragile workarounds at callers.

---

## 3. Fail-Closed Integrity, Self-Healing Availability

Hardware fails, processes receive `SIGKILL` mid-write, networks drop, and hostile payloads arrive. `HEAV3NS-CACHE` separates **corrupt state** (which must fail closed) from **recoverable storage** (which must self-heal):
- **Never corrupt memory to save RAM:** `DrainGuard<T>` deliberately leaks a pinned `SlabPool` rather than unmapping it under live DMA (leak-over-UAF).
- **Never continue after hardware context loss:** A poisoned `CopyEngineGate` remains terminally `Error::Poisoned` until the worker recycles.
- **Never brick a cache directory over one bad file:** `scan_directory` isolates crash-truncated or tampered `.ckpt` files into `*.corrupt` quarantine while recovering every intact record cleanly.
- **Never allocate before validating bounds:** All codec and snapshot decoders reject oversized length headers before invoking `Vec::with_capacity`.

---

## 4. Concurrency Without Waste, Finality Without Leaks

In multi-agent inference, uncoordinated parallelism multiplies work (`duplicate`/`triple` prefill) and leaks orphaned speculative context.
- **Two-stage hierarchical single-flight** (`admit_or_reuse_settled` + zero-spin `Condvar` + `claim_remaining_prefill`) guarantees that shared trunks and shared suffixes execute **exactly once**.
- **RAII ownership (`SessionLease`)** ensures even a thread panic releases GPU pins and fails over queued followers atomically.
- **Mechanical settlement (`reconcile_divergent_branches` + `reconcile_and_settle`)** turns "probably cleaned up" into an audited mathematical assertion (`leaked_pages == 0`).

---

## 5. Documentation as a Compiled Surface

Prose that drifts from source code is worse than no documentation because it misleads responders during live incidents. By enforcing GALXAI zero-drift guardrails (`bin/docs-check.mjs`, `bin/docs-roll.mjs`, `docs/CODE_TO_DOC_MAP.md`), documentation becomes a mechanically verified engineering artifact held to the same `-D warnings` bar as Rust code.
