<!-- [LAYER: UI] -->
# PM-003: Post-Trunk Suffix Stampede & Exact Host-Hit Blindspot

**Date:** 2026-12-25  
**Severity:** P1 — Duplicate Prefill Compute & Runaway Agent Context Waste  
**Status:** Final (Permanently Resolved Across Passes 5–6)  
**Affected Modules:** [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs), [`docs/visuals/VISUAL_GUIDE.md`](../visuals/VISUAL_GUIDE.md)

---

## Summary

Two duplicate-compute blindspots surfaced during multi-agent concurrent prefill stress audits: (1) when 4+ concurrent sessions shared a 256-token trunk and diverged into 2 shared sub-tasks (`Trunk + TaskA` × 2, `Trunk + TaskB` × 2), single-stage trunk coalescing deduplicated only the trunk while waking both `TaskB` followers simultaneously into a **post-trunk suffix stampede**, and (2) when an incoming prompt matched an exact full-length checkpoint resident on L1/L2 host storage (or required a final uncached decode token), admission failed to reuse the host hit or join an in-flight inbound restore. Passes 5–6 resolved both via **two-stage hierarchical single-flight** (`claim_post_wait_execution` / `claim_remaining_prefill` / `wait_until_claimed`), exact host hit lookup with `require_uncached_tail_token` + `lookup_below`, Stage-2 `join_matching_inbound`, and Stage-4 `RestoreProfitability` gating.

---

## Root cause

1. **Single-stage coalescing cliff:** After Leader `T1` settled the shared 256-token trunk, waiting sessions `T2` (`Trunk + TaskA`), `T3` (`Trunk + TaskB`), and `T4` (`Trunk + TaskB`) woke up concurrently. Because no second-stage election ran on their remaining uncached suffix tokens, `T3` and `T4` both computed `TaskB` (wasting 8 KV pages of redundant GPU prefill per duplicate sibling).
2. **Exact-length host hit & uncached tail mismatch:** LLM decode engines typically require at least 1 uncached token at the tail of a prompt to produce logits for the next step. Without `require_uncached_tail_token` and `PrefixCheckpointCache::lookup_below`, an exact full-prompt hit could either skip a usable prefix-minus-one checkpoint or misalign with host-tier checkpoints.
3. **TOCTOU window on idempotent retries:** Checking `find_settled_continuation` outside the engine lock before calling `admit()` left a check-then-act race where two retries could both enter prefill.

---

## Action items

| Priority | Action | Owner / Module | Status |
|---|---|---|---|
| P0 | Implement Stage-2 hierarchical suffix election via `claim_post_wait_execution` / `SessionLease::claim_remaining_prefill` / `wait_until_claimed` (verified `96 -> 32` pages, `0` duplicate trunk, `0` duplicate suffix) | [`src/session.rs`](../../src/session.rs) | Completed |
| P0 | Add exact host hit resolution, `with_require_uncached_tail_token`, `lookup_below`, `join_matching_inbound`, and `RestoreProfitability` gate | [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs) | Completed |
| P0 | Add atomic TOCTOU-free `SharedKvCacheEngine::admit_or_reuse_settled` backed by `O(1)` `by_prefix` / `by_prompt_digest` indexes | [`src/session.rs`](../../src/session.rs) | Completed |
| P1 | Add concurrent 4-agent hierarchical dedup and 8-sibling trunk coalescing integration tests (`160 -> 48` pages and `96 -> 32` pages) | [`tests/integration.rs`](../../tests/integration.rs) | Completed |
| P2 | Visualize the exact physical dedup funnel in [Visual Plate 2](../visuals/VISUAL_GUIDE.md#plate-2--hierarchical-single-flight-dedup-funnel) and codify in [ADR-0007](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md) | [`docs/visuals/`](../visuals/README.md) | Completed |

---

## Lessons learned

- **What held up:** Zero-spin `Condvar` coordination in `SharedKvCacheEngine` already decoupled leader completion from follower wakeup cleanly, allowing Stage-2 suffix re-election to layer directly on top without busy waiting.
- **What failed:** Assuming single-flight deduplication is a one-shot decision at initial session admission rather than a recursive/hierarchical funnel across branching agent prompts.
- **Systemic guardrails added:** `SingleFlightCoordinator` tracks `prefill_dedup_hits`, `trunk_dedup_hits`, `inbound_dedup_hits`, and `leader_failovers` as first-class `EngineTelemetry` counters verified in integration tests.

---

## Verification

```bash
cargo test hierarchical_single_flight
cargo test shared_trunk_coalescing
cargo test admit_or_reuse_settled
cargo test restore_profitability
```

Verified `96 -> 32` pages (`3x` reduction, `0` duplicate trunk pages, `0` duplicate suffix pages) for 4-way branching agents and `160 -> 48` pages for 8 diverging siblings.
