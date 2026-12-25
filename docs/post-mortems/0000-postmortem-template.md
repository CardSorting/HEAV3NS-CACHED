<!-- [LAYER: UI] -->
# PM-XXXX: Blameless Post-Mortem Template

**Date:** `YYYY-MM-DD`  
**Severity:** `P0 | P1 | P2`  
**Status:** `Draft | Final`  
**Affected Modules:** [`src/<module>.rs`](../../src/lib.rs)

---

## Summary

Concise, factual statement of what failed, what observable invariant or performance ceiling was breached, the blast radius, and how the failure was permanently resolved.

---

## Root cause

Technical causal chain explaining *why* the previous state machine or memory/persistence invariant allowed the failure mode. Cite exact symbols, file paths, and formal TLA+ models where relevant.

---

## Action items

| Priority | Action | Owner / Module | Status |
|---|---|---|---|
| P0 | Architectural invariant fix (no monkey patches) | [`src/<module>.rs`](../../src/lib.rs) | Completed |
| P1 | Deterministic regression test | [`tests/integration.rs`](../../tests/integration.rs) | Completed |
| P2 | Operational playbook & ADR linkage | [`docs/playbooks/README.md`](../playbooks/README.md) | Completed |

---

## Lessons learned

- **What held up:** Existing invariants or tests that narrowed the blast radius or exposed the defect quickly.
- **What failed:** Structural assumption that broke under concurrency, resource exhaustion, or crash boundaries.
- **Systemic guardrails added:** Mechanical checks (`verify_invariants()`, TLA+ assertions, CI gates) that make regression impossible.

---

## Verification

Exact reproducible commands verifying the fix and confirming zero regressions:

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```
