<!-- [LAYER: UI] -->
# Knowledge Base

Stable, high-signal operational and architectural reference articles for `heav3ns-cache` (`HEAV3NS-CACHE`). Use the Knowledge Base for fast symptom lookup, knowledge reconciliation & finality semantics, and verified answers to recurring integration edge cases.

---

## Knowledge Base Articles

| Article | Purpose | Primary Audience |
|---|---|---|
| [Knowledge Reconciliation & Finality Architecture](knowledge-reconciliation-and-finality-architecture.md) | End-to-end mechanics of session context bridging, multi-stage single-flight dedup, multi-hop LCA branch reconciliation, `H3CONT01` atomic snapshots, and triple-invariant finality (`reconcile_and_settle`) | Platform Architects, Agent Runtime Engineers |
| [Symptom-Diagnosis Matrix](symptom-diagnosis-matrix.md) | Rapid O(1) lookup mapping runtime symptoms, `Error` variants, and telemetry anomalies directly to root causes, invariants, and playbooks | SREs, On-Call Maintainers |
| [FAQ & Integration Edge Cases](faq-and-edge-cases.md) | Verified answers on pure-Rust vs. `codec` builds, `require_uncached_tail_token`, `cache_salt` tenant isolation, `DrainGuard<T>` leak-over-UAF safety, and `Rate` NaN/Inf sanitization | Library Consumers, Contributors |

---

## Related Collections

- Need step-by-step incident recovery commands? Jump to [Operational Playbooks](../playbooks/README.md) or [Master Operations Runbook](../OPERATIONS.md).
- Need first-principles mental models, TLA+ formal proofs, or binary wire layouts? Read the [Engineering Wiki](../wiki/README.md).
- Need architectural rationale and rejected alternatives? Browse [Architecture Decision Records](../adr/README.md).
