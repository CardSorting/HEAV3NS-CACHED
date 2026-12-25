<!-- [LAYER: UI] -->
# ADR-0000: Decision Title

## Status

**Proposed** | **Accepted** | **Superseded by ADR-XXXX** — Version & Verification Summary.

## Context

Describe the technical problem, operational failure mode, or architectural ceiling observed in live code or formal TLA+ models. Cite exact source files and empirical symptoms.

## Decision

Specify the exact structural change, invariant, data structure, or API boundary introduced. List owning modules and concrete guarantees.

## Consequences

- **Positive**: Quantified or formally proven improvements (invariants enforced, work eliminated, complexity bounds).
- **Trade-offs / Mitigations**: Bounded memory, API constraints, or feature-flag boundaries and how they are contained.

## Verification

```bash
cargo test
cargo clippy --all-targets -- -D warnings
node bin/docs-check.mjs .
```
