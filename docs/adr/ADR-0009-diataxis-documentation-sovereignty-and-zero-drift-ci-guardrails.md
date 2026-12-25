<!-- [LAYER: UI] -->
# ADR-0009: Diátaxis + Institutional Memory Documentation Sovereignty & Zero-Drift CI Guardrails

## Status

**Accepted** — Implemented & Verified (`bin/docs-check.mjs`, `bin/docs-roll.mjs`, `.docs-check.json`, `docs/`).

## Context

Complex systems libraries rapidly accumulate documentation drift: broken relative links, stale README metrics, undocumented failure modes, orphaned runbooks, and machine-local file paths leaked into prose. Adopting the strict GALXAI documentation sovereignty standard from `HEAV3NS-MICRO` turns documentation into a mechanically verified, CI-enforced engineering surface.

## Decision

1. **Diátaxis + Institutional Memory Taxonomy**:
   - Separate Tutorials (`docs/GETTING_STARTED.md`), Operations & Incident Playbooks (`docs/OPERATIONS.md`, `docs/playbooks/PB-XXX-*.md`), Reference (`docs/api/`, `docs/PROJECT_MAP.md`, `docs/CODE_TO_DOC_MAP.md`), Explanation & Visuals (`docs/wiki/`, `docs/architecture/`, `docs/visuals/`), Decision Provenance (`docs/adr/ADR-XXXX-*.md`), Blameless Post-Mortems (`docs/post-mortems/PM-XXX-*.md`), Knowledge Base (`docs/knowledgebase/`), and Crystallized Handoffs (`docs/handoffs/`).
2. **Executable Zero-Dependency Guardrails**:
   - [`bin/docs-check.mjs`](../../bin/docs-check.mjs) (`v3.0.0` Zenith) validates required files (`DOC-REQ-001`), `<!-- [LAYER: UI] -->` and `# [LAYER: INFRASTRUCTURE]` headers (`DOC-LAY-*`, `DOC-CFG-*`), single H1 and labeled code fences (`DOC-STY-*`), repository-relative links & exact GitHub `#anchor` headings (`DOC-LNK-*`, `DOC-ANC-001`), secret & local-path leakage (`DOC-SEC-*`), mandatory ADR/Playbook/Post-mortem template headings (`DOC-TPL-001`), 100% collection `README.md` indexing and `docs/README.md` reachability (`DOC-IDX-*`), autoroll line caps (`DOC-ROL-*`), `README.md` blueprint sections (`DOC-RDM-001`), and `llms.txt` integrity (`DOC-LLM-001`).
   - [`bin/docs-roll.mjs`](../../bin/docs-roll.mjs) atomically synchronizes `ROADMAP.md` (`<= 160` lines) from `docs/roadmap/` and `CHANGELOG.md` (`<= 160` lines) from `docs/changelog/` with midnight-safe date stability.
3. **Show-Don't-Tell Dark Blueprint Visuals**:
   - Visual plates in [`docs/visuals/`](../visuals/README.md) adhere to the 85/15 physical-mechanism pedagogy and 6-Point Pixel QA Gate (`read_file` verification before embedding).

## Consequences

- **Positive**: Documentation drift, broken anchors, unindexed files, and accidental secret/local-path leaks fail closed mechanically in milliseconds with optional `--json` and `--sarif` diagnostics.
- **Trade-offs / Mitigations**: Adding any new documentation file requires adding a Markdown link in its directory `README.md` (and `docs/README.md` for new collections) and starting with `<!-- [LAYER: UI] -->`.

## Verification

```bash
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs .
node bin/docs-check.mjs . --json
```
