<!-- [LAYER: UI] -->
# Documentation Guide (GALXAI Sovereignty Standard)

This repository enforces **zero-drift documentation sovereignty** using the exact Diátaxis + Operational taxonomy and zero-dependency CI tooling modeled after `HEAV3NS-MICRO` (`bin/docs-check.mjs` v3.0.0 Zenith and `bin/docs-roll.mjs`).

---

## 1. Seven Non-Negotiable Documentation Laws

1. **Documentation Follows Implementation:** Every metric, error variant, method signature, and constant MUST match compiled Rust code (`src/`) and verified command output. Never extrapolate or fabricate telemetry.
2. **Exclusive Diátaxis + Operational Homes:** Tutorials (`GETTING_STARTED.md`), conceptual deep dives (`wiki/`), stable references (`knowledgebase/`, `api/`), durable architectural rationale (`adr/`), incident playbooks (`playbooks/`), blameless post-mortems (`post-mortems/`), visuals (`visuals/`), and handoffs (`handoffs/`) never blur roles.
3. **Repository-Relative Links & Verified `#anchors`:** All Markdown links and `<img src>` paths MUST be repository-relative. Never commit `file://`, `/Users/...`, `/home/...`, or root-escaping `../`. Both target paths and GitHub-flavored `#anchor` headings are mechanically verified.
4. **Mandatory Layer Tagging:** Every Markdown file starts on line 1 with `<!-- [LAYER: UI] -->`. `Cargo.toml` starts on line 1 with `# [LAYER: INFRASTRUCTURE]`.
5. **100% Index & Portal Completeness:** Every `.md` file inside any indexed collection MUST be linked from that folder's `README.md`, and every collection `README.md` MUST be linked from [`docs/README.md`](README.md).
6. **Zero-Drift Autorolling:** Root [`ROADMAP.md`](../ROADMAP.md) and [`CHANGELOG.md`](../CHANGELOG.md) are generated views (`<= 160` lines) synced atomically from `docs/roadmap/` and `docs/changelog/` via `node bin/docs-roll.mjs`.
7. **Zero Secret or Local-Path Leakage:** Credentials, private keys, and local machine paths fail closed in `docs-check.mjs`.

---

## 2. Mandatory Template Contracts (`DOC-TPL-001`)

| Collection | File Pattern | Mandatory `##` Headings |
|---|---|---|
| ADRs | `docs/adr/ADR-*.md` | `Status`, `Context`, `Decision`, `Consequences`, `Verification` |
| Playbooks | `docs/playbooks/PB-*.md` | `Triage at a glance`, `Remediation steps`, `Verification` |
| Post-Mortems | `docs/post-mortems/PM-*.md` | `Summary`, `Root cause`, `Action items`, `Lessons learned`, `Verification` |
| Root README | `README.md` | `Quickstart`, `Architecture`, `Implementation Boundary`, `Documentation Portal`, `Verification / Standards` |

---

## 3. Show-Don't-Tell Visual Standard

Architectural illustrations in [`docs/visuals/`](visuals/README.md) follow an **85/15 physical-mechanism-to-text ratio** on a 16:9 dark-mode blueprint canvas with zero prose sentences, exact verbatim Rust identifiers, headless purity (no fake dashboards), and mandatory 6-Point Pixel QA before embedding.

---

## 4. Executable Guardrail Commands

```bash
# Synchronize autorolled ROADMAP.md & CHANGELOG.md (midnight-safe atomic writes)
node bin/docs-roll.mjs

# Verify zero autoroll drift (CI check mode)
node bin/docs-roll.mjs --check --json

# Run full fail-closed documentation audit (human, JSON, or SARIF 2.1.0)
node bin/docs-check.mjs . --strict-readme
node bin/docs-check.mjs . --json
node bin/docs-check.mjs . --sarif > docs-check.sarif
```
