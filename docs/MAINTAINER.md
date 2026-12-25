<!-- [LAYER: UI] -->
# Maintainer Guide

Operational workflow and review standards for core maintainers of `heav3ns-cache` (`HEAV3NS-CACHE`).

---

## 1. Producer-Before-Consumer Review Discipline

Every pull request MUST pass through four review lenses before merge:
1. **Invariant & TLA+ Lens:** Does the change preserve all 8 specifications in [`specs/`](../specs/CacheOwnership.tla) and keep `reconcile_and_settle().leaked_pages == 0`?
2. **Dependency & Feature-Matrix Lens:** Does [`Cargo.toml`](../Cargo.toml) stay free of runtime bloat, and do **both** default (`codec`) and `--no-default-features` pass with `0` warnings?
3. **Failure-Mode & Fault-Injection Lens:** Are error paths transactional (e.g., `MemoryStore` slab rollback, `.tmp` cleanup, parent preservation on failed inbound restore, fail-closed `Error::Checksum`)?
4. **Documentation Sovereignty Lens:** Are all affected files in [`docs/CODE_TO_DOC_MAP.md`](CODE_TO_DOC_MAP.md) updated synchronously with `0` `docs-check.mjs` errors and `0` `docs-roll.mjs` drift?

---

## 2. Managing Autorolled Roadmap & Changelog Slices

Never edit inside `<!-- AUTOROLL:START -->` .. `<!-- AUTOROLL:END -->` in root [`ROADMAP.md`](../ROADMAP.md) or [`CHANGELOG.md`](../CHANGELOG.md) by hand. Edit the authoritative slices in `docs/roadmap/` and `docs/changelog/`, then run:

```bash
# Synchronize root views & directory indexes atomically
node bin/docs-roll.mjs

# Add a changelog bullet directly via CLI
node bin/docs-roll.mjs --add-changelog "Short title" --section Added --summary "Concise verified change."

# Mark a roadmap item complete & auto-promote Ready items from next.md
node bin/docs-roll.mjs --complete "<title substring>"

# Verify zero drift before committing
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

---

## 3. Visual Asset Maintenance

When an architectural mechanism changes materially enough to require updating a visual plate in [`docs/visuals/`](visuals/README.md):
1. Bump the asset SemVer suffix (`_v1.0.0.jpg` → `_v1.1.0.jpg` or `_v2.0.0.jpg`).
2. Verify all 6 Maintainer Visual Immersion QA gates (5-second squint test, zero prose sentences, verbatim identifiers, zero overlaps, proportional honesty, headless purity).
3. Update [`docs/visuals/VISUAL_GUIDE.md`](visuals/VISUAL_GUIDE.md), [`docs/visuals/README.md`](visuals/README.md), and root [`README.md`](../README.md), then run `node bin/docs-check.mjs . --strict-readme`.

---

## 4. Full Pre-Merge Verification Command

```bash
cargo clippy --all-targets -- -D warnings && \
cargo clippy --no-default-features --all-targets -- -D warnings && \
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps && \
cargo test && \
cargo test --release && \
cargo test --no-default-features && \
node bin/docs-roll.mjs --check --json && \
node bin/docs-check.mjs . --strict-readme
```
