<!-- [LAYER: UI] -->
# Claude Code Operating Entrypoint

Read and follow [`AGENTS.md`](AGENTS.md) (5-tier architecture, formal TLA+ invariants, zero-bloat dependency boundary, and verification rubric) and [`SOUL.md`](SOUL.md) (operating principles) before editing any file.

- **Fast Agent Onboarding:** [`docs/handoffs/AGENT_HANDOFF.md`](docs/handoffs/AGENT_HANDOFF.md)
- **Code-to-Doc Sync Map:** [`docs/CODE_TO_DOC_MAP.md`](docs/CODE_TO_DOC_MAP.md)
- **Mandatory Gate:** Dual-feature `cargo clippy -- -D warnings`, `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`, `cargo test` (default + `--no-default-features`), `node bin/docs-roll.mjs --check --json`, and `node bin/docs-check.mjs . --strict-readme`.
