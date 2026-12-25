<!-- [LAYER: UI] -->
# Pre-Deployment Checklist

Fail-closed readiness gate required before embedding `heav3ns-cache` into a production inference fleet or cutting a release artifact.

---

## 1. Build, Feature-Matrix & Static Verification

- [ ] `cargo clippy --all-targets -- -D warnings` exits `0` (`0` warnings).
- [ ] `cargo clippy --no-default-features --all-targets -- -D warnings` exits `0` (`0` warnings).
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` exits `0` (`0` warnings).
- [ ] `cargo test` (`65/65`), `cargo test --release` (`65/65`), and `cargo test --no-default-features` (`60/60`) all exit `0`.
- [ ] `node bin/docs-roll.mjs --check --json` and `node bin/docs-check.mjs . --strict-readme` exit `0`.

---

## 2. Multi-Tenant & Security Isolation

- [ ] Per-tenant cryptographic `cache_salt` is injected into every `ContinuationHeader` / `PrefixHistory` crossing security boundaries ([`docs/SECURITY_BEST_PRACTICES.md`](SECURITY_BEST_PRACTICES.md)).
- [ ] Ephemeral or sensitive workloads explicitly set `PrefixCacheWritePolicy::GpuOnly` or `PrefixCacheWritePolicy::NoStore`.
- [ ] `DiskStore` cache directories have exclusive ownership (`0700` permissions) and are protected by `DirectoryLock::acquire`.
- [ ] `ContinuationStore::with_limits(max_entries, max_bytes)` is sized to host memory budgets.

---

## 3. Concurrency, VRAM & Multi-Tier Lifecycle Wiring

- [ ] Ingress uses `SharedKvCacheEngine::admit_or_reuse_settled` (not raw unlocked check-then-act) to guarantee `O(1)` TOCTOU-free idempotent replay.
- [ ] Follower threads execute the full Stage-2 `wait_until_claimed(timeout)` / `claim_remaining_prefill()` loop so post-trunk suffix stampedes cannot occur ([PB-002](playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md)).
- [ ] Long prefill tasks invoke `lease.heartbeat()` and a background ticker executes `reap_expired_sessions(max_idle)`.
- [ ] Every completed GPU fence calls `reconcile_and_settle(completed_fence)` and alerts P0 if `leaked_pages > 0` or `!invariants_ok`.
- [ ] Hybrid attention + SSM deployments reserve snapshot rows before allocating writable KV pages (`allocate_snapshot_preserving_pages` / `plan_session_cuts`).
- [ ] Tensor-parallel ranks call `agree_sharded_records` after startup recovery before serving restores.

---

## 4. Shutdown, Recovery & Alerting Verification

- [ ] Worker `SIGTERM` handler invokes `close_gracefully(completed_fence, Some(continuation_snapshot_path))` so `DrainGuard<T>` drains active DMA, `DiskStore::save_catalog()` writes `FLRCAT01`, and `H3CONT01` saves atomically.
- [ ] Monitoring alerts are wired to `CopyEngineGate::is_poisoned()` (P1 fail-closed recycle per [PB-006](playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md)), `disk.in_backoff()` ([PB-004](playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md)), and `*.ckpt.corrupt` rate ([PB-003](playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md)).
