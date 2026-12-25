<!-- [LAYER: UI] -->
# PB-002: Single-Flight Leader Failover, Suffix Stampede & Stale Session Reaping

**Severity:** P1 — Concurrency Safety & Duplicate Compute Prevention  
**Scope:** [`src/session.rs`](../../src/session.rs), [`docs/adr/ADR-0007`](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| Duplicate GPU prefill compute across concurrent sibling agents | `telemetry.prefill_dedup_hits == 0` or `trunk_dedup_hits == 0` despite shared prompts | Callers bypassing `SharedKvCacheEngine` or using mismatched `cache_salt` / `model_id` | Compare `ContinuationHeader` fields (`model_id`, `kv_schema_hash`, `cache_salt`) across requests |
| Post-trunk suffix stampede when 2+ branches share suffix after common trunk | Multiple followers computing identical suffix tokens after trunk wakes | Callers skipping Stage-2 `lease.claim_remaining_prefill()` / `lease.wait_until_claimed(timeout)` | Audit follower wakeup code path after `lease.wait_until_ready(timeout)` |
| Follower threads block until `WaitOutcome::TimedOut` | `single_flight.prefill_flight_count() > 0` with stagnant leader | Crashed or hung leader failed to call `heartbeat()`, `settle()`, or drop its `SessionLease` | Inspect `engine.inspect_session(leader_id)` and last heartbeat age |
| Retrying an already-settled prompt recomputes KV pages | Duplicate `admit()` instead of `admit_or_reuse_settled()` | Missing idempotent replay check on retry boundary | Switch ingress path to `SharedKvCacheEngine::admit_or_reuse_settled` |
| VRAM pins stay elevated after client disconnect | `active_session_count()` monotonically increases | Raw `KvCacheEngine::admit_session` used without RAII `SessionLease` or periodic reaper | Schedule `reap_expired_sessions(max_idle)` and migrate callers to `SessionLease` |

```mermaid
flowchart TD
    Start["Duplicate Prefill or Follower Timeout"] --> Q1{"prefill_flight_count > 0\nwith stagnant leader?"}
    Q1 -- "Yes" --> Reap["reap_expired_sessions(max_idle)\n-> Atomic PrefillFailover::Promoted"]
    Q1 -- "No" --> Q2{"Duplicate suffix after\ntrunk wakeup?"}
    Q2 -- "Yes" --> Stage2["Enforce wait_until_claimed()\n/ claim_remaining_prefill()"]
    Q2 -- "No" --> Q3{"Retries recomputing\nsettled prompts?"}
    Q3 -- "Yes" --> Replay["Switch ingress to\nadmit_or_reuse_settled()"]
    Q3 -- "No" --> Salt["Verify matching ContinuationHeader\n(model_id, kv_schema_hash, cache_salt)"]
```

---

## Remediation steps

### 1. Reap stalled leaders and trigger deterministic follower failover

Run the built-in idle session reaper on `SharedKvCacheEngine`:

```rust
let aborted = shared_engine.reap_expired_sessions(Duration::from_secs(30))?;
```

When a stalled leader is reaped (or its `SessionLease` drops):
1. `SingleFlightCoordinator::abort_prefill_session_all` cleans up all exact and trunk flights owned by the dead leader.
2. The first queued follower is atomically promoted to the new leader (`PrefillFailover::Promoted`).
3. Remaining followers stay coalesced behind the promoted leader without waking into a thundering herd.
4. Waiting `Condvar` threads are woken immediately (`0%` busy-spin CPU overhead).

### 2. Enforce the two-stage hierarchical single-flight follower loop

Confirm every worker thread calling `SharedKvCacheEngine` uses the full two-stage claim loop so neither the shared trunk nor divergent sub-task suffixes suffer duplicate prefill (see [Visual Plate 2](../visuals/VISUAL_GUIDE.md#plate-2--hierarchical-single-flight-dedup-funnel) and [PM-003](../post-mortems/PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md)):

```rust
match shared.admit_or_reuse_settled(request)? {
    SettledOrAdmitted::AlreadySettled(record) => return Ok(record),
    SettledOrAdmitted::Admitted(lease) => {
        if lease.is_waiting() {
            match lease.wait_until_claimed(Duration::from_secs(30))? {
                Some(PostWaitDecision::ReadyExact { checkpoint, .. }) => {
                    // Full prompt is resident & pinned on GPU; zero remaining prefill needed.
                    let _ = checkpoint;
                }
                Some(PostWaitDecision::ExecuteAsLeader { checkpoint, consumed_tokens, .. })
                | Some(PostWaitDecision::ExecuteIsolated { checkpoint, consumed_tokens }) => {
                    // Sole suffix leader from `checkpoint` / `consumed_tokens`:
                    // compute only the remaining uncached tail, then flush & settle.
                    let _ = (checkpoint, consumed_tokens);
                }
                Some(PostWaitDecision::JoinedFlight { .. }) => {
                    // Loop wait_until_claimed until leader settles or fails over.
                }
                None => {
                    // Timeout: lease Drop automatically aborts and releases pins.
                    return Err(Error::timeout("single-flight wait expired"));
                }
            }
        }
    }
}
```

### 3. Verify `ContinuationHeader` determinism across agent pools

Single-flight coalescing keys on `FlightKey` (prefix key + prompt digest + header identity). If sibling agents fail to coalesce:
- Verify all agents sharing a model/tenant pass identical `model_id`, `kv_schema_hash`, and `cache_salt`.
- Keep per-user/per-tenant isolation strictly in `cache_salt` (never disable salt isolation to chase hit rate).
- Ensure requests that require a final uncached decode token set `with_require_uncached_tail_token(true)` consistently across callers so `lookup_below` aligns on identical checkpoint boundaries.

### 4. Maintain leader liveness during long prefills

For multi-second prefill batches exceeding half of `max_idle`, call `lease.heartbeat()?` between prefill chunks so `reap_expired_sessions` never evicts an actively executing leader.

---

## Verification

Execute the hierarchical single-flight, leader failover, idempotent replay, and expiry reaper tests:

```bash
cargo test hierarchical_single_flight
cargo test shared_trunk_coalescing
cargo test leader_failover
cargo test reap_expired_sessions
cargo test admit_or_reuse_settled
```

Confirm post-remediation telemetry:
- `engine.telemetry().prefill_dedup_hits` and `trunk_dedup_hits` increment under concurrent fan-out.
- `engine.telemetry().leader_failovers` accounts cleanly for every reaped leader with zero orphaned `prefill_flight_count()`.
- `engine.reconcile_and_settle(fence)?.leaked_pages == 0`.
