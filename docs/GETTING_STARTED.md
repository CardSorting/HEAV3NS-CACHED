<!-- [LAYER: UI] -->
# Getting Started (5-Minute Quickstart)

Build, verify, and embed `heav3ns-cache` (`HEAV3NS-CACHE` v0.1.0) in under five minutes with zero external services or GPU drivers required.

---

## 1. Prerequisites

- **Rust:** `1.88+` (Edition `2024`)
- **C++17 compiler** (optional — only needed for the default `codec` feature compiling [`native/kv_codec_cpu.cpp`](../native/kv_codec_cpu.cpp); omit with `--no-default-features`)
- **Node.js:** `18+` (optional — only needed to run zero-dependency `bin/docs-check.mjs` & `bin/docs-roll.mjs`)

---

## 2. Build & Verify Locally

From the repository root:

```bash
# Default build + full test suite (65/65 tests: unit + integration + doc-test)
cargo test

# Pure-Rust build without C++ toolchain or codec dependencies (60/60 tests)
cargo test --no-default-features

# Zero-warning lints & Rustdoc verification
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

---

## 3. Embed `SharedKvCacheEngine` (Thread-Safe RAII Single-Flight)

Add `heav3ns-cache` to your Rust workspace and wire the thread-safe single-flight bridge (also compiled & verified as the crate root doc-test in [`src/lib.rs`](../src/lib.rs)):

```rust
use std::time::Duration;
use heav3ns_cache::{
    AdmissionDecision, ContinuationHeader, Fence, KvCacheEngine, PrefixCacheWritePolicy,
    RetentionRole, SessionRequest, SettledOrAdmitted, TurnSettlementRequest,
};

fn main() -> heav3ns_cache::Result<()> {
    // 1. Construct a GPU KV engine (32 KV pages, 16-token pages, 8 aliased snapshot rows)
    let shared = KvCacheEngine::new([7u8; 32], 32, 16, vec![0..0; 8])?.into_shared();

    // 2. Define tenant-isolated continuation header (set cache_salt per tenant boundary)
    let header = ContinuationHeader::new(
        "model-v1",
        b"system: concise assistant",
        [("temperature".to_owned(), 0.0_f32)],
        None,
        PrefixCacheWritePolicy::Default,
    );
    let prompt: Vec<u32> = (1..=64).collect();

    // 3. Admit via TOCTOU-free idempotent replay + single-flight deduplication
    let SettledOrAdmitted::Admitted(lease1) =
        shared.admit_or_reuse_settled(SessionRequest::new(header.clone(), prompt.clone()))?
    else {
        unreachable!("first turn has not settled yet");
    };
    let SettledOrAdmitted::Admitted(lease2) =
        shared.admit_or_reuse_settled(SessionRequest::new(header, prompt))?
    else {
        unreachable!("leader is still in flight");
    };

    assert!(matches!(lease1.decision(), AdmissionDecision::PrefillAsLeader { .. }));
    assert!(matches!(lease2.decision(), AdmissionDecision::JoinedPrefillLeader { .. }));

    // 4. Leader settles once; follower wakes via zero-spin Condvar and reuses result
    let sid1 = lease1.session_id();
    let settled = lease1.settle(
        TurnSettlementRequest::new(sid1)
            .with_role(RetentionRole::Anchor)
            .with_prefill_ns(2_000_000)
            .with_continuation_id("turn-1"),
    )?;
    assert_eq!(settled.awakened_followers, vec![lease2.session_id()]);

    // 5. Dropping lease2 automatically releases session pins (panic-safe RAII)
    drop(lease2);

    // 6. Close the finality loop: advance fence, verify invariants, confirm 0 leaked pages
    let finality = shared.reconcile_and_settle(Fence(1))?;
    assert!(finality.invariants_ok && finality.leaked_pages == 0);

    // 7. Reap any idle sessions on a background ticker in production
    let _ = shared.reap_expired_sessions(Duration::from_secs(30))?;
    Ok(())
}
```

---

## 4. Next Steps

- Explore the 4 architectural diagrams in [Visual Architecture Guide](visuals/VISUAL_GUIDE.md).
- Wire L1 `MemoryStore`, L2 `DiskStore`, or `CompositeStore` using [Public API Surface](api/public-api.md) and [Master Operations Runbook](OPERATIONS.md).
- Review multi-agent branch reconciliation in [Knowledge Reconciliation & Finality Architecture](knowledgebase/knowledge-reconciliation-and-finality-architecture.md).
