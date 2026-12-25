// SPDX-License-Identifier: Apache-2.0

//! Exhaustive integration, randomized TLA+ state-machine fuzzing, codec parity &
//! tamper resistance, disk integrity & window coalescing, composite subset
//! invariant, and session-bridge / anti-duplicate-work / reconciliation finality tests.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use heav3ns_cache::{
    AdmissionDecision, AliasedPagePool, AsyncTransferLimits, AsyncTransferPipeline, CacheGeometry,
    CheckpointBudgeter, CheckpointCost, CheckpointId, ChecksumDomain, CompositeStore,
    ConditioningEvent, ContinuationHeader, ContinuationStore, CopyEngineGate, DiskStore,
    DrainGuard, Error, EvictionNoticeTracker, EvictionTarget, Fence, History, HostHit, HostStore,
    InMemoryKvBackend, InboundTicket, KvCacheEngine, KvCompression, KvMigrationController, Layout,
    MemoryStore, MigrationDirection, MultiRankBarrier, NewContinuation, OffloadPriority, PageId,
    PageTransfer, Plane, PostWaitDecision, PrefillBucket, PrefillFailover, PrefixCacheWritePolicy,
    PrefixCheckpointCache, PrefixHistory, PrefixKey, Publication, PublishedCheckpoint, Rate,
    RetentionRank, RetentionRole, SessionPhaseView, SessionRequest, SettledOrAdmitted,
    ShardRecordSummary, SlabPool, SnapshotId, SnapshotQuotePool, StateSlotId, StateSnapshot,
    StoreEvent, StoreOutcome, StoreReason, StoreStats, Tier, TransferPhase, TurnSettlementRequest,
    WaitOutcome, agree_sharded_records, build_export_chain, export_fits, host_chain_kept,
    read_raw_pages_range,
};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }
}

fn make_tokens(start: u32, count: usize) -> Vec<u32> {
    (start..start + count as u32).collect()
}

fn unique_temp_dir(tag: &str) -> std::path::PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(1);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "heav3ns-{tag}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn test_geometry(
    ranks: usize,
    page_tokens: u64,
    page_cap: u64,
    compression: KvCompression,
) -> Vec<CacheGeometry> {
    #[cfg(feature = "codec")]
    let codec_fields = vec![
        heav3ns_cache::CodecField {
            buffer: "k".into(),
            offset: 0,
            length: 4096,
            encoding: heav3ns_cache::codec::Encoding::Bfloat16 as u32,
        },
        heav3ns_cache::CodecField {
            buffer: "state".into(),
            offset: 0,
            length: 4096,
            encoding: heav3ns_cache::codec::Encoding::Bytes as u32,
        },
    ];
    #[cfg(not(feature = "codec"))]
    let codec_fields = Vec::new();

    (0..ranks)
        .map(|_| CacheGeometry {
            page_tokens,
            page_capacity: page_cap,
            row_capacity: 32,
            row: Plane {
                name: "state".into(),
                address: 0,
                unit_bytes: 4096,
            },
            planes: vec![Plane {
                name: "k".into(),
                address: 0,
                unit_bytes: 4096,
            }],
            snapshot_pages: Vec::new(),
            codec_fields: codec_fields.clone(),
            compression,
        })
        .collect()
}

// ============================================================================
// 1. GPU Cache GDSF, Multi-Page Eviction Target, Compaction, VMM, & Notices
// ============================================================================

#[test]
fn gpu_cache_gdsf_eviction_compaction_vmm_migration_and_branch_evict() {
    let id = [0x11; 32];
    let mut cache = PrefixCheckpointCache::new(id, 32, 16, 64).unwrap();
    let mut hist_a = PrefixHistory::new(id);
    hist_a.append(&make_tokens(1, 256), &[]).unwrap();

    let e1 = cache.new_use_epoch().unwrap();
    let p1 = cache
        .publish_with_retention_and_cost(
            &hist_a,
            &Publication {
                parent: None,
                consumed_tokens: 64,
                tail_pages: vec![PageId(0)],
                snapshot: StateSnapshot {
                    id: SnapshotId(0),
                    consumed_tokens: 64,
                },
                ready_after: Fence(1),
            },
            RetentionRole::Endpoint,
            e1,
            true,
            CheckpointCost {
                prefill_ns: 1_000_000,
                snapshot_backing_pages: 0,
                host_restore_ns: None,
            },
        )
        .unwrap()
        .id();
    cache.advance_completed(Fence(1)).unwrap();

    let p2 = cache
        .publish_with_retention_and_cost(
            &hist_a,
            &Publication {
                parent: Some(p1),
                consumed_tokens: 128,
                tail_pages: vec![PageId(1)],
                snapshot: StateSnapshot {
                    id: SnapshotId(1),
                    consumed_tokens: 128,
                },
                ready_after: Fence(2),
            },
            RetentionRole::Anchor,
            e1,
            true,
            CheckpointCost {
                prefill_ns: 1_000_000,
                snapshot_backing_pages: 0,
                host_restore_ns: None,
            },
        )
        .unwrap()
        .id();
    let upd = cache.advance_completed(Fence(2)).unwrap();
    assert_eq!(upd.published, vec![p2]);
    cache.verify_invariants().unwrap();

    // Role-preserving single-child compaction of p1 (Endpoint) into p2 (Anchor): priority 0.
    assert!(cache.is_role_preserving(cache.checkpoint(p1).unwrap()));
    let rep = cache.evict(EvictionTarget {
        pages: 0,
        snapshots: 1,
    });
    assert_eq!(rep.retired.len(), 1);
    assert_eq!(rep.retired[0].checkpoint, p1);
    assert_eq!(rep.retired[0].heir, Some(p2));
    assert_eq!(cache.page_chain(p2).unwrap(), vec![PageId(0), PageId(1)]);
    cache.verify_invariants().unwrap();

    // Two-tier VMM demotion & promotion via KvMigrationController.
    let device_pages = 16u32;
    let demotable = cache.demotable_device_checkpoints_excluding(device_pages, None);
    assert_eq!(demotable, vec![p2]);

    let mut mig = KvMigrationController::new();
    mig.begin(
        &mut cache,
        p2,
        MigrationDirection::Demote,
        vec![(PageId(0), PageId(16)), (PageId(1), PageId(17))],
        device_pages,
    )
    .unwrap();
    assert_eq!(cache.checkpoint(p2).unwrap().pin_count(), 1);
    let (committed, freed_srcs) = mig.finish(&mut cache, true, true).unwrap();
    assert!(committed);
    assert_eq!(freed_srcs, vec![PageId(0), PageId(1)]);
    assert_eq!(cache.page_chain(p2).unwrap(), vec![PageId(16), PageId(17)]);
    assert_eq!(cache.promotable_host_page_count(p2, device_pages), 2);
    cache.verify_invariants().unwrap();

    // Branch eviction strictly deeper than 64 tokens retires p2 without advancing inflation_l.
    let l_before = cache.inflation_clock();
    let bev = cache.evict_branch(&[hist_a], 64).unwrap();
    assert_eq!(bev.snapshots_scheduled, 1);
    assert_eq!(bev.pages_scheduled, 2);
    assert_eq!(cache.inflation_clock(), l_before);
    cache.verify_invariants().unwrap();

    // Verify Pass 2 fix: `evict(EvictionTarget { pages: 3, snapshots: 0 })` genuinely reclaims >= 3 pages
    // across multiple independent unaliased leaves (rather than stopping after 1 leaf).
    cache.advance_completed(Fence(3)).unwrap();
    for i in 0..3u32 {
        let mut h = PrefixHistory::new(id);
        h.append(&make_tokens(500 + i * 100, 64), &[]).unwrap();
        cache
            .publish(
                &h,
                &Publication {
                    parent: None,
                    consumed_tokens: 64,
                    tail_pages: vec![PageId(i)],
                    snapshot: StateSnapshot {
                        id: SnapshotId(i),
                        consumed_tokens: 64,
                    },
                    ready_after: Fence(3),
                },
            )
            .unwrap();
    }
    let multi_ev = cache.evict(EvictionTarget {
        pages: 3,
        snapshots: 0,
    });
    assert_eq!(multi_ev.pages_scheduled, 3);
    assert_eq!(multi_ev.retired.len(), 3);
    cache.verify_invariants().unwrap();
}

#[test]
fn eviction_notice_tracker_propagates_chained_compaction_lineage() {
    let id = [0x22; 32];
    let mut cache = PrefixCheckpointCache::new(id, 16, 8, 64).unwrap();
    let mut hist = PrefixHistory::new(id);
    hist.append(&make_tokens(10, 192), &[]).unwrap();
    let p1 = cache
        .publish(
            &hist,
            &Publication {
                parent: None,
                consumed_tokens: 64,
                tail_pages: vec![PageId(0)],
                snapshot: StateSnapshot {
                    id: SnapshotId(0),
                    consumed_tokens: 64,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let p2 = cache
        .publish(
            &hist,
            &Publication {
                parent: Some(p1),
                consumed_tokens: 128,
                tail_pages: vec![PageId(1)],
                snapshot: StateSnapshot {
                    id: SnapshotId(1),
                    consumed_tokens: 128,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let p3 = cache
        .publish(
            &hist,
            &Publication {
                parent: Some(p2),
                consumed_tokens: 192,
                tail_pages: vec![PageId(2)],
                snapshot: StateSnapshot {
                    id: SnapshotId(2),
                    consumed_tokens: 192,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let k1 = cache.checkpoint(p1).unwrap().prefix();
    let k2 = cache.checkpoint(p2).unwrap().prefix();
    let offered: HashSet<CheckpointId> = [p1, p2, p3].into_iter().collect();
    let mut tracker = EvictionNoticeTracker::new(64);
    tracker.evict_with_notices(
        &mut cache,
        EvictionTarget {
            pages: 0,
            snapshots: 2,
        },
        &offered,
    );
    let ancestors_of_p3 = tracker.compacted_ancestors(p3);
    assert!(ancestors_of_p3.contains(&k1));
    assert!(ancestors_of_p3.contains(&k2));
    assert_eq!(tracker.take_evictions().len(), 2);
}

// ============================================================================
// 2. Randomized TLA+ State-Machine Fuzzers
// ============================================================================

#[test]
fn tla_fuzzer_cache_ownership_3000_steps() {
    let id = [0x44; 32];
    let page_cap = 48u32;
    let snap_cap = 24u32;
    let page_tokens = 16usize;
    let mut cache = PrefixCheckpointCache::new(id, page_cap, snap_cap, page_tokens).unwrap();
    let mut free_pages: BTreeSet<PageId> = (0..page_cap).map(PageId).collect();
    let mut free_snaps: BTreeSet<SnapshotId> = (0..snap_cap).map(SnapshotId).collect();
    let mut histories: HashMap<CheckpointId, PrefixHistory> = HashMap::new();
    let mut pins_held: HashMap<CheckpointId, usize> = HashMap::new();
    let mut fence = 0u64;
    let mut rng = Rng::new(0xDEAD_BEEF_CAFE_BABEu64);

    for step in 0..3000 {
        let op = rng.gen_range(100);
        match op {
            0..=32 => {
                // Publish new root or extend a random ready checkpoint.
                let ready_ids: Vec<CheckpointId> = cache
                    .checkpoints()
                    .filter(|n| n.ready())
                    .map(|n| n.id())
                    .collect();
                let parent = if !ready_ids.is_empty() && rng.gen_range(100) < 70 {
                    Some(ready_ids[rng.gen_range(ready_ids.len())])
                } else {
                    None
                };
                let delta_pages = 1 + rng.gen_range(3);
                if free_pages.len() >= delta_pages && !free_snaps.is_empty() {
                    let mut h = match parent {
                        Some(pid) => histories[&pid].clone(),
                        None => PrefixHistory::new(id),
                    };
                    let extra_tokens: Vec<u32> = (0..delta_pages * page_tokens)
                        .map(|i| ((step as u32) * 131 + i as u32) ^ (rng.next_u64() as u32 & 0xF))
                        .collect();
                    h.append(&extra_tokens, &[]).unwrap();
                    let consumed = h.token_count();
                    let chosen_pages: Vec<PageId> =
                        free_pages.iter().copied().take(delta_pages).collect();
                    let chosen_snap = *free_snaps.iter().next().unwrap();
                    let ready_after = Fence(fence + (rng.gen_range(3) as u64));
                    let role = match rng.gen_range(3) {
                        0 => RetentionRole::Endpoint,
                        1 => RetentionRole::Message,
                        _ => RetentionRole::Anchor,
                    };
                    let epoch = cache.new_use_epoch().unwrap();
                    let res = cache.publish_with_retention_cost_and_offloadable(
                        &h,
                        &Publication {
                            parent,
                            consumed_tokens: consumed,
                            tail_pages: chosen_pages.clone(),
                            snapshot: StateSnapshot {
                                id: chosen_snap,
                                consumed_tokens: consumed,
                            },
                            ready_after,
                        },
                        role,
                        epoch,
                        true,
                        CheckpointCost {
                            prefill_ns: (delta_pages as u64) * 500_000,
                            snapshot_backing_pages: 0,
                            host_restore_ns: if rng.gen_range(2) == 0 {
                                Some(100_000)
                            } else {
                                None
                            },
                        },
                        rng.gen_range(2) == 0,
                    );
                    if let Ok(heav3ns_cache::PublishResult::Created { id: cid, .. }) = res {
                        for p in chosen_pages {
                            free_pages.remove(&p);
                        }
                        free_snaps.remove(&chosen_snap);
                        histories.insert(cid, h);
                    }
                }
            }
            33..=46 => {
                // Pin a random ready checkpoint.
                let ready_ids: Vec<CheckpointId> = cache
                    .checkpoints()
                    .filter(|n| n.ready())
                    .map(|n| n.id())
                    .collect();
                if !ready_ids.is_empty() {
                    let cid = ready_ids[rng.gen_range(ready_ids.len())];
                    cache.pin(cid).unwrap();
                    *pins_held.entry(cid).or_insert(0) += 1;
                    let _ = cache.mark_used(cid, Fence(fence + 1));
                }
            }
            47..=60 => {
                // Unpin a random pinned checkpoint.
                let pinned_ids: Vec<CheckpointId> = pins_held
                    .iter()
                    .filter(|&(_, &c)| c > 0)
                    .map(|(&id, _)| id)
                    .collect();
                if !pinned_ids.is_empty() {
                    let cid = pinned_ids[rng.gen_range(pinned_ids.len())];
                    cache.unpin(cid).unwrap();
                    let entry = pins_held.get_mut(&cid).unwrap();
                    *entry -= 1;
                    if *entry == 0 {
                        pins_held.remove(&cid);
                    }
                }
            }
            61..=66 => {
                // Cancel a random unready checkpoint.
                let pending_ids: Vec<CheckpointId> = cache
                    .checkpoints()
                    .filter(|n| !n.ready())
                    .map(|n| n.id())
                    .collect();
                if !pending_ids.is_empty() {
                    let cid = pending_ids[rng.gen_range(pending_ids.len())];
                    let _ = cache.cancel_publication(cid);
                }
            }
            67..=78 => {
                // Evict pages or snapshots.
                let target = match rng.gen_range(3) {
                    0 => EvictionTarget {
                        pages: 1 + rng.gen_range(3),
                        snapshots: 0,
                    },
                    1 => EvictionTarget {
                        pages: 0,
                        snapshots: 1 + rng.gen_range(2),
                    },
                    _ => EvictionTarget {
                        pages: 2,
                        snapshots: 1,
                    },
                };
                let _ = cache.evict(target);
            }
            79..=84 => {
                // Remap tail pages on an unpinned quiescent checkpoint (VMM migration).
                let candidates: Vec<CheckpointId> = cache
                    .checkpoints()
                    .filter(|n| {
                        n.ready()
                            && n.pin_count() == 0
                            && n.last_use_fence() <= cache.completed()
                            && !n.tail_pages().is_empty()
                    })
                    .map(|n| n.id())
                    .collect();
                if !candidates.is_empty() && !free_pages.is_empty() {
                    let cid = candidates[rng.gen_range(candidates.len())];
                    let old_p = cache.checkpoint(cid).unwrap().tail_pages()[0];
                    let new_p = *free_pages.iter().next().unwrap();
                    cache.remap_tail_pages(cid, &[(old_p, new_p)]).unwrap();
                    free_pages.remove(&new_p);
                    free_pages.insert(old_p);
                }
            }
            85..=90 => {
                // Branch evict on a random history.
                let all_h: Vec<PrefixHistory> = histories.values().cloned().collect();
                if !all_h.is_empty() {
                    let h = &all_h[rng.gen_range(all_h.len())];
                    let _ = cache.evict_branch(std::slice::from_ref(h), page_tokens as u64);
                }
            }
            _ => {
                // Advance GPU fence and reclaim pages + snapshots.
                fence += 1;
                let upd = cache.advance_completed(Fence(fence)).unwrap();
                for p in upd.reusable.pages {
                    assert!(free_pages.insert(p), "double-free of page {p:?}");
                }
                for s in upd.reusable.snapshots {
                    assert!(free_snaps.insert(s), "double-free of snapshot {s:?}");
                }
            }
        }
        cache
            .verify_invariants()
            .unwrap_or_else(|e| panic!("CacheOwnership invariant failed at step {step}: {e}"));
    }

    // Drain everything cleanly and verify 100% resource conservation.
    for (cid, count) in pins_held {
        for _ in 0..count {
            cache.unpin(cid).unwrap();
        }
    }
    fence += 100;
    let upd1 = cache.advance_completed(Fence(fence)).unwrap();
    for p in upd1.reusable.pages {
        free_pages.insert(p);
    }
    for s in upd1.reusable.snapshots {
        free_snaps.insert(s);
    }
    let _ = cache.evict_all_unpinned();
    fence += 100;
    let upd2 = cache.advance_completed(Fence(fence)).unwrap();
    for p in upd2.reusable.pages {
        free_pages.insert(p);
    }
    for s in upd2.reusable.snapshots {
        free_snaps.insert(s);
    }
    cache.verify_invariants().unwrap();
    assert!(cache.is_empty());
    assert_eq!(free_pages.len(), page_cap as usize);
    assert_eq!(free_snaps.len(), snap_cap as usize);
}

#[test]
fn tla_fuzzer_aliased_pool_and_snapshot_quote_2000_steps() {
    let ranges = vec![0..3, 2..5, 4..7, 6..9, 8..11, 0..0, 0..0, 0..0];
    let mut pool = AliasedPagePool::new(16, 14, ranges);
    let mut kv_pages: Vec<PageId> = Vec::new();
    let mut rng = Rng::new(0x9E37_79B9_7F4A_7C15u64);
    let mut completed = 0u64;

    for step in 0..2000 {
        let owner = 1 + (rng.gen_range(5) as u64);
        let snap = SnapshotId(rng.gen_range(pool.snapshot_capacity()) as u32);
        match rng.gen_range(16) {
            0 => {
                let _ = pool.reserve_guard(owner, snap);
            }
            1 => {
                let _ = pool.release_guard(snap);
            }
            2 => {
                let _ = pool.arm_guard(owner, snap);
            }
            3 => {
                let _ = pool.reserve_extra(owner, snap);
            }
            4 => {
                let _ = pool.mandatory_allocate(snap);
            }
            5 => {
                let _ = pool.release_mandatory(snap);
            }
            6 => {
                let _ = pool.mark_mandatory_published(snap);
            }
            7 => {
                let _ = pool.defer_owner(owner);
            }
            8 => {
                pool.complete_deferred(owner);
            }
            9 => {
                let _ = pool.produce(snap);
            }
            10 => {
                let _ = pool.start_copy(snap);
            }
            11 => {
                let _ = pool.publish(snap);
            }
            12 => {
                let _ = pool.evict_published(snap, Fence(completed + rng.gen_range(3) as u64));
            }
            13 => {
                pool.cancel_owner(owner);
            }
            14 => {
                if rng.gen_range(2) == 0 {
                    if let Some(p) = pool.allocate_writable_page() {
                        kv_pages.push(p);
                    }
                } else if !kv_pages.is_empty() {
                    let idx = rng.gen_range(kv_pages.len());
                    let p = kv_pages.swap_remove(idx);
                    pool.release_page(p, rng.gen_range(2) == 0);
                }
            }
            _ => {
                completed += 1;
                let _ = pool.advance_completed(Fence(completed)).unwrap();
            }
        }
        pool.verify_invariants()
            .unwrap_or_else(|e| panic!("AliasedPagePool invariant failed at step {step}: {e}"));
    }

    // Verify SnapshotQuotePool simulates multi-lane eviction cleanly without mutating live cache.
    let id = [0x55; 32];
    let mut cache = PrefixCheckpointCache::new(id, 12, 3, 16).unwrap();
    let mut apool = AliasedPagePool::new(12, 12, vec![0..2, 2..4, 4..6]);
    let mut h = PrefixHistory::new(id);
    h.append(&make_tokens(1, 32), &[]).unwrap();
    let s0 = apool.allocate_snapshot_for_capture(1, Fence(0)).unwrap();
    let p_tail = apool.allocate_pages(1).unwrap();
    cache
        .publish(
            &h,
            &Publication {
                parent: None,
                consumed_tokens: 16,
                tail_pages: p_tail,
                snapshot: StateSnapshot {
                    id: s0,
                    consumed_tokens: 16,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap();
    let mut sim = SnapshotQuotePool::from_pool_and_cache(&apool, &cache);
    let rank = RetentionRank {
        use_epoch: 10,
        role: RetentionRole::Anchor,
        consumed_tokens: 64,
    };
    let quote = sim.quote_snapshots(3, 4, rank).unwrap();
    assert_eq!(quote.snapshots.len(), 3);
    assert_eq!(quote.victims.len(), 1);
    sim.apply_quote(&quote);
    assert_eq!(sim.free_snapshot_count(), 0);
    // Live cache MUST remain completely untouched by read-only simulation!
    assert_eq!(cache.stats().published_checkpoints, 1);
}

#[test]
fn tla_kv_migration_quiescence_rollback_and_undrained_leak() {
    let id = [0x66; 32];
    let mut cache = PrefixCheckpointCache::new(id, 32, 8, 16).unwrap();
    let mut h = PrefixHistory::new(id);
    h.append(&make_tokens(1, 32), &[]).unwrap();
    let cp = cache
        .publish(
            &h,
            &Publication {
                parent: None,
                consumed_tokens: 32,
                tail_pages: vec![PageId(0), PageId(1)],
                snapshot: StateSnapshot {
                    id: SnapshotId(0),
                    consumed_tokens: 32,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();

    // 1. Reader pin arrives while migration is active -> quiescence check MUST abort commit!
    let mut mig = KvMigrationController::new();
    mig.begin(
        &mut cache,
        cp,
        MigrationDirection::Demote,
        vec![(PageId(0), PageId(16)), (PageId(1), PageId(17))],
        16,
    )
    .unwrap();
    cache.pin(cp).unwrap(); // concurrent reader pins checkpoint mid-migration
    let (committed, returned) = mig.finish(&mut cache, true, true).unwrap();
    assert!(!committed);
    assert_eq!(returned, vec![PageId(16), PageId(17)]);
    assert_eq!(cache.page_chain(cp).unwrap(), vec![PageId(0), PageId(1)]);
    cache.unpin(cp).unwrap();

    // 2. Copy failure with unconfirmed drain -> MUST leak destination pages (returns empty vec)!
    mig.begin(
        &mut cache,
        cp,
        MigrationDirection::Demote,
        vec![(PageId(0), PageId(18)), (PageId(1), PageId(19))],
        16,
    )
    .unwrap();
    let (committed, returned) = mig.finish(&mut cache, false, false).unwrap();
    assert!(!committed);
    assert!(returned.is_empty());
    assert_eq!(cache.page_chain(cp).unwrap(), vec![PageId(0), PageId(1)]);
    cache.verify_invariants().unwrap();
}

#[test]
fn multithreaded_copy_engine_gate_stress_and_poison() {
    let gate = Arc::new(CopyEngineGate::new());
    let active_peers = Arc::new(AtomicUsize::new(0));
    let active_offloads = Arc::new(AtomicUsize::new(0));
    let violation = Arc::new(AtomicBool::new(false));
    let peer_done = Arc::new(AtomicUsize::new(0));
    let urgent_done = Arc::new(AtomicUsize::new(0));
    let bg_done = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();

    for t in 0..2 {
        let g = gate.clone();
        let ap = active_peers.clone();
        let ao = active_offloads.clone();
        let v = violation.clone();
        let pd = peer_done.clone();
        handles.push(thread::spawn(move || {
            for i in 0..120 {
                let Ok(guard) = g.enter_peer_graph() else {
                    break;
                };
                ap.fetch_add(1, Ordering::SeqCst);
                if ao.load(Ordering::SeqCst) > 0 {
                    v.store(true, Ordering::SeqCst);
                }
                if i % 30 == 0 && t == 0 {
                    g.set_background_urgent((i / 30) % 2 == 0);
                }
                thread::yield_now();
                ap.fetch_sub(1, Ordering::SeqCst);
                pd.fetch_add(1, Ordering::Relaxed);
                drop(guard);
            }
        }));
    }
    for prio in [
        OffloadPriority::Urgent,
        OffloadPriority::Urgent,
        OffloadPriority::Background,
        OffloadPriority::Background,
    ] {
        let g = gate.clone();
        let ap = active_peers.clone();
        let ao = active_offloads.clone();
        let v = violation.clone();
        let ud = urgent_done.clone();
        let bd = bg_done.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..100 {
                let Ok(guard) = g.enter_offload_batch(prio) else {
                    break;
                };
                ao.fetch_add(1, Ordering::SeqCst);
                if ap.load(Ordering::SeqCst) > 0 {
                    v.store(true, Ordering::SeqCst);
                }
                thread::yield_now();
                ao.fetch_sub(1, Ordering::SeqCst);
                match prio {
                    OffloadPriority::Urgent => ud.fetch_add(1, Ordering::Relaxed),
                    OffloadPriority::Background => bd.fetch_add(1, Ordering::Relaxed),
                };
                drop(guard);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(!violation.load(Ordering::SeqCst));
    assert_eq!(peer_done.load(Ordering::Relaxed), 240);
    assert_eq!(urgent_done.load(Ordering::Relaxed), 200);
    assert_eq!(bg_done.load(Ordering::Relaxed), 200);
    assert_eq!(gate.stats().background_quanta, 200);

    gate.poison("simulated unconfirmed drain");
    assert!(gate.enter_peer_graph().is_err());
    assert!(gate.enter_offload_batch(OffloadPriority::Urgent).is_err());
    assert!(gate.enter_offload_batch(OffloadPriority::Background).is_err());
}

// ============================================================================
// 3. Exhaustive Codec Parity (All Layouts, Dedup, Windows, & Tamper Vectors)
// ============================================================================

#[cfg(feature = "codec")]
#[test]
fn codec_exhaustive_all_layouts_dedup_windows_and_tamper() {
    use heav3ns_cache::codec::{
        Encoding, Field, PackedLayout, PackedOffer, PackedUnit, UnitKind, UnitRepr,
        deduplicate_rank_units, gkv1::Gkv1Plan, zkv1::Zkv1Plan,
    };
    use heav3ns_cache::RankSizes;

    let profile = [0xAB; 32];
    let encodings: &[(Encoding, usize)] = &[
        (Encoding::Float32Matrix128, 128 * 128 * 4),
        (Encoding::Bfloat16, 4096),
        (Encoding::Convolution20, 40 * 64),
        (Encoding::Convolution32, 64 * 64),
        (Encoding::Latent528, Encoding::Latent528.page_spec().unwrap().block),
        (Encoding::Index132, Encoding::Index132.page_spec().unwrap().block),
        (Encoding::Fp8Page512, Encoding::Fp8Page512.page_spec().unwrap().block),
        (Encoding::WindowFp4, Encoding::WindowFp4.page_spec().unwrap().block),
        (Encoding::LatentFp4, Encoding::LatentFp4.page_spec().unwrap().block),
        (Encoding::Latent576, Encoding::Latent576.page_spec().unwrap().block),
        (Encoding::Bytes, 1024),
    ];

    let mut fields = Vec::new();
    let mut offset = 0usize;
    for &(enc, len) in encodings {
        fields.push(Field {
            offset,
            length: len,
            encoding: enc,
        });
        offset += len;
    }
    let rem = offset % 4096;
    if rem != 0 {
        let pad = 4096 - rem;
        fields.push(Field {
            offset,
            length: pad,
            encoding: Encoding::Bytes,
        });
        offset += pad;
    }
    let total_bytes = offset;

    // Build structured payload containing edge-case f32 values (NaN, -0.0, Inf, subnormals).
    let mut src = vec![0u8; total_bytes];
    for (i, b) in src.iter_mut().enumerate() {
        *b = ((i * 7 + (i / 64) * 3) & 0xFF) as u8;
    }
    let edge_f32s: [f32; 8] = [
        0.0,
        -0.0,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::from_bits(0x7fc0_1234),
        f32::from_bits(0x0000_0001),
        -1.2345e-38,
        std::f32::consts::PI,
    ];
    for (i, &val) in edge_f32s.iter().enumerate() {
        src[i * 4..(i + 1) * 4].copy_from_slice(&val.to_le_bytes());
    }

    // 1. ZKV1 full roundtrip across all 11 encodings + tamper resistance.
    let zkv = Zkv1Plan::new(total_bytes, &fields).unwrap();
    let mut zkv_pkt = vec![0u8; zkv.max_packet()];
    let (zkv_unit, zkv_used) = zkv
        .encode_capture(PackedUnit::default(), &profile, &src, &mut zkv_pkt, None)
        .unwrap();
    zkv_pkt.truncate(zkv_used);
    assert_eq!(zkv_unit.unit_repr(), Some(UnitRepr::Packet));
    let mut zkv_out = vec![0u8; total_bytes];
    zkv.decode_checked(
        &[&zkv_pkt],
        &mut zkv_out,
        zkv_unit.stored_crc,
        zkv_unit.original_crc,
        None,
    )
    .unwrap();
    assert_eq!(zkv_out, src);

    // Flip 1 bit in compressed body -> MUST fail Stored CRC32!
    let mut bad_zkv = zkv_pkt.clone();
    let last = bad_zkv.len() - 1;
    bad_zkv[last] ^= 0x01;
    let err = zkv
        .decode_checked(
            &[&bad_zkv],
            &mut zkv_out,
            zkv_unit.stored_crc,
            zkv_unit.original_crc,
            None,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Checksum(ChecksumDomain::Stored)));

    // Corrupt original CRC -> MUST fail Original CRC32!
    let err_orig = zkv
        .decode_checked(
            &[&zkv_pkt],
            &mut zkv_out,
            zkv_unit.stored_crc,
            zkv_unit.original_crc ^ 1,
            None,
        )
        .unwrap_err();
    assert!(matches!(err_orig, Error::Checksum(ChecksumDomain::Original)));

    // Truncated packet -> error!
    assert!(zkv.decode_chunks(&[&zkv_pkt[..8]], &mut zkv_out, None).is_err());

    // 2. GKV1 full roundtrip across all 11 encodings + scattered chunk decode + tamper resistance!
    let gkv = Gkv1Plan::new(total_bytes, &fields).unwrap();
    let mut gkv_pkt = vec![0u8; gkv.max_packet()];
    let (gkv_unit, gkv_used) = gkv
        .encode_capture_cpu(PackedUnit::default(), &profile, &src, &mut gkv_pkt, None)
        .unwrap();
    gkv_pkt.truncate(gkv_used);
    assert_eq!(gkv_unit.unit_repr(), Some(UnitRepr::Packet));
    let mut gkv_out = vec![0u8; total_bytes];
    gkv.decode_checked_cpu(
        &[&gkv_pkt],
        &mut gkv_out,
        gkv_unit.stored_crc,
        gkv_unit.original_crc,
        None,
    )
    .unwrap();
    assert_eq!(gkv_out, src);

    // Scattered multi-chunk decode parity.
    let split = gkv_pkt.len() / 2;
    let chunks: [&[u8]; 2] = [&gkv_pkt[..split], &gkv_pkt[split..]];
    let mut gkv_scattered = vec![0u8; total_bytes];
    gkv.decode_checked_cpu(
        &chunks,
        &mut gkv_scattered,
        gkv_unit.stored_crc,
        gkv_unit.original_crc,
        None,
    )
    .unwrap();
    assert_eq!(gkv_scattered, src);

    // Tamper stored payload -> ChecksumDomain::Stored!
    let mut bad_gkv = gkv_pkt.clone();
    let last_g = bad_gkv.len() - 1;
    bad_gkv[last_g] ^= 0x80;
    let err = gkv
        .decode_checked_cpu(
            &[&bad_gkv],
            &mut gkv_out,
            gkv_unit.stored_crc,
            gkv_unit.original_crc,
            None,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Checksum(ChecksumDomain::Stored)));

    // 3. Incompressible high-entropy data -> UnitRepr::Literal fallback + raw_xxh3 verification!
    let mut rng = Rng::new(0x1234_5678_9ABC_DEF0u64);
    let lit_field = vec![Field {
        offset: 0,
        length: 4096,
        encoding: Encoding::Bytes,
    }];
    let lit_plan = Zkv1Plan::new(4096, &lit_field).unwrap();
    let mut noisy = vec![0u8; 4096];
    for chunk in noisy.chunks_exact_mut(8) {
        chunk.copy_from_slice(&rng.next_u64().to_le_bytes());
    }
    let mut lit_pkt = vec![0u8; lit_plan.max_packet()];
    let (lit_unit, lit_used) = lit_plan
        .encode_capture(PackedUnit::default(), &profile, &noisy, &mut lit_pkt, None)
        .unwrap();
    lit_pkt.truncate(lit_used);
    assert_eq!(lit_unit.unit_repr(), Some(UnitRepr::Literal));
    assert_eq!(lit_pkt, noisy);
    assert_eq!(heav3ns_cache::codec::xxh3(&lit_pkt), lit_unit.raw_xxh3);
    lit_pkt[10] ^= 0xFF;
    assert_ne!(heav3ns_cache::codec::xxh3(&lit_pkt), lit_unit.raw_xxh3);

    // 4. Multi-rank replica deduplication & PackedLayout windows.
    let rank_inputs = [
        (0, zkv_unit.clone(), zkv_pkt.as_slice()),
        (1, zkv_unit.clone(), zkv_pkt.as_slice()),
    ];
    let deduped = deduplicate_rank_units(UnitKind::Page, 0, &rank_inputs);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].0.stored_rank, 0);
    assert_eq!(deduped[0].0.replicas, vec![1]);
    let rank_sizes = vec![
        RankSizes {
            planes: vec![total_bytes as u64],
            row_bytes: 4096,
        },
        RankSizes {
            planes: vec![total_bytes as u64],
            row_bytes: 4096,
        },
    ];
    let offer = PackedOffer {
        first_page: 0,
        units: vec![deduped[0].0.clone()],
    };
    let pl = PackedLayout::new(offer, &rank_sizes, 0, 1).unwrap();
    assert!(!pl.windows(0, false, 1 << 20).is_empty());
}

// ============================================================================
// 4. Disk Integrity (Bit-Flip Detection), Window Coalescing, & ENOSPC Backoff
// ============================================================================

#[test]
fn record_integrity_bitflip_corruption_and_disk_window_coalescing() {
    let dir = unique_temp_dir("disk-coalesce");
    let id = [0x77; 32];
    let geom = test_geometry(1, 64, 64, KvCompression::Off);
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());

    for p in 0..8u32 {
        backend.write_page(0, PageId(p), &vec![0x10 + p as u8; 4096]);
    }
    for s in 0..8u32 {
        backend.write_row(0, StateSlotId(s), &vec![0xA0 + s as u8; 4096]);
    }

    let mut disk = DiskStore::open(
        &dir,
        id,
        &geom,
        64 * 1024 * 1024,
        backend.clone(),
        Duration::ZERO,
    )
    .unwrap();

    // Store shared 2-page trunk + 4 distinct 1-page children sharing that trunk.
    let trunk_tokens = make_tokens(1, 128);
    let mut trunk_hist = PrefixHistory::new(id);
    trunk_hist.append(&trunk_tokens, &[]).unwrap();
    let trunk_key = trunk_hist.key_at(128).unwrap();
    disk.store(&PublishedCheckpoint {
        capture_role: RetentionRole::Anchor,
        id: CheckpointId(1),
        key: trunk_key,
        ancestors: Vec::new(),
        bucket: trunk_hist.bucket_at(128).unwrap(),
        chain_pages: vec![PageId(0), PageId(1)],
        tail_pages: 2,
        slot: StateSlotId(0),
        prefill_saved_ns: 50_000_000,
    })
    .unwrap();

    let mut child_hists = Vec::new();
    let mut child_keys = Vec::new();
    for c in 0..4u32 {
        let mut ch = trunk_hist.clone();
        ch.append(&make_tokens(1000 + c * 100, 64), &[]).unwrap();
        let ck = ch.key_at(192).unwrap();
        disk.store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(10 + c as u64),
            key: ck,
            ancestors: vec![trunk_key],
            bucket: ch.bucket_at(192).unwrap(),
            chain_pages: vec![PageId(0), PageId(1), PageId(2 + c)],
            tail_pages: 1,
            slot: StateSlotId(1 + c),
            prefill_saved_ns: 20_000_000,
        })
        .unwrap();
        child_hists.push(ch);
        child_keys.push(ck);
    }

    // Concurrent coalesced batch fetch across all 4 sessions sharing the 2-page trunk!
    let mut batch = Vec::new();
    for c in 0..4u32 {
        let hit = disk.lookup(&child_hists[c as usize], 0, u64::MAX).unwrap();
        let base_dst = 20 + c * 4;
        batch.push((
            hit,
            InboundTicket {
                key: child_keys[c as usize],
                pages: vec![PageId(base_dst), PageId(base_dst + 1), PageId(base_dst + 2)],
                slot: StateSlotId(10 + c),
            },
        ));
    }
    disk.fetch_batch_coalesced(batch).unwrap();
    let st = disk.stats();
    // All 4 sessions share the trunk window -> at least 3 coalesced window hits!
    assert!(
        st.coalesced_windows >= 3,
        "expected >= 3 coalesced windows, got {}",
        st.coalesced_windows
    );
    assert!(st.disk_windows_read > 0);
    for c in 0..4u32 {
        let base_dst = 20 + c * 4;
        assert_eq!(backend.read_page(0, PageId(base_dst)), vec![0x10; 4096]);
        assert_eq!(backend.read_page(0, PageId(base_dst + 1)), vec![0x11; 4096]);
        assert_eq!(
            backend.read_page(0, PageId(base_dst + 2)),
            vec![0x12 + c as u8; 4096]
        );
        assert_eq!(
            backend.read_row(0, StateSlotId(10 + c)),
            vec![0xA1 + c as u8; 4096]
        );
    }

    // Test ENOSPC backoff gate!
    disk.trigger_enospc_backoff();
    assert!(disk.stats().disk_write_backoff);
    let mut h_new = PrefixHistory::new(id);
    h_new.append(&make_tokens(9000, 64), &[]).unwrap();
    let k_new = h_new.key_at(64).unwrap();
    let backoff_out = disk
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(99),
            key: k_new,
            ancestors: Vec::new(),
            bucket: h_new.bucket_at(64).unwrap(),
            chain_pages: vec![PageId(0)],
            tail_pages: 1,
            slot: StateSlotId(0),
            prefill_saved_ns: 10_000_000,
        })
        .unwrap();
    assert_eq!(backoff_out, StoreOutcome::Retry(StoreReason::Budget));

    // Bit-flip corruption detection inside raw v3 `.ckpt` page AND state row!
    let trunk_node = disk.index().node(&trunk_key).unwrap().clone();
    let trunk_path = trunk_node.location.path.clone();
    let trunk_header = trunk_node.location.header.clone();
    let page_off = trunk_header.page_segment + 100;
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&trunk_path).unwrap();
        f.seek(SeekFrom::Start(page_off)).unwrap();
        f.write_all(&[0xFF]).unwrap();
        f.sync_data().unwrap();
    }
    let page_err = read_raw_pages_range(&trunk_path, &trunk_header, 0, 2, false).unwrap_err();
    assert!(
        matches!(page_err, Error::Checksum(ChecksumDomain::RawXxh3)),
        "expected RawXxh3 checksum failure on corrupted page, got {page_err:?}"
    );

    // Also corrupt row on child 0 and verify RawXxh3 catches row corruption!
    let c0_node = disk.index().node(&child_keys[0]).unwrap().clone();
    let c0_path = c0_node.location.path.clone();
    let c0_header = c0_node.location.header.clone();
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&c0_path).unwrap();
        f.seek(SeekFrom::Start(c0_header.row_segment + 42)).unwrap();
        f.write_all(&[0x00]).unwrap();
        f.sync_data().unwrap();
    }
    let row_err = read_raw_pages_range(&c0_path, &c0_header, 0, 1, true).unwrap_err();
    assert!(
        matches!(row_err, Error::Checksum(ChecksumDomain::RawXxh3)),
        "expected RawXxh3 checksum failure on corrupted row, got {row_err:?}"
    );

    disk.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

// ============================================================================
// 5. CompositeStore Deep Parity: Subset Invariant, Flat-Delta, Mixed Chain, Fork
// ============================================================================

#[test]
fn composite_store_deep_parity_subset_delta_mixed_chain_and_fork_promotion() {
    let dir = unique_temp_dir("composite-deep");
    let id = [0x88; 32];
    // Use raw uncompressed mode to inspect exact slot counts and raw DRAM promotion deterministically.
    let geom = test_geometry(1, 64, 64, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());

    for p in 0..16u32 {
        backend.write_page(0, PageId(p), &vec![0x30 + p as u8; 4096]);
    }
    for s in 0..16u32 {
        backend.write_row(0, StateSlotId(s), &vec![0xC0 + s as u8; 4096]);
    }

    // RAM pool with 16 slots (4 KiB each).
    let pool = SlabPool::sized(&layout, 16 * 4096, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, pool, backend.clone(), true).unwrap();
    // Tight disk budget (~40 KiB) so storing a 3rd large record forces disk eviction!
    let disk = DiskStore::open(&dir, id, &geom, 40 * 1024, backend.clone(), Duration::ZERO).unwrap();
    let mut store = CompositeStore::new(mem, disk).unwrap();
    store.drain_on_shutdown = Duration::from_secs(2);

    // 1. Store parent (2 pages) + child (2 delta pages = 4 chain pages) and verify FLAT DELTA slots!
    let mut h_parent = PrefixHistory::new(id);
    h_parent.append(&make_tokens(1, 128), &[]).unwrap();
    let k_parent = h_parent.key_at(128).unwrap();
    store
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Anchor,
            id: CheckpointId(1),
            key: k_parent,
            ancestors: Vec::new(),
            bucket: h_parent.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 2,
            slot: StateSlotId(0),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    let slots_after_parent = store.stats().slots_used;
    assert_eq!(slots_after_parent, 3); // 2 pages + 1 row

    let mut h_child = h_parent.clone();
    h_child.append(&make_tokens(200, 128), &[]).unwrap();
    let k_child = h_child.key_at(256).unwrap();
    store
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(2),
            key: k_child,
            ancestors: vec![k_parent],
            bucket: h_child.bucket_at(256).unwrap(),
            chain_pages: vec![PageId(0), PageId(1), PageId(2), PageId(3)],
            tail_pages: 2,
            slot: StateSlotId(1),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    let slots_after_child = store.stats().slots_used;
    // Child stores ONLY 2 delta pages + 1 row = 3 slots (NOT 4 + 1 = 5)!
    assert_eq!(slots_after_child - slots_after_parent, 3);
    store.verify_subset_invariant().unwrap();

    // 2. Mixed Disk+DRAM chain fetch: drop `k_parent` from DRAM only (still on Disk!), keep `k_child` in DRAM.
    // Lookup sees both, tier reports Disk, fetch reads parent from Disk + child from DRAM AND promotes parent back!
    assert!(store.disk().index().contains(&k_parent));
    assert!(store.memory().index().contains(&k_child));

    // Reopen fresh CompositeStore with huge disk budget to cleanly verify mixed chain, profitability & fork promotion.
    store.close().unwrap();
    drop(store);
    let dir2 = unique_temp_dir("composite-fork");
    let pool2 = SlabPool::sized(&layout, 8 * 4096, 0).unwrap(); // 8 slots -> tight RAM forces DRAM eviction!
    let mem2 = MemoryStore::new(id, &geom, pool2, backend.clone(), true).unwrap();
    let disk2 = DiskStore::open(&dir2, id, &geom, 8 * 1024 * 1024, backend.clone(), Duration::ZERO)
        .unwrap();
    let mut store2 = CompositeStore::new(mem2, disk2).unwrap();

    // Store ancestor (profitable -> spilled to disk, durable in DRAM, 3 slots)
    store2
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Anchor,
            id: CheckpointId(10),
            key: k_parent,
            ancestors: Vec::new(),
            bucket: h_parent.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 2,
            slot: StateSlotId(0),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    // Store another branch (3 slots) -> total 6 slots
    let mut h_other = PrefixHistory::new(id);
    h_other.append(&make_tokens(900, 128), &[]).unwrap();
    let k_other = h_other.key_at(128).unwrap();
    store2
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(11),
            key: k_other,
            ancestors: Vec::new(),
            bucket: h_other.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(4), PageId(5)],
            tail_pages: 2,
            slot: StateSlotId(2),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    // Now store child of `k_parent` (needs 3 slots -> total 9 > 8 -> evicts durable LRU `k_parent` from DRAM, keeping it on Disk!).
    store2
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(12),
            key: k_child,
            ancestors: vec![k_parent],
            bucket: h_child.bucket_at(256).unwrap(),
            chain_pages: vec![PageId(0), PageId(1), PageId(2), PageId(3)],
            tail_pages: 2,
            slot: StateSlotId(1),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    assert!(!store2.memory().index().contains(&k_parent));
    assert!(store2.disk().index().contains(&k_parent));
    assert!(store2.memory().index().contains(&k_child));
    store2.verify_subset_invariant().unwrap();

    // Mixed Disk (k_parent) + DRAM (k_child) fetch!
    let hit = store2.lookup(&h_child, 0, u64::MAX).unwrap();
    assert_eq!(hit.tier, Tier::Disk);
    assert_eq!(hit.pages, 4);
    store2
        .fetch(
            hit,
            InboundTicket {
                key: k_child,
                pages: vec![PageId(20), PageId(21), PageId(22), PageId(23)],
                slot: StateSlotId(10),
            },
        )
        .unwrap();
    for i in 0..4u32 {
        assert_eq!(
            backend.read_page(0, PageId(20 + i)),
            vec![0x30 + i as u8; 4096]
        );
    }
    assert_eq!(backend.read_row(0, StateSlotId(10)), vec![0xC1; 4096]);
    store2.verify_subset_invariant().unwrap();

    // 3. Write-profitability gate + compaction-lineage suppression + genuine 2-branch fork promotion!
    let dir3 = unique_temp_dir("composite-profit");
    let pool3 = SlabPool::sized(&layout, 32 * 4096, 0).unwrap();
    let mem3 = MemoryStore::new(id, &geom, pool3, backend.clone(), true).unwrap();
    let disk3 = DiskStore::open(&dir3, id, &geom, 8 * 1024 * 1024, backend.clone(), Duration::ZERO)
        .unwrap();
    let mut store3 = CompositeStore::new(mem3, disk3).unwrap();

    let mut h_base = PrefixHistory::new(id);
    h_base.append(&make_tokens(5000, 64), &[]).unwrap();
    let k_base = h_base.key_at(64).unwrap();
    // Tiny prefill_saved_ns = 1 ns -> unprofitable to spill -> stays dram_only!
    store3
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(100),
            key: k_base,
            ancestors: Vec::new(),
            bucket: h_base.bucket_at(64).unwrap(),
            chain_pages: vec![PageId(0)],
            tail_pages: 1,
            slot: StateSlotId(0),
            prefill_saved_ns: 1,
        })
        .unwrap();
    assert_eq!(store3.stats().dram_only_records, 1);
    assert_eq!(store3.stats().spill_skipped_unprofitable, 1);
    assert!(!store3.disk().index().contains(&k_base));

    // Record linear compaction lineage: child 1 MUST NOT count as a fork!
    let mut h_c1 = h_base.clone();
    h_c1.append(&make_tokens(5100, 64), &[]).unwrap();
    let k_c1 = h_c1.key_at(128).unwrap();
    store3.record_compacted_lineage(k_c1, k_base);
    store3
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(101),
            key: k_c1,
            ancestors: vec![k_base],
            bucket: h_c1.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 1,
            slot: StateSlotId(1),
            prefill_saved_ns: 1,
        })
        .unwrap();
    assert!(!store3.disk().index().contains(&k_base));

    // Now add TWO genuine distinct forks (c2 and c3) -> promotes k_base out of dram_only to disk!
    for (idx, tok_base) in [(2u32, 5200u32), (3u32, 5300u32)] {
        let mut hf = h_base.clone();
        hf.append(&make_tokens(tok_base, 64), &[]).unwrap();
        let kf = hf.key_at(128).unwrap();
        store3
            .store(&PublishedCheckpoint {
                capture_role: RetentionRole::Endpoint,
                id: CheckpointId(100 + idx as u64),
                key: kf,
                ancestors: vec![k_base],
                bucket: hf.bucket_at(128).unwrap(),
                chain_pages: vec![PageId(0), PageId(idx)],
                tail_pages: 1,
                slot: StateSlotId(idx),
                prefill_saved_ns: 100_000_000,
            })
            .unwrap();
    }
    let mut evs = Vec::new();
    store3.poll(&mut evs).unwrap();
    assert!(
        store3.disk().index().contains(&k_base),
        "2-branch fork MUST promote dram_only ancestor to disk!"
    );
    store3.verify_subset_invariant().unwrap();

    // 4. Verify disk eviction immediately purges evicted key from DRAM (strict subset invariant!).
    let dir4 = unique_temp_dir("composite-subset-evict");
    let pool4 = SlabPool::sized(&layout, 32 * 4096, 0).unwrap();
    let mem4 = MemoryStore::new(id, &geom, pool4, backend.clone(), true).unwrap();
    // Budget fits ~1 raw 2-page record (~16 KiB) cleanly, forcing eviction on the 2nd record!
    let disk4 = DiskStore::open(&dir4, id, &geom, 20 * 1024, backend.clone(), Duration::ZERO)
        .unwrap();
    let mut store4 = CompositeStore::new(mem4, disk4).unwrap();
    let mut h1 = PrefixHistory::new(id);
    h1.append(&make_tokens(7000, 128), &[]).unwrap();
    let k1 = h1.key_at(128).unwrap();
    store4
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(201),
            key: k1,
            ancestors: Vec::new(),
            bucket: h1.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 2,
            slot: StateSlotId(0),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    assert!(store4.disk().index().contains(&k1));
    assert!(store4.memory().index().contains(&k1));

    let mut h2 = PrefixHistory::new(id);
    h2.append(&make_tokens(8000, 128), &[]).unwrap();
    let k2 = h2.key_at(128).unwrap();
    store4
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(202),
            key: k2,
            ancestors: Vec::new(),
            bucket: h2.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(2), PageId(3)],
            tail_pages: 2,
            slot: StateSlotId(1),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    // Disk evicted k1 -> DRAM MUST ALSO have evicted k1!
    assert!(!store4.disk().index().contains(&k1));
    assert!(!store4.memory().index().contains(&k1));
    assert!(store4.disk().index().contains(&k2));
    store4.verify_subset_invariant().unwrap();

    store2.close().unwrap();
    store3.close().unwrap();
    store4.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&dir2);
    let _ = fs::remove_dir_all(&dir3);
    let _ = fs::remove_dir_all(&dir4);
}

// ============================================================================
// 6. Session Bridge, Anti-Duplicate-Work Single-Flight, & Reconciliation Finality
// ============================================================================

#[test]
fn session_bridge_prefill_fanout_dedup_failover_and_prompt_isolation() {
    let id = [0x91; 32];
    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 12]).unwrap();
    let header = ContinuationHeader::new(
        "agent-model-70b",
        b"system: orchestrate tools carefully",
        [("temperature".to_owned(), 0.0)],
        Some("workspace-a".into()),
        PrefixCacheWritePolicy::Default,
    );
    let prompt = make_tokens(1, 64);

    // 1. 3 concurrent identical agents arrive -> 1 Leader, 2 Followers (ZERO triple prefill!).
    let d1 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt.clone()))
        .unwrap();
    let d2 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt.clone()))
        .unwrap();
    let d3 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt.clone()))
        .unwrap();
    assert!(matches!(d1, AdmissionDecision::PrefillAsLeader { .. }));
    assert!(matches!(d2, AdmissionDecision::JoinedPrefillLeader { .. }));
    assert!(matches!(d3, AdmissionDecision::JoinedPrefillLeader { .. }));
    assert!(engine.session_is_waiting(d2.session_id()));
    assert!(engine.session_is_waiting(d3.session_id()));

    // Leader settles WITH private generated tokens -> followers MUST receive ONLY the 64-token prompt-end checkpoint!
    let settled = engine
        .settle_turn(TurnSettlementRequest {
            session_id: d1.session_id(),
            generated_tokens: make_tokens(9000, 16),
            role: RetentionRole::Anchor,
            prefill_ns: 4_000_000,
            ready_after: None,
            new_continuation_id: Some("leader-turn-1".into()),
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        })
        .unwrap();
    assert_eq!(settled.consumed_tokens, 80);
    assert_eq!(
        settled.awakened_followers,
        vec![d2.session_id(), d3.session_id()]
    );
    let follower_cp = engine.session_checkpoint(d2.session_id()).unwrap();
    assert_eq!(
        engine.cache().checkpoint(follower_cp).unwrap().prefix().consumed_tokens,
        64,
        "followers MUST NOT inherit leader's private generated tokens!"
    );
    assert_eq!(engine.session_checkpoint(d3.session_id()), Some(follower_cp));
    assert_ne!(Some(follower_cp), settled.checkpoint);

    engine.abort_session(d2.session_id(), false).unwrap();
    engine.abort_session(d3.session_id(), false).unwrap();

    // 2. Automatic leader failover when leader aborts mid-prefill!
    let prompt2 = make_tokens(500, 64);
    let f1 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt2.clone()))
        .unwrap();
    let f2 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt2.clone()))
        .unwrap();
    let f3 = engine
        .admit_session(SessionRequest::new(header, prompt2))
        .unwrap();
    assert!(matches!(f1, AdmissionDecision::PrefillAsLeader { .. }));
    assert!(matches!(f2, AdmissionDecision::JoinedPrefillLeader { .. }));
    assert!(matches!(f3, AdmissionDecision::JoinedPrefillLeader { .. }));

    // Leader f1 aborts -> f2 is automatically promoted to Leader!
    let abort = engine.abort_session(f1.session_id(), false).unwrap();
    assert!(matches!(
        abort.failover,
        PrefillFailover::LeaderPromoted {
            new_leader,
            remaining_followers: 1,
            ..
        } if new_leader == f2.session_id()
    ));
    assert!(!engine.session_is_waiting(f2.session_id()));
    assert!(engine.session_is_waiting(f3.session_id()));

    // Promoted leader f2 settles -> f3 awakens with zero deadlock!
    let s2 = engine
        .settle_turn(TurnSettlementRequest {
            session_id: f2.session_id(),
            generated_tokens: Vec::new(),
            role: RetentionRole::Anchor,
            prefill_ns: 2_000_000,
            ready_after: None,
            new_continuation_id: None,
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        })
        .unwrap();
    assert_eq!(s2.awakened_followers, vec![f3.session_id()]);
    engine.abort_session(f3.session_id(), false).unwrap();

    let finality = engine.reconcile_and_settle(Fence(5)).unwrap();
    assert!(finality.invariants_ok);
    assert_eq!(finality.leaked_pages, 0);
    assert_eq!(finality.active_sessions, 0);
    assert_eq!(finality.active_prefill_flights, 0);
    assert_eq!(finality.prefill_dedup_hits, 4);
}

struct FailingFetchHostStore {
    hit_key: PrefixKey,
    pending: Vec<StoreEvent>,
}

impl HostStore for FailingFetchHostStore {
    fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit> {
        let target = self.hit_key.consumed_tokens;
        if target <= resident || target > before {
            return None;
        }
        if history.key_at(target) != Some(self.hit_key) {
            return None;
        }
        Some(HostHit {
            key: self.hit_key,
            consumed_tokens: target,
            resident_tokens: resident,
            pages: 2,
            bytes: 8192,
            tier: Tier::Disk,
            estimated_seconds: 0.001,
            chain: heav3ns_cache::Match {
                key: self.hit_key,
                consumed_tokens: target,
                resident_tokens: resident,
                nodes: vec![self.hit_key],
                skip_pages: 0,
                pages: 2,
            },
        })
    }
    fn store(&mut self, _: &PublishedCheckpoint) -> heav3ns_cache::Result<StoreOutcome> {
        Ok(StoreOutcome::Present)
    }
    fn fetch(&mut self, hit: HostHit, _: InboundTicket) -> heav3ns_cache::Result<()> {
        self.pending.push(StoreEvent::Fetched {
            key: hit.key,
            result: Err(Error::Checksum(ChecksumDomain::RawXxh3)),
        });
        Ok(())
    }
    fn poll(&mut self, events: &mut Vec<StoreEvent>) -> heav3ns_cache::Result<()> {
        events.append(&mut self.pending);
        Ok(())
    }
    fn stats(&self) -> StoreStats {
        StoreStats::default()
    }
    fn close(&mut self) -> heav3ns_cache::Result<()> {
        Ok(())
    }
}

#[test]
fn session_bridge_single_flight_inbound_restore_shared_trunk_cancel_and_rollback() {
    let dir = unique_temp_dir("session-inbound");
    let id = [0x92; 32];
    let comp = if cfg!(feature = "codec") {
        KvCompression::Cpu
    } else {
        KvCompression::Off
    };
    let geom = test_geometry(1, 64, 32, comp);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    backend.write_page(0, PageId(0), &vec![0x55; 4096]);
    backend.write_page(0, PageId(1), &vec![0x66; 4096]);
    backend.write_row(0, StateSlotId(0), &vec![0x77; 4096]);

    let slab_pool = SlabPool::sized(&layout, 1024 * 1024, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, slab_pool, backend.clone(), true).unwrap();
    let disk = DiskStore::open(&dir, id, &geom, 16 * 1024 * 1024, backend.clone(), Duration::ZERO)
        .unwrap();
    let comp_store = CompositeStore::new(mem, disk).unwrap();

    let mut engine = KvCacheEngine::new(id, 32, 64, vec![0..0; 12])
        .unwrap()
        .with_host_store(Box::new(comp_store));
    let header = ContinuationHeader::new(
        "agent-70b",
        b"system: shared agent trunk",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Seed trunk checkpoint into GPU -> offloaded into CompositeStore!
    let trunk = make_tokens(1, 128);
    let seed = engine
        .admit_session(SessionRequest::new(header.clone(), trunk.clone()))
        .unwrap();
    let settled = engine
        .settle_turn(TurnSettlementRequest {
            session_id: seed.session_id(),
            generated_tokens: Vec::new(),
            role: RetentionRole::Anchor,
            prefill_ns: 80_000_000,
            ready_after: None,
            new_continuation_id: None,
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        })
        .unwrap();
    assert_eq!(settled.offload_outcome, Some(StoreOutcome::Queued));
    let f1 = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert_eq!(f1.settled_host_stores, 1);
    assert!(f1.invariants_ok);

    // 2. Evict GPU cache completely so next requests MUST restore from HostStore!
    let ev = engine.cache_mut().evict_all_unpinned();
    for r in &ev.retired {
        engine
            .pool_mut()
            .evict_published(r.snapshot, r.retire_after)
            .unwrap();
    }
    let f2 = engine.reconcile_and_settle(Fence(2)).unwrap();
    assert!(engine.cache().is_empty());
    assert!(f2.invariants_ok);
    assert_eq!(f2.leaked_pages, 0);

    // 3. Three concurrent agent sessions arrive with DIVERGING suffixes sharing `trunk`!
    let mut p_a = trunk.clone();
    p_a.extend_from_slice(&make_tokens(1000, 64));
    let mut p_b = trunk.clone();
    p_b.extend_from_slice(&make_tokens(2000, 64));
    let mut p_c = trunk;
    p_c.extend_from_slice(&make_tokens(3000, 64));

    let da = engine
        .admit_session(SessionRequest::new(header.clone(), p_a))
        .unwrap();
    let db = engine
        .admit_session(SessionRequest::new(header.clone(), p_b))
        .unwrap();
    let dc = engine
        .admit_session(SessionRequest::new(header.clone(), p_c))
        .unwrap();

    // Only Session A starts a HostStore fetch; B & C deduplicate onto the SAME single-flight ticket!
    assert!(matches!(da, AdmissionDecision::StartedInboundRestore { .. }));
    assert!(matches!(db, AdmissionDecision::JoinedInboundRestore { .. }));
    assert!(matches!(dc, AdmissionDecision::JoinedInboundRestore { .. }));
    assert_eq!(engine.single_flight().inbound_flight_count(), 1);
    assert_eq!(engine.single_flight().inbound_dedup_hits(), 2);

    // Cancel Session B mid-flight -> flight stays alive for A & C!
    engine.abort_session(db.session_id(), false).unwrap();

    // Reconcile & settle -> A & C awaken pinned to restored GPU checkpoint!
    let f3 = engine.reconcile_and_settle(Fence(3)).unwrap();
    assert_eq!(f3.settled_inbound_ok, 1);
    assert_eq!(f3.settled_inbound_failed, 0);
    assert_eq!(
        f3.awakened_inbound_sessions,
        vec![da.session_id(), dc.session_id()]
    );
    assert!(engine.session_checkpoint(da.session_id()).is_some());
    assert_eq!(
        engine.session_checkpoint(da.session_id()),
        engine.session_checkpoint(dc.session_id())
    );
    assert!(f3.invariants_ok);
    assert_eq!(f3.leaked_pages, 0);

    engine.abort_session(da.session_id(), false).unwrap();
    engine.abort_session(dc.session_id(), false).unwrap();

    // 4. Test atomic rollback when an inbound restore FAILS (e.g. disk checksum corruption)!
    let mut h_fail = PrefixHistory::with_core_parameters_and_salt(id, [], None);
    let fail_tokens = make_tokens(777, 128);
    h_fail.append(&fail_tokens, &[]).unwrap();
    let fail_key = h_fail.key_at(128).unwrap();
    let mut fail_engine = KvCacheEngine::new(id, 16, 64, vec![0..0; 4])
        .unwrap()
        .with_host_store(Box::new(FailingFetchHostStore {
            hit_key: fail_key,
            pending: Vec::new(),
        }));
    let free_pages_before = fail_engine.pool().free_page_count();
    let free_snaps_before = fail_engine.pool().free_snapshot_count();

    let df = fail_engine
        .admit_session(SessionRequest::new(header, fail_tokens))
        .unwrap();
    assert!(matches!(df, AdmissionDecision::StartedInboundRestore { .. }));
    assert_eq!(fail_engine.pool().free_page_count(), free_pages_before - 2);
    assert_eq!(
        fail_engine.pool().free_snapshot_count(),
        free_snaps_before - 1
    );

    let rf = fail_engine.reconcile_and_settle(Fence(1)).unwrap();
    assert_eq!(rf.settled_inbound_failed, 1);
    assert_eq!(rf.failed_inbound_sessions, vec![df.session_id()]);
    assert!(rf.invariants_ok);
    assert_eq!(rf.leaked_pages, 0);
    // 100% of reserved pages and snapshot returned!
    assert_eq!(fail_engine.pool().free_page_count(), free_pages_before);
    assert_eq!(fail_engine.pool().free_snapshot_count(), free_snaps_before);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn session_bridge_ephemeral_worker_fork_leak_prevention_and_finality() {
    let dir = unique_temp_dir("session-fork-leak");
    let id = [0x93; 32];
    let geom = test_geometry(1, 16, 32, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    let slab_pool = SlabPool::sized(&layout, 1024 * 1024, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, slab_pool, backend.clone(), true).unwrap();
    let disk = DiskStore::open(&dir, id, &geom, 8 * 1024 * 1024, backend, Duration::ZERO).unwrap();
    let comp_store = CompositeStore::new(mem, disk).unwrap();

    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 12])
        .unwrap()
        .with_continuation_limits(4, 1024 * 1024)
        .with_host_store(Box::new(comp_store));
    let header = ContinuationHeader::new(
        "agent-model",
        b"system: trunk context",
        [("top_p".to_owned(), 0.9)],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Commit trunk continuation at 64 tokens.
    let trunk_tokens = make_tokens(1, 64);
    let d_trunk = engine
        .admit_session(
            SessionRequest::new(header.clone(), trunk_tokens.clone()).with_preserve_boundary(true),
        )
        .unwrap();
    let s_trunk = engine
        .settle_turn(TurnSettlementRequest {
            session_id: d_trunk.session_id(),
            generated_tokens: Vec::new(),
            role: RetentionRole::Anchor,
            prefill_ns: 50_000_000,
            ready_after: None,
            new_continuation_id: Some("trunk-v1".into()),
            prefix_boundary_tokens: None,
            preserve_boundary: true,
        })
        .unwrap();
    let trunk_rec = s_trunk.continuation.unwrap();
    let trunk_cp = s_trunk.checkpoint.unwrap();
    engine.reconcile_and_settle(Fence(1)).unwrap();

    // 2. Zero-copy fork two ephemeral GpuOnly workers off "trunk-v1".
    let w_a = engine
        .fork_session("trunk-v1", "worker-a", PrefixCacheWritePolicy::GpuOnly)
        .unwrap();
    let w_b = engine
        .fork_session("trunk-v1", "worker-b", PrefixCacheWritePolicy::GpuOnly)
        .unwrap();
    assert!(Arc::ptr_eq(&trunk_rec.prompt_tokens, &w_a.prompt_tokens));
    assert!(Arc::ptr_eq(&trunk_rec.prompt_tokens, &w_b.prompt_tokens));
    assert_eq!(engine.continuations().active_children("trunk-v1"), 2);
    assert!(engine.continuations().delete("trunk-v1").is_err());

    // 3. Fail-closed exact-prefix guard: 1-token flip MUST be rejected on admission!
    let mut bad_tokens = trunk_tokens.clone();
    bad_tokens[10] ^= 0x1;
    bad_tokens.extend_from_slice(&make_tokens(500, 32));
    assert!(
        engine
            .admit_session(
                SessionRequest::new(w_a.header.clone(), bad_tokens)
                    .with_parent("worker-a")
                    .with_role(RetentionRole::Endpoint)
            )
            .is_err()
    );

    // 4. Worker A executes incremental flushes at 96, 128, and settles at 160 tokens!
    // Superseded intermediate flush snapshots MUST be eagerly compacted/pruned to prevent leaks!
    let mut tokens_a = trunk_tokens.clone();
    tokens_a.extend_from_slice(&make_tokens(1000, 96)); // total 160
    let da = engine
        .admit_session(
            SessionRequest::new(w_a.header.clone(), tokens_a.clone())
                .with_parent("worker-a")
                .with_role(RetentionRole::Endpoint),
        )
        .unwrap();
    let fl1 = engine
        .flush_checkpoint(da.session_id(), 96, RetentionRole::Endpoint, 500_000, None)
        .unwrap();
    assert_eq!(fl1.pruned_side_leaves, 0);
    let fl2 = engine
        .flush_checkpoint(da.session_id(), 128, RetentionRole::Endpoint, 500_000, None)
        .unwrap();
    assert_eq!(
        fl2.pruned_side_leaves, 1,
        "flush 2 MUST compact/prune superseded intermediate flush 1!"
    );
    let sa = engine
        .settle_turn(TurnSettlementRequest {
            session_id: da.session_id(),
            generated_tokens: Vec::new(),
            role: RetentionRole::Endpoint,
            prefill_ns: 2_000_000,
            ready_after: None,
            new_continuation_id: None,
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        })
        .unwrap();
    assert_eq!(
        sa.pruned_side_leaves, 1,
        "settle_turn MUST compact/prune superseded intermediate flush 2!"
    );
    // Worker A had GpuOnly policy -> NOT offloaded to HostStore yet!
    assert_eq!(sa.offload_outcome, None);
    let worker_a_cp = sa.checkpoint.unwrap();
    assert!(!engine.cache().checkpoint(worker_a_cp).unwrap().offloadable());

    // 5. Worker B explores a speculative branch, flushes, and ABORTS with discard_branch=true!
    let mut tokens_b = trunk_tokens;
    tokens_b.extend_from_slice(&make_tokens(2000, 64)); // total 128
    let db = engine
        .admit_session(
            SessionRequest::new(w_b.header.clone(), tokens_b)
                .with_parent("worker-b")
                .with_role(RetentionRole::Endpoint),
        )
        .unwrap();
    let fl_b = engine
        .flush_checkpoint(db.session_id(), 112, RetentionRole::Endpoint, 500_000, None)
        .unwrap();
    let inflation_before = engine.cache().inflation_clock();
    let ab = engine.abort_session(db.session_id(), true).unwrap();
    assert_eq!(ab.retired_snapshots, 1);
    assert_eq!(ab.retired_pages, 3); // (112 - 64) / 16 = 3 pages strictly beyond trunk!
    // Branch abort MUST NOT inflate GDSF clock L, and MUST preserve Trunk & Worker A!
    assert_eq!(engine.cache().inflation_clock(), inflation_before);
    assert!(engine.cache().checkpoint(fl_b.checkpoint).is_err());
    assert!(engine.cache().checkpoint(trunk_cp).is_ok());
    assert!(engine.cache().checkpoint(worker_a_cp).is_ok());

    // 6. A Default-policy session later settles on Worker A's exact prefix -> monotonically promotes GpuOnly -> offloadable!
    let d_promote = engine
        .admit_session(SessionRequest::new(header, tokens_a))
        .unwrap();
    assert!(matches!(d_promote, AdmissionDecision::GpuExactHit { .. }));
    let s_promote = engine
        .settle_turn(TurnSettlementRequest {
            session_id: d_promote.session_id(),
            generated_tokens: Vec::new(),
            role: RetentionRole::Anchor,
            prefill_ns: 60_000_000,
            ready_after: None,
            new_continuation_id: None,
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        })
        .unwrap();
    assert_eq!(s_promote.checkpoint, Some(worker_a_cp));
    assert!(engine.cache().checkpoint(worker_a_cp).unwrap().offloadable());
    assert_eq!(s_promote.offload_outcome, Some(StoreOutcome::Queued));

    // Final authoritative reconciliation & invariant check!
    let finality = engine.reconcile_and_settle(Fence(10)).unwrap();
    assert!(finality.invariants_ok);
    assert_eq!(finality.leaked_pages, 0);
    assert_eq!(finality.settled_host_stores, 1);
    assert!(
        engine
            .cache()
            .checkpoint(worker_a_cp)
            .unwrap()
            .host_restore_ns()
            .is_some(),
        "settled host store MUST update GDSF host_restore_ns hint!"
    );
    assert!(finality.side_leaves_pruned >= 3);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn copy_gate_and_budgeter_cut_planner_and_pool_stress() {
    let gate = Arc::new(CopyEngineGate::new());
    let peer = gate.enter_peer_graph().unwrap();
    assert!(gate.would_wait_offload(OffloadPriority::Urgent).unwrap());
    assert!(
        gate.try_enter_offload_batch(OffloadPriority::Urgent)
            .unwrap()
            .is_none()
    );
    drop(peer);
    let offload = gate.try_enter_offload_batch(OffloadPriority::Urgent).unwrap();
    assert!(offload.is_some());
    drop(offload);

    let budgeter = CheckpointBudgeter::default();
    let buckets = vec![
        PrefillBucket {
            capacity: 64,
            non_terminal_ns: Some(1_000_000),
            terminal_ns: Some(1_100_000),
        },
        PrefillBucket {
            capacity: 256,
            non_terminal_ns: Some(3_000_000),
            terminal_ns: Some(3_200_000),
        },
    ];
    let work = CheckpointBudgeter::unmeasured_interval_work(&buckets, 0, 300).unwrap();
    assert!(work > 300);
    let lb = CheckpointBudgeter::measured_interval_lower_bound_ns(&buckets, 0, 300).unwrap();
    assert!(lb >= 4_000_000);
    assert!(budgeter.anchor_split_affordable(100_000_000, 4_000_000, 0));
    assert!(!budgeter.anchor_split_affordable(100_000_000, 6_000_000, 0));

    let mut pool = AliasedPagePool::new(8, 8, vec![2..4, 4..6]);
    let q = pool
        .quote_snapshots(
            2,
            2,
            RetentionRank {
                use_epoch: 1,
                role: RetentionRole::Endpoint,
                consumed_tokens: 64,
            },
            None,
        )
        .unwrap();
    assert_eq!(q.snapshots.len(), 2);
    let p = pool.allocate_page().unwrap();
    pool.release_page(p, true);
    pool.verify_invariants().unwrap();
}

// ============================================================================
// 7. Phase 5: Formal AsyncTransfer / MultiRankBarrier Fuzzers & Root-Bug Proofs
// ============================================================================

#[test]
fn tla_fuzzer_async_transfer_pipeline_3000_steps() {
    let limits = AsyncTransferLimits {
        max_total_io: 4,
        max_bg_io: 2,
        max_total_dma: 4,
        max_bg_dma: 2,
        max_d2h: 2,
        bounce_slots: 6,
        max_queue: 8,
    };
    let mut pipe = AsyncTransferPipeline::new(limits).unwrap();
    pipe.verify_invariants().unwrap();
    assert!(pipe.can_release());
    pipe.start().unwrap();
    assert!(!pipe.can_release());

    let mut rng = Rng::new(0xA5A5_1234_5678_9ABCu64);
    for step in 0..3000 {
        match rng.gen_range(16) {
            0 => {
                let _ = pipe.enqueue_io();
            }
            1 => {
                let _ = pipe.enqueue_dma();
            }
            2 => {
                let _ = pipe.enqueue_d2h();
            }
            3 => {
                let _ = pipe.dispatch_io(rng.gen_range(2) == 0, rng.gen_range(2) == 0);
            }
            4 => {
                let _ = pipe.flush_io(1);
            }
            5 => {
                let _ = pipe.complete_io(
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                );
            }
            6 => {
                let _ = pipe.dispatch_dma(rng.gen_range(2) == 0, rng.gen_range(2) == 0);
            }
            7 => {
                let _ = pipe.mark_dma_faulted(rng.gen_range(2) == 0);
            }
            8 => {
                let _ = pipe.complete_dma(
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                    rng.gen_range(2) == 0,
                );
            }
            9 => {
                let _ = pipe.dispatch_d2h();
            }
            10 => {
                let _ = pipe.mark_d2h_faulted(rng.gen_range(2) == 0);
            }
            11 => {
                let _ = pipe.complete_d2h(rng.gen_range(2) == 0, rng.gen_range(2) == 0);
            }
            12 => {
                let _ = pipe.cancel_epoch(
                    rng.gen_range(2),
                    rng.gen_range(2),
                    rng.gen_range(2),
                    rng.gen_range(2),
                );
            }
            13 => {
                if pipe.phase() == TransferPhase::Running && rng.gen_range(8) == 0 {
                    let _ = pipe.begin_drain();
                } else if pipe.phase() == TransferPhase::Draining {
                    let _ = pipe.finish_pause_ok();
                } else if pipe.phase() == TransferPhase::Idle {
                    let _ = pipe.start();
                }
            }
            _ => {
                if pipe.phase() == TransferPhase::Idle {
                    let _ = pipe.start();
                }
            }
        }
        pipe.verify_invariants()
            .unwrap_or_else(|e| panic!("AsyncTransfer invariant failed at step {step}: {e}"));
    }

    // Verify FailedDrain permanently retains ownership (`can_release() == false`).
    let mut fail_pipe = AsyncTransferPipeline::new(limits).unwrap();
    fail_pipe.start().unwrap();
    fail_pipe.enqueue_d2h().unwrap();
    fail_pipe.dispatch_d2h().unwrap();
    fail_pipe.mark_d2h_faulted(true).unwrap();
    fail_pipe.begin_drain().unwrap();
    assert!(fail_pipe.finish_drain_ok().is_err());
    fail_pipe.finish_drain_fail().unwrap();
    assert!(!fail_pipe.can_release());
    fail_pipe.verify_invariants().unwrap();
}

#[test]
fn tla_fuzzer_multi_rank_barrier_and_export_fits() {
    let mut barrier = MultiRankBarrier::new(4).unwrap();
    // Window 1: partial acceptance (ranks 0, 1, 2 accept; rank 3 refuses).
    assert!(barrier.submit(1, [0, 1, 2]).unwrap());
    // Window 2: all 4 ranks accept.
    assert!(barrier.submit(2, [0, 1, 2, 3]).unwrap());
    // Rank 0 cannot complete window 2 before window 1 (FIFO enforced).
    assert!(barrier.complete(2, 0, Ok(100)).is_err());
    // Rank 3 WAS NOT in window 1, so rank 3 CAN complete window 2 immediately!
    assert_eq!(barrier.complete(2, 3, Ok(40)).unwrap(), None);
    barrier.verify_invariants().unwrap();

    assert_eq!(barrier.complete(1, 0, Ok(10)).unwrap(), None);
    assert_eq!(barrier.complete(1, 2, Ok(20)).unwrap(), None);
    let r1 = barrier.complete(1, 1, Ok(30)).unwrap().unwrap();
    assert_eq!(r1.total_bytes, 60);
    assert!(r1.error.is_some()); // Rank 3 refusal preserved!

    assert_eq!(barrier.complete(2, 0, Ok(100)).unwrap(), None);
    assert_eq!(barrier.complete(2, 1, Ok(100)).unwrap(), None);
    let r2 = barrier.complete(2, 2, Ok(100)).unwrap().unwrap();
    assert_eq!(r2.total_bytes, 340);
    assert!(r2.error.is_none());
    assert_eq!(barrier.pending_windows(), 0);
    barrier.verify_invariants().unwrap();

    // Verify `build_export_chain`, `host_chain_kept`, and `export_fits` headroom checks!
    let id = [0xAA; 32];
    let mut cache = PrefixCheckpointCache::new(id, 6, 4, 16).unwrap();
    let mut pool = AliasedPagePool::new(6, 6, vec![0..0; 4]);
    let mut h1 = PrefixHistory::new(id);
    h1.append(&make_tokens(1, 48), &[]).unwrap();
    let p_a = pool.allocate_pages(2).unwrap();
    let s_a = pool.allocate_snapshot_for_capture(1, Fence(0)).unwrap();
    let cp_a = cache
        .publish(
            &h1,
            &Publication {
                parent: None,
                consumed_tokens: 32,
                tail_pages: p_a,
                snapshot: StateSnapshot {
                    id: s_a,
                    consumed_tokens: 32,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let p_b = pool.allocate_pages(1).unwrap();
    let s_b = pool.allocate_snapshot_for_capture(2, Fence(0)).unwrap();
    let cp_b = cache
        .publish(
            &h1,
            &Publication {
                parent: Some(cp_a),
                consumed_tokens: 48,
                tail_pages: p_b,
                snapshot: StateSnapshot {
                    id: s_b,
                    consumed_tokens: 48,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    // Add an unrelated unpinned sibling occupying the remaining 3 pages (0 free pages left!).
    let mut h2 = PrefixHistory::new(id);
    h2.append(&make_tokens(500, 48), &[]).unwrap();
    let p_sib = pool.allocate_pages(3).unwrap();
    let s_sib = pool.allocate_snapshot_for_capture(3, Fence(0)).unwrap();
    let cp_sib = cache
        .publish(
            &h2,
            &Publication {
                parent: None,
                consumed_tokens: 48,
                tail_pages: p_sib,
                snapshot: StateSnapshot {
                    id: s_sib,
                    consumed_tokens: 48,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();

    let chain = build_export_chain(&cache, cp_b, 16, true).unwrap();
    assert_eq!(chain.nodes.len(), 2);
    assert_eq!(chain.skip_pages, 1);
    assert_eq!(chain.row, Some(StateSlotId(s_b.0)));

    let (hchain, kept) = host_chain_kept(
        16,
        16,
        true,
        &[
            (cache.checkpoint(cp_a).unwrap().prefix(), 2),
            (cache.checkpoint(cp_b).unwrap().prefix(), 1),
        ],
    );
    assert_eq!(kept, vec![0, 1]);
    assert_eq!(hchain.total_pages, 2);

    // 0 free pages, but sibling `cp_sib` is unpinned (3 reclaimable pages) -> export_fits(3, 1) == true!
    assert!(export_fits(&cache, &pool, cp_b, 3, 1));
    assert!(!export_fits(&cache, &pool, cp_b, 4, 1));
    // Pin sibling -> now 0 reclaimable pages -> export_fits(1, 0) == false!
    cache.pin(cp_sib).unwrap();
    assert!(!export_fits(&cache, &pool, cp_b, 1, 0));
}

#[test]
fn regression_disk_store_packed_codec_multirank_replication_and_catalog_reopen() {
    // 1. Multi-rank (2-rank) DiskStore with codec (when enabled) persists .catalog on close()
    //    and hits .catalog on reopen (`from_catalog == true`), using exact window reads!
    let dir1 = unique_temp_dir("reg-disk-codec-cat");
    let id = [0xB1; 32];
    let comp = if cfg!(feature = "codec") {
        KvCompression::Cpu
    } else {
        KvCompression::Off
    };
    let geom = test_geometry(2, 64, 32, comp);
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    for r in 0..2 {
        backend.write_page(r, PageId(0), &vec![0x42; 4096]);
        backend.write_page(r, PageId(1), &vec![0x43; 4096]);
        backend.write_row(r, StateSlotId(0), &vec![0x44; 4096]);
    }
    let mut hist = PrefixHistory::new(id);
    hist.append(&make_tokens(1, 128), &[]).unwrap();
    let key = hist.key_at(128).unwrap();

    {
        let mut disk = DiskStore::open(&dir1, id, &geom, 16 * 1024 * 1024, backend.clone(), Duration::ZERO)
            .unwrap();
        assert_eq!(
            disk.store(&PublishedCheckpoint {
                capture_role: RetentionRole::Anchor,
                id: CheckpointId(1),
                key,
                ancestors: Vec::new(),
                bucket: hist.bucket_at(128).unwrap(),
                chain_pages: vec![PageId(0), PageId(1)],
                tail_pages: 2,
                slot: StateSlotId(0),
                prefill_saved_ns: 50_000_000,
            })
            .unwrap(),
            StoreOutcome::Queued
        );
        #[cfg(feature = "codec")]
        assert!(
            disk.index().node(&key).unwrap().location.header.packed.is_some(),
            "DiskStore::store() MUST encode packed v4 when compression != Off!"
        );
        disk.close().unwrap();
    }
    // Verify `.catalog` was persisted on `close()` -> direct `scan_directory` reports `from_catalog == true`!
    let scanned = heav3ns_cache::record::scan_directory(&dir1).unwrap();
    assert_eq!(scanned.len(), 1);
    assert!(
        scanned[0].from_catalog,
        "DiskStore::close() MUST persist .catalog for O(1) reopen!"
    );

    // Reopen and fetch into fresh pages verifying bit-exact decode across BOTH ranks!
    {
        let mut disk2 = DiskStore::open(&dir1, id, &geom, 16 * 1024 * 1024, backend.clone(), Duration::ZERO)
            .unwrap();
        let hit = disk2.lookup(&hist, 0, u64::MAX).unwrap();
        disk2
            .fetch(
                hit,
                InboundTicket {
                    key,
                    pages: vec![PageId(10), PageId(11)],
                    slot: StateSlotId(5),
                },
            )
            .unwrap();
        for r in 0..2 {
            assert_eq!(backend.read_page(r, PageId(10)), vec![0x42; 4096]);
            assert_eq!(backend.read_page(r, PageId(11)), vec![0x43; 4096]);
            assert_eq!(backend.read_row(r, StateSlotId(5)), vec![0x44; 4096]);
        }
        disk2.close().unwrap();
    }

    // 2. Regression proof for BUG #3: 2-rank uncompressed CompositeStore with identical
    //    rank-0 & rank-1 pages AND rows (`Replication { pages: true, row: true }`)!
    let dir2 = unique_temp_dir("reg-comp-multirank-rep");
    let raw_geom = test_geometry(2, 64, 32, KvCompression::Off);
    let raw_layout = Layout::new(&raw_geom).unwrap();
    let raw_backend = Arc::new(InMemoryKvBackend::new(&raw_geom).unwrap());
    for r in 0..2 {
        raw_backend.write_page(r, PageId(0), &vec![0x7A; 4096]);
        raw_backend.write_row(r, StateSlotId(0), &vec![0x8B; 4096]);
    }
    let pool = SlabPool::sized(&raw_layout, 16 * raw_layout.page_record_bytes, 2).unwrap();
    let mem = MemoryStore::new(id, &raw_geom, pool, raw_backend.clone(), true).unwrap();
    let disk = DiskStore::open(
        &dir2,
        id,
        &raw_geom,
        16 * 1024 * 1024,
        raw_backend.clone(),
        Duration::ZERO,
    )
    .unwrap();
    let mut comp_store = CompositeStore::new(mem, disk).unwrap();
    let mut h_rep = PrefixHistory::new(id);
    h_rep.append(&make_tokens(50, 64), &[]).unwrap();
    let k_rep = h_rep.key_at(64).unwrap();
    comp_store
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Anchor,
            id: CheckpointId(2),
            key: k_rep,
            ancestors: Vec::new(),
            bucket: h_rep.bucket_at(64).unwrap(),
            chain_pages: vec![PageId(0)],
            tail_pages: 1,
            slot: StateSlotId(0),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    let dnode = comp_store.disk().index().node(&k_rep).unwrap();
    assert!(dnode.location.header.replication().pages);
    assert!(dnode.location.header.replication().row);
    assert_eq!(dnode.location.header.row_record_bytes(), 4096);
    comp_store.verify_subset_invariant().unwrap();
    comp_store.close().unwrap();

    let _ = fs::remove_dir_all(&dir1);
    let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn regression_leader_failover_resumes_from_partial_gpu_trunk_without_dup_pages() {
    let id = [0xB2; 32];
    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8]).unwrap();
    let header = ContinuationHeader::new(
        "model-failover",
        b"system: trunk",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Seed 64-token trunk (4 pages).
    let trunk = make_tokens(1, 64);
    let d0 = engine
        .admit_session(SessionRequest::new(header.clone(), trunk.clone()))
        .unwrap();
    let s0 = engine
        .settle_turn(TurnSettlementRequest::new(d0.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    let trunk_cp = s0.checkpoint.unwrap();
    assert_eq!(engine.cache().stats().owned_pages, 4);

    // 2. Two sessions arrive with 128-token prompt extending `trunk`: S1 = Leader, S2 = Follower.
    let mut full = trunk;
    full.extend_from_slice(&make_tokens(500, 64));
    let d1 = engine
        .admit_session(SessionRequest::new(header.clone(), full.clone()))
        .unwrap();
    let d2 = engine
        .admit_session(SessionRequest::new(header, full))
        .unwrap();
    assert!(matches!(
        d1,
        AdmissionDecision::PrefillAsLeader {
            gpu_checkpoint: Some(cp),
            gpu_prefix_tokens: 64,
            ..
        } if cp == trunk_cp
    ));
    assert!(matches!(d2, AdmissionDecision::JoinedPrefillLeader { .. }));

    // 3. S1 aborts -> S2 MUST be promoted to Leader AND pinned to `trunk_cp`!
    let ab = engine.abort_session(d1.session_id(), false).unwrap();
    assert!(matches!(
        ab.failover,
        PrefillFailover::LeaderPromoted { new_leader, .. } if new_leader == d2.session_id()
    ));
    assert_eq!(
        engine.session_checkpoint(d2.session_id()),
        Some(trunk_cp),
        "promoted follower MUST inherit partial GPU trunk checkpoint!"
    );

    // 4. S2 settles -> allocates ONLY 4 delta pages (total 8 owned pages, NOT 12)!
    let s2 = engine
        .settle_turn(TurnSettlementRequest::new(d2.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    let cp2 = s2.checkpoint.unwrap();
    assert_eq!(engine.cache().checkpoint(cp2).unwrap().parent(), Some(trunk_cp));
    assert_eq!(engine.cache().checkpoint(cp2).unwrap().tail_pages().len(), 4);
    assert_eq!(engine.cache().stats().owned_pages, 8);
    let fin = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert!(fin.invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
}

#[test]
fn regression_async_fence_flush_promotion_and_unready_abort_cancel() {
    let id = [0xB3; 32];
    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8]).unwrap();
    let header = ContinuationHeader::new(
        "model-async",
        b"system: async fence",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Session A flushes at future Fence(5): overlapping flush before Fence(5) MUST fail closed!
    let d_a = engine
        .admit_session(SessionRequest::new(header.clone(), make_tokens(1, 96)))
        .unwrap();
    let fl_a = engine
        .flush_checkpoint(d_a.session_id(), 48, RetentionRole::Endpoint, 1_000_000, Some(Fence(5)))
        .unwrap();
    assert!(!fl_a.ready);
    assert_eq!(engine.session_checkpoint(d_a.session_id()), None);
    assert!(
        engine
            .flush_checkpoint(d_a.session_id(), 64, RetentionRole::Endpoint, 1_000_000, Some(Fence(6)))
            .is_err()
    );

    // Reconcile Fence(5) -> Session A's `pinned_checkpoint` automatically advances to `fl_a.checkpoint`!
    let r5 = engine.reconcile_and_settle(Fence(5)).unwrap();
    assert!(r5.invariants_ok);
    assert_eq!(r5.leaked_pages, 0);
    assert_eq!(engine.session_checkpoint(d_a.session_id()), Some(fl_a.checkpoint));
    engine
        .settle_turn(TurnSettlementRequest::new(d_a.session_id()).with_prefill_ns(2_000_000))
        .unwrap();

    // 2. Session B flushes at future Fence(10), then aborts at Fence(5) with discard_branch=true!
    let d_b = engine
        .admit_session(SessionRequest::new(header, make_tokens(500, 96)))
        .unwrap();
    let fl_b = engine
        .flush_checkpoint(d_b.session_id(), 48, RetentionRole::Endpoint, 1_000_000, Some(Fence(10)))
        .unwrap();
    assert!(!fl_b.ready);
    let pages_before_abort = engine.pool().free_page_count();
    let ab = engine.abort_session(d_b.session_id(), true).unwrap();
    assert_eq!(ab.retired_pages, 3);
    assert_eq!(ab.retired_snapshots, 1);
    // Pages stay protected until Fence(10) completes!
    assert_eq!(engine.pool().free_page_count(), pages_before_abort);

    let r10 = engine.reconcile_and_settle(Fence(10)).unwrap();
    assert!(r10.invariants_ok);
    assert_eq!(r10.leaked_pages, 0);
    assert_eq!(r10.reclaimed_pages, 3);
    assert_eq!(r10.reclaimed_snapshots, 1);
    assert_eq!(engine.pool().free_page_count(), pages_before_abort + 3);
}

#[test]
fn knowledge_reconciliation_cas_divergent_branches_and_stale_reaper() {
    let dir = unique_temp_dir("reconcile-cas");
    let id = [0xB4; 32];
    let geom = test_geometry(1, 16, 32, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    let slab_pool = SlabPool::sized(&layout, 1024 * 1024, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, slab_pool, backend.clone(), true).unwrap();
    let disk = DiskStore::open(&dir, id, &geom, 8 * 1024 * 1024, backend, Duration::ZERO).unwrap();
    let comp_store = CompositeStore::new(mem, disk).unwrap();

    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 12])
        .unwrap()
        .with_host_store(Box::new(comp_store));
    let header = ContinuationHeader::new(
        "model-reconcile",
        b"system: branch reconciliation",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Commit trunk continuation and test optimistic CAS + expected_parent_revision!
    let trunk_tokens = make_tokens(1, 32);
    let d0 = engine
        .admit_session(SessionRequest::new(header.clone(), trunk_tokens.clone()))
        .unwrap();
    let s0 = engine
        .settle_turn(
            TurnSettlementRequest::new(d0.session_id())
                .with_continuation_id("trunk")
                .with_prefill_ns(20_000_000)
                .with_preserve_boundary(true),
        )
        .unwrap();
    let trunk_rec = s0.continuation.unwrap();
    let trunk_rev = trunk_rec.revision;

    // CAS with wrong revision fails closed; CAS with matching revision succeeds!
    let cas_new = NewContinuation {
        continuation_id: "trunk".into(),
        parent_continuation_id: None,
        header: header.clone(),
        consumed_tokens: 32,
        prefix_key: trunk_rec.prefix_key,
        checkpoint_id: trunk_rec.checkpoint_id,
        prompt_tokens: Arc::clone(&trunk_rec.prompt_tokens),
        generated_tokens: Arc::new(Vec::new()),
        conditioning: Arc::new(Vec::new()),
        prefix_boundary_tokens: 32,
    };
    assert!(
        engine
            .continuations()
            .compare_and_swap(Some(trunk_rev + 99), cas_new.clone())
            .is_err()
    );
    let updated_trunk = engine
        .continuations()
        .compare_and_swap(Some(trunk_rev), cas_new)
        .unwrap();
    assert!(updated_trunk.revision > trunk_rev);

    // Stale expected_parent_revision fails closed on admission!
    assert!(
        engine
            .admit_session(
                SessionRequest::new(header.clone(), trunk_tokens.clone())
                    .with_parent("trunk")
                    .with_expected_revision(trunk_rev)
            )
            .is_err()
    );

    // 2. Fork 3 competing GpuOnly exploration branches off `trunk` and settle each.
    let mut branch_cps = Vec::new();
    for (name, suffix_start) in [("win", 1000u32), ("lose-1", 2000u32), ("lose-2", 3000u32)] {
        let fork = engine
            .fork_session("trunk", name, PrefixCacheWritePolicy::GpuOnly)
            .unwrap();
        let mut toks = trunk_tokens.clone();
        toks.extend_from_slice(&make_tokens(suffix_start, 32));
        let d = engine
            .admit_session(
                SessionRequest::new(fork.header.clone(), toks)
                    .with_parent(name)
                    .with_role(RetentionRole::Endpoint),
            )
            .unwrap();
        let s = engine
            .settle_turn(
                TurnSettlementRequest::new(d.session_id())
                    .with_role(RetentionRole::Endpoint)
                    .with_prefill_ns(40_000_000)
                    .with_continuation_id(name),
            )
            .unwrap();
        branch_cps.push(s.checkpoint.unwrap());
    }
    assert!(!engine.cache().checkpoint(branch_cps[0]).unwrap().offloadable());

    // 3. Reconcile divergent branches: promote `win`, prune `lose-1` & `lose-2`!
    let l_before = engine.cache().inflation_clock();
    let audit = engine
        .reconcile_divergent_branches("win", &["lose-1", "lose-2"], true, true)
        .unwrap();
    assert_eq!(audit.sequence, 1);
    assert_eq!(audit.winner_checkpoint, Some(branch_cps[0]));
    assert!(audit.promoted_offloadable);
    assert_eq!(audit.pruned_continuations.len(), 2);
    assert_eq!(audit.retired_pages, 4); // 2 pages per loser!
    assert_eq!(audit.retired_snapshots, 2);
    assert_eq!(engine.cache().inflation_clock(), l_before);
    assert!(engine.cache().checkpoint(branch_cps[0]).unwrap().offloadable());
    assert!(engine.cache().checkpoint(branch_cps[0]).unwrap().preserves_boundary());
    assert!(engine.cache().checkpoint(branch_cps[1]).is_err());
    assert!(engine.cache().checkpoint(branch_cps[2]).is_err());
    assert_eq!(engine.continuations().active_children("trunk"), 1);
    assert_eq!(engine.settlement_ledger().len(), 1);

    // 4. Stale session reaper: hung leader reaped -> live heartbeated follower promoted!
    let stale_prompt = make_tokens(9000, 32);
    let hl = engine
        .admit_session(SessionRequest::new(header.clone(), stale_prompt.clone()))
        .unwrap();
    let hf = engine
        .admit_session(SessionRequest::new(header, stale_prompt))
        .unwrap();
    thread::sleep(Duration::from_millis(15));
    // Refresh ONLY the follower's heartbeat so ONLY the hung leader exceeds 10 ms!
    engine.heartbeat(hf.session_id()).unwrap();
    let reaped = engine.reap_expired_sessions(Duration::from_millis(10)).unwrap();
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].session_id, hl.session_id());
    assert!(matches!(
        reaped[0].failover,
        PrefillFailover::LeaderPromoted { new_leader, .. } if new_leader == hf.session_id()
    ));
    engine
        .settle_turn(TurnSettlementRequest::new(hf.session_id()).with_prefill_ns(1_000_000))
        .unwrap();

    let fin = engine.reconcile_and_settle(Fence(5)).unwrap();
    assert!(fin.invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
    assert_eq!(fin.active_sessions, 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn multithreaded_shared_engine_raii_session_lease_panic_and_chaos() {
    let id = [0xB5; 32];
    let shared = KvCacheEngine::new(id, 64, 16, vec![0..0; 24])
        .unwrap()
        .into_shared();
    let header = ContinuationHeader::new(
        "model-chaos",
        b"system: concurrent agents",
        [("temp".to_owned(), 0.0)],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Deliberate panic while holding a Leader `SessionLease`: Drop MUST fail over to follower!
    let panic_prompt = make_tokens(1, 32);
    let leader_lease = shared
        .admit(SessionRequest::new(header.clone(), panic_prompt.clone()))
        .unwrap();
    let follower_lease = shared
        .admit(SessionRequest::new(header.clone(), panic_prompt))
        .unwrap();
    assert!(matches!(
        leader_lease.decision(),
        AdmissionDecision::PrefillAsLeader { .. }
    ));
    assert!(follower_lease.is_waiting());

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _held = leader_lease;
        panic!("simulated agent crash mid-prefill!");
    }));
    assert!(res.is_err());
    // RAII Drop automatically promoted `follower_lease` to Leader!
    assert!(!follower_lease.is_waiting());
    let fsid = follower_lease.session_id();
    follower_lease
        .settle(TurnSettlementRequest::new(fsid).with_prefill_ns(1_000_000))
        .unwrap();

    // 2. 8-thread concurrent agent chaos: shared prompts, flushes, settlements, early drops!
    let mut threads = Vec::new();
    for tid in 0..8u32 {
        let eng = shared.clone();
        let hdr = header.clone();
        threads.push(thread::spawn(move || {
            for iter in 0..25u32 {
                // Deliberately collide across threads on 4 shared prompts to hammer single-flight!
                let bucket = (iter % 4) * 1000 + 100;
                let prompt = make_tokens(bucket, 32);
                let Ok(lease) = eng.admit(SessionRequest::new(hdr.clone(), prompt)) else {
                    continue;
                };
                if (tid + iter) % 5 == 0 {
                    // Simulate early `?` drop without settle -> RAII Drop cleans up!
                    drop(lease);
                    continue;
                }
                if !lease.is_waiting() {
                    let sid = lease.session_id();
                    let _ = lease.settle(
                        TurnSettlementRequest::new(sid)
                            .with_prefill_ns(500_000)
                            .with_role(RetentionRole::Endpoint),
                    );
                } else {
                    // Follower cleanly exits or aborts without hanging.
                    drop(lease);
                }
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }

    let fin = shared.reconcile_and_settle(Fence(100)).unwrap();
    assert!(fin.invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
    assert_eq!(fin.active_sessions, 0);
    assert_eq!(fin.active_prefill_flights, 0);
}

// ============================================================================
// 8. Red-Team Ceiling-Breakers: Shared-Trunk Coalescing, Condvar Wait, O(L/64)
//    GPU Bucket Lookup Parity, & Bounds/DoS Hardening
// ============================================================================

#[test]
fn shared_trunk_coalescing_8_diverging_subagents_condvar_wakeup_and_failover() {
    let id = [0xC1; 32];
    // Capacity for 16 trunk pages + 8 * 4 suffix pages = 48 pages -> give 80 pages & 24 snapshots.
    let shared = KvCacheEngine::new(id, 80, 16, vec![0..0; 24])
        .unwrap()
        .into_shared();
    let header = ContinuationHeader::new(
        "swarm-model",
        b"system: huge shared codebase context",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );
    let cold_trunk = make_tokens(1, 256); // 16 pages shared by ALL 8 diverging subagents!

    // 1. Subagent 0 arrives first and declares `shared_prefix_tokens = 256`.
    let mut prompt0 = cold_trunk.clone();
    prompt0.extend_from_slice(&make_tokens(10_000, 64));
    let leader_lease = shared
        .admit(
            SessionRequest::new(header.clone(), prompt0)
                .with_shared_prefix_tokens(256),
        )
        .unwrap();
    assert!(matches!(
        leader_lease.decision(),
        AdmissionDecision::PrefillAsLeader { .. }
    ));

    // 2. Spawn 7 diverging sibling agent threads with DIFFERENT suffixes (WITHOUT even needing
    //    to declare `shared_prefix_tokens` — 256 is 64-token aligned so auto-discovery catches them!).
    //    Each sibling sleeps at ZERO CPU cost on `wait_until_ready`!
    let mut handles = Vec::new();
    let joined_count = Arc::new(AtomicUsize::new(0));
    for i in 1..8u32 {
        let eng = shared.clone();
        let hdr = header.clone();
        let mut prompt = cold_trunk.clone();
        prompt.extend_from_slice(&make_tokens(10_000 + i * 1000, 64));
        let jc = joined_count.clone();
        handles.push(thread::spawn(move || {
            let lease = eng.admit(SessionRequest::new(hdr, prompt)).unwrap();
            assert!(
                matches!(
                    lease.decision(),
                    AdmissionDecision::JoinedTrunkLeader {
                        trunk_tokens: 256,
                        ..
                    }
                ),
                "sibling {i} MUST coalesce onto cold 256-token trunk instead of recomputing!"
            );
            jc.fetch_add(1, Ordering::SeqCst);
            let outcome = lease.wait_until_ready(Duration::from_secs(5)).unwrap();
            let trunk_cp = match outcome {
                WaitOutcome::Ready {
                    checkpoint: Some(cp),
                } => cp,
                other => panic!("sibling {i} expected Ready(Some(trunk_cp)), got {other:?}"),
            };
            // Each sibling settles ONLY its own 64-token (4-page) delta off `trunk_cp`!
            let sid = lease.session_id();
            let settled = lease
                .settle(TurnSettlementRequest::new(sid).with_prefill_ns(1_000_000))
                .unwrap();
            (trunk_cp, settled.checkpoint.unwrap())
        }));
    }

    // Wait until all 7 siblings have joined the trunk flight and are parked on the Condvar.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while joined_count.load(Ordering::SeqCst) < 7 && std::time::Instant::now() < deadline {
        thread::yield_now();
    }
    assert_eq!(joined_count.load(Ordering::SeqCst), 7);

    // Leader flushes the 256-token trunk -> wakes ALL 7 siblings immediately!
    let fl = leader_lease
        .flush(256, RetentionRole::Anchor, 20_000_000, None)
        .unwrap();
    assert_eq!(fl.awakened_followers.len(), 7);
    let trunk_cp = fl.checkpoint;

    // Leader finishes its own 64-token suffix.
    let lsid = leader_lease.session_id();
    let l_settled = leader_lease
        .settle(TurnSettlementRequest::new(lsid).with_prefill_ns(1_000_000))
        .unwrap();
    assert_eq!(
        shared.with_engine(|e| e.cache().checkpoint(l_settled.checkpoint.unwrap()).unwrap().parent()),
        Some(trunk_cp)
    );

    for h in handles {
        let (seen_trunk, leaf_cp) = h.join().unwrap();
        assert_eq!(seen_trunk, trunk_cp);
        shared.with_engine(|e| {
            let node = e.cache().checkpoint(leaf_cp).unwrap();
            assert_eq!(node.parent(), Some(trunk_cp));
            assert_eq!(node.tail_pages().len(), 4);
        });
    }

    let tel = shared.telemetry();
    assert_eq!(tel.trunk_dedup_hits, 7);
    assert_eq!(tel.tokens_saved_dedup, 7 * 256);
    // Exact page conservation: 16 trunk pages + 8 * 4 suffix pages = 48 pages (NOT 8 * 20 = 160!).
    assert_eq!(tel.gpu_cache.owned_pages, 48);

    // 3. Trunk leader panic/drop failover via Condvar `wait_until_ready`:
    let trunk2 = make_tokens(50_000, 128);
    let mut pa = trunk2.clone();
    pa.extend_from_slice(&make_tokens(60_000, 32));
    let mut pb = trunk2;
    pb.extend_from_slice(&make_tokens(70_000, 32));

    let la = shared
        .admit(SessionRequest::new(header.clone(), pa).with_shared_prefix_tokens(128))
        .unwrap();
    let lb = shared.admit(SessionRequest::new(header, pb)).unwrap();
    assert!(matches!(
        lb.decision(),
        AdmissionDecision::JoinedTrunkLeader {
            trunk_tokens: 128,
            ..
        }
    ));

    let waiter = thread::spawn(move || {
        let outcome = lb.wait_until_ready(Duration::from_secs(5)).unwrap();
        assert!(
            matches!(
                outcome,
                WaitOutcome::PromotedToLeader {
                    trunk_tokens: Some(128),
                    ..
                }
            ),
            "expected PromotedToLeader(trunk=128), got {outcome:?}"
        );
        let sid = lb.session_id();
        lb.settle(TurnSettlementRequest::new(sid).with_prefill_ns(2_000_000))
            .unwrap();
    });
    // Drop trunk leader `la` -> wakes `lb` immediately with PromotedToLeader!
    thread::sleep(Duration::from_millis(5));
    drop(la);
    waiter.join().unwrap();

    let fin = shared.reconcile_and_settle(Fence(10)).unwrap();
    assert!(fin.invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
    assert_eq!(fin.active_sessions, 0);
}

#[test]
fn red_team_gpu_bucket_lookup_parity_against_linear_scan_and_scale() {
    let id = [0xC2; 32];
    let mut cache = PrefixCheckpointCache::new(id, 4096, 512, 16).unwrap();
    let mut next_page = 0u32;
    let mut next_snap = 0u32;
    let mut histories: Vec<PrefixHistory> = Vec::new();

    // Publish 240 checkpoints across 30 diverging trees, including sub-block (16, 32, 48),
    // aligned (64, 128, 192), unaligned (80, 144), pending, and compacted checkpoints!
    for tree in 0..30u32 {
        let mut h = PrefixHistory::new(id);
        let mut parent = None;
        for depth in 0..8u32 {
            let chunk = make_tokens(tree * 10_000 + depth * 100, 16);
            h.append(&chunk, &[]).unwrap();
            let consumed = h.token_count();
            let ready_after = if depth == 7 && tree % 3 == 0 {
                Fence(99) // keep some unready!
            } else {
                Fence(0)
            };
            let res = cache
                .publish(
                    &h,
                    &Publication {
                        parent,
                        consumed_tokens: consumed,
                        tail_pages: vec![PageId(next_page)],
                        snapshot: StateSnapshot {
                            id: SnapshotId(next_snap),
                            consumed_tokens: consumed,
                        },
                        ready_after,
                    },
                )
                .unwrap();
            next_page += 1;
            next_snap += 1;
            if ready_after == Fence(0) {
                parent = Some(res.id());
            }
        }
        histories.push(h);
    }
    // Compact a handful of interior nodes so buckets experience removals too.
    let _ = cache.evict(EvictionTarget {
        pages: 0,
        snapshots: 20,
    });
    cache.verify_invariants().unwrap();

    // Compare O(L/64) bucket lookup against brute-force linear scan across 120 query histories!
    for (idx, full_h) in histories.iter().enumerate() {
        for probe_len in [16usize, 48, 64, 80, 112, 128] {
            let mut q = PrefixHistory::new(id);
            let mut toks = full_h.tokens()[..probe_len].to_vec();
            if idx % 2 == 1 {
                toks.extend_from_slice(&make_tokens(999_000 + idx as u32, 19));
            }
            q.append(&toks, &[]).unwrap();
            let fast = cache.lookup(&q).unwrap();
            let expected = cache
                .checkpoints()
                .filter(|n| n.ready() && q.key_at(n.prefix().consumed_tokens) == Some(n.prefix()))
                .max_by_key(|n| n.prefix().consumed_tokens)
                .map(|n| (n.id(), n.prefix().consumed_tokens));
            assert_eq!(
                fast.checkpoint.map(|id| (id, fast.consumed_tokens)),
                expected,
                "O(L/64) bucket lookup disagreed with linear scan on tree {idx} len {probe_len}!"
            );
        }
    }
}

#[test]
fn red_team_bounds_dos_and_malformed_input_hardening() {
    // 1. InMemoryKvBackend MUST return Err (never panic!) on out-of-bounds rank, page, or slot.
    let geom = test_geometry(1, 64, 4, KvCompression::Off);
    let backend = InMemoryKvBackend::new(&geom).unwrap();
    let mut buf = vec![0u8; 4096];
    assert!(backend.copy_page_out(99, PageId(0), &mut buf).is_err());
    assert!(backend.copy_page_out(0, PageId(99), &mut buf).is_err());
    assert!(backend.copy_page_in(0, PageId(99), &buf).is_err());
    assert!(backend.copy_row_out(0, StateSlotId(999), &mut buf).is_err());
    assert!(backend.copy_row_in(0, StateSlotId(999), &buf).is_err());

    // 2. Rate MUST sanitize NaN, Infinity, negative, and zero seeds cleanly!
    for bad in [0.0, -10.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut r = Rate::new(bad);
        assert!(r.get().is_finite() && r.get() > 0.0);
        r.observe(1024, Duration::ZERO);
        assert!(r.get().is_finite() && r.get() > 0.0);
    }

    // 3. Corrupt `.ckpt` file with extra trailing bytes in row segment MUST be rejected BEFORE OOM!
    let dir = unique_temp_dir("redteam-row-dos");
    let id = [0xC3; 32];
    let mut disk = DiskStore::open(
        &dir,
        id,
        &geom,
        16 * 1024 * 1024,
        Arc::new(backend),
        Duration::ZERO,
    )
    .unwrap();
    let mut h = PrefixHistory::new(id);
    h.append(&make_tokens(1, 64), &[]).unwrap();
    let k = h.key_at(64).unwrap();
    disk.store(&PublishedCheckpoint {
        capture_role: RetentionRole::Endpoint,
        id: CheckpointId(1),
        key: k,
        ancestors: Vec::new(),
        bucket: h.bucket_at(64).unwrap(),
        chain_pages: vec![PageId(0)],
        tail_pages: 1,
        slot: StateSlotId(0),
        prefill_saved_ns: 10_000_000,
    })
    .unwrap();
    let rec = disk.index().node(&k).unwrap().location.clone();
    {
        let mut f = OpenOptions::new().append(true).open(&rec.path).unwrap();
        f.write_all(&[0u8; 512]).unwrap();
        f.sync_data().unwrap();
    }
    let err = read_raw_pages_range(&rec.path, &rec.header, 0, 1, true).unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)));
    disk.close().unwrap();
    let _ = fs::remove_dir_all(&dir);

    // 4. FlightDissolved (Leader aborts when only a NoStore follower remains) MUST still
    //    re-pin the follower's partial GPU trunk checkpoint!
    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8]).unwrap();
    let hdr_default = ContinuationHeader::new(
        "m",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );
    let hdr_nostore = ContinuationHeader::new(
        "m",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::NoStore,
    );
    let trunk = make_tokens(1, 32);
    let d0 = engine
        .admit_session(SessionRequest::new(hdr_default.clone(), trunk.clone()))
        .unwrap();
    let trunk_cp = engine
        .settle_turn(TurnSettlementRequest::new(d0.session_id()))
        .unwrap()
        .checkpoint
        .unwrap();

    let mut full = trunk;
    full.extend_from_slice(&make_tokens(100, 32));
    let dl = engine
        .admit_session(SessionRequest::new(hdr_default, full.clone()))
        .unwrap();
    let df = engine
        .admit_session(SessionRequest::new(hdr_nostore, full))
        .unwrap();
    assert!(matches!(df, AdmissionDecision::JoinedPrefillLeader { .. }));

    let ab = engine.abort_session(dl.session_id(), false).unwrap();
    assert!(matches!(ab.failover, PrefillFailover::FlightDissolved { .. }));
    assert_eq!(
        engine.session_checkpoint(df.session_id()),
        Some(trunk_cp),
        "FlightDissolved MUST re-pin partial GPU trunk for released NoStore follower!"
    );
    engine.abort_session(df.session_id(), false).unwrap();

    let tel = engine.telemetry();
    assert!(tel.gpu_partial_hits >= 1);
    assert!(tel.tokens_saved_gpu >= 32);
    let fin = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert!(fin.invariants_ok);
    assert!(fin.host_invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
}

// ============================================================================
// 10. Pass 5 Deep-Ceiling Hardening: Multi-Stage Single-Flight, Compaction
//     Forwarding + Multi-Tier Finality, Durable Continuations, Multi-Hop LCA,
//     & Adversarial Malformed rANS Defense
// ============================================================================

#[test]
fn hierarchical_multi_stage_single_flight_trunk_and_suffix_dedup() {
    let id = [0xD1; 32];
    // 64 pages * 16 tok/page = 1024 tokens capacity.
    // Prompt structure: [256-tok Trunk (16 pages)] + [128-tok Suffix (8 pages)] = 384 tokens (24 pages).
    let shared = KvCacheEngine::new(id, 64, 16, vec![0..0; 16])
        .unwrap()
        .into_shared();
    let header = ContinuationHeader::new(
        "hierarchical-agent",
        b"system: shared 256-tok trunk across diverging agent teams",
        [("temperature".to_owned(), 0.0)],
        Some("team-hier".into()),
        PrefixCacheWritePolicy::Default,
    );

    let trunk = make_tokens(1_000, 256);
    let mut prompt_a = trunk.clone();
    prompt_a.extend_from_slice(&make_tokens(10_000, 128));
    let mut prompt_b = trunk;
    prompt_b.extend_from_slice(&make_tokens(20_000, 128));

    // T1 arrives first on cold cache: leads BOTH Trunk=256 and Trunk+TaskA=384.
    let lease_a1 = shared
        .admit(SessionRequest::new(header.clone(), prompt_a.clone()).with_shared_prefix_tokens(256))
        .unwrap();
    assert!(matches!(
        lease_a1.decision(),
        AdmissionDecision::PrefillAsLeader {
            gpu_prefix_tokens: 0,
            ..
        }
    ));

    let waiting_count = Arc::new(AtomicUsize::new(0));
    let task_b_leaders = Arc::new(AtomicUsize::new(0));
    let task_b_followers = Arc::new(AtomicUsize::new(0));

    // T2: identical to T1 (Trunk+TaskA) -> joins T1's exact flight.
    let s_a2 = shared.clone();
    let h_a2 = header.clone();
    let p_a2 = prompt_a;
    let w_a2 = waiting_count.clone();
    let handle_a2 = thread::spawn(move || {
        let lease = s_a2.admit(SessionRequest::new(h_a2, p_a2)).unwrap();
        assert!(matches!(
            lease.decision(),
            AdmissionDecision::JoinedPrefillLeader { .. }
        ));
        w_a2.fetch_add(1, Ordering::SeqCst);
        let claimed = lease.wait_until_claimed(Duration::from_secs(5)).unwrap().unwrap();
        match claimed {
            PostWaitDecision::ReadyExact {
                checkpoint,
                consumed_tokens,
            } => {
                assert_eq!(consumed_tokens, 384);
                let sid = lease.session_id();
                lease
                    .settle(TurnSettlementRequest::new(sid).with_prefill_ns(100_000))
                    .unwrap();
                checkpoint
            }
            other => panic!("expected T2 ReadyExact at 384, got {other:?}"),
        }
    });

    // T3 and T4: BOTH have [Trunk + TaskB]! Both join T1's trunk flight at 256,
    // and upon wakeup `wait_until_claimed` MUST elect EXACTLY ONE TaskB suffix leader
    // while putting the other TaskB sibling back to sleep until TaskB settles!
    let mut b_handles = Vec::new();
    for _ in 0..2 {
        let s_b = shared.clone();
        let h_b = header.clone();
        let p_b = prompt_b.clone();
        let w_b = waiting_count.clone();
        let leaders = task_b_leaders.clone();
        let followers = task_b_followers.clone();
        b_handles.push(thread::spawn(move || {
            let lease = s_b
                .admit(SessionRequest::new(h_b, p_b).with_shared_prefix_tokens(256))
                .unwrap();
            assert!(matches!(
                lease.decision(),
                AdmissionDecision::JoinedTrunkLeader {
                    trunk_tokens: 256,
                    ..
                }
            ));
            w_b.fetch_add(1, Ordering::SeqCst);
            let claimed = lease.wait_until_claimed(Duration::from_secs(5)).unwrap().unwrap();
            match claimed {
                PostWaitDecision::ExecuteAsLeader {
                    checkpoint,
                    consumed_tokens,
                    ..
                } => {
                    assert!(checkpoint.is_some());
                    assert_eq!(consumed_tokens, 256);
                    leaders.fetch_add(1, Ordering::SeqCst);
                    // Sleep briefly so the sibling definitely enters the 2nd-stage barrier while we lead!
                    thread::sleep(Duration::from_millis(15));
                    let sid = lease.session_id();
                    let settled = lease
                        .settle(TurnSettlementRequest::new(sid).with_prefill_ns(2_000_000))
                        .unwrap();
                    settled.checkpoint.unwrap()
                }
                PostWaitDecision::ReadyExact {
                    checkpoint,
                    consumed_tokens,
                } => {
                    assert_eq!(consumed_tokens, 384);
                    followers.fetch_add(1, Ordering::SeqCst);
                    let sid = lease.session_id();
                    let settled = lease
                        .settle(TurnSettlementRequest::new(sid).with_prefill_ns(100_000))
                        .unwrap();
                    assert_eq!(settled.checkpoint, Some(checkpoint));
                    checkpoint
                }
                other => panic!("unexpected PostWaitDecision for TaskB worker: {other:?}"),
            }
        }));
    }

    // Wait until T2, T3, T4 have all joined their respective Stage 3a / Stage 3b flights.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while waiting_count.load(Ordering::SeqCst) < 3 && std::time::Instant::now() < deadline {
        thread::yield_now();
    }
    assert_eq!(waiting_count.load(Ordering::SeqCst), 3);

    // T1 flushes Trunk=256 -> wakes T3 & T4 simultaneously!
    let fl = lease_a1
        .flush(256, RetentionRole::Anchor, 10_000_000, None)
        .unwrap();
    let trunk_cp = fl.checkpoint;
    assert_eq!(fl.awakened_followers.len(), 2);

    // T1 finishes TaskA=384 -> wakes T2!
    let sid_a1 = lease_a1.session_id();
    let settled_a1 = lease_a1
        .settle(TurnSettlementRequest::new(sid_a1).with_prefill_ns(2_000_000))
        .unwrap();
    let cp_a = settled_a1.checkpoint.unwrap();

    let cp_a2 = handle_a2.join().unwrap();
    assert_eq!(cp_a2, cp_a);

    let b_cps: Vec<CheckpointId> = b_handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(b_cps[0], b_cps[1]);
    assert_ne!(b_cps[0], cp_a);

    // ZERO duplicate trunk work AND ZERO duplicate TaskB suffix work!
    assert_eq!(task_b_leaders.load(Ordering::SeqCst), 1);
    assert_eq!(task_b_followers.load(Ordering::SeqCst), 1);

    shared.with_engine(|e| {
        assert_eq!(e.cache().checkpoint(cp_a).unwrap().parent(), Some(trunk_cp));
        assert_eq!(e.cache().checkpoint(b_cps[0]).unwrap().parent(), Some(trunk_cp));
    });

    let tel = shared.telemetry();
    // Exact page conservation: 16 (trunk) + 8 (Task A) + 8 (Task B) = 32 pages!
    assert_eq!(tel.gpu_cache.owned_pages, 32);
    assert!(tel.prefill_dedup_hits >= 4); // T2 exact + T3 trunk + T4 trunk + TaskB suffix follower!
    assert_eq!(tel.trunk_dedup_hits, 2);

    let fin = shared.reconcile_and_settle(Fence(10)).unwrap();
    assert!(fin.invariants_ok);
    assert!(fin.host_invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
    assert_eq!(fin.active_sessions, 0);
}

#[test]
fn full_stack_compaction_forwarding_and_multi_tier_finality_audit() {
    let dir = unique_temp_dir("pass5-compaction-fwd");
    let id = [0xD2; 32];
    let geom = test_geometry(1, 64, 32, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());

    for p in 0..16u32 {
        backend.write_page(0, PageId(p), &vec![0x40 + p as u8; 4096]);
    }
    for s in 0..16u32 {
        backend.write_row(0, StateSlotId(s), &vec![0xB0 + s as u8; 4096]);
    }

    let slab = SlabPool::sized(&layout, 32 * 4096, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, slab, backend.clone(), true).unwrap();
    let disk = DiskStore::open(&dir, id, &geom, 8 * 1024 * 1024, backend.clone(), Duration::ZERO)
        .unwrap();
    let composite = CompositeStore::new(mem, disk).unwrap();

    // Tight GPU snapshot capacity = 2 so settling a 3rd linear checkpoint forces GPU
    // single-child compaction of C1 -> C2, which MUST automatically forward `on_compacted(C2, C1)`!
    let mut engine = KvCacheEngine::new(id, 16, 64, vec![0..0; 2])
        .unwrap()
        .with_host_store(Box::new(composite));
    let header = ContinuationHeader::new(
        "compaction-model",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Settle C1 (64 tok) with tiny prefill_ns = 1 -> unprofitable -> stays dram_only in CompositeStore!
    let t1 = make_tokens(1, 64);
    let d1 = engine
        .admit_session(SessionRequest::new(header.clone(), t1.clone()))
        .unwrap();
    let s1 = engine
        .settle_turn(
            TurnSettlementRequest::new(d1.session_id())
                .with_role(RetentionRole::Endpoint)
                .with_prefill_ns(1),
        )
        .unwrap();
    assert_eq!(s1.offload_outcome, Some(StoreOutcome::Queued));
    let fin1 = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert!(fin1.invariants_ok && fin1.host_invariants_ok);
    let st1 = engine.telemetry().host_store.unwrap();
    assert_eq!(st1.dram_only_records, 1);
    assert_eq!(st1.disk_records, 0);

    // 2. Settle C2 (128 tok, child of C1) with tiny prefill_ns = 1 -> occupies the 2nd snapshot!
    let mut t2 = t1.clone();
    t2.extend_from_slice(&make_tokens(200, 64));
    let d2 = engine
        .admit_session(SessionRequest::new(header.clone(), t2.clone()))
        .unwrap();
    let s2 = engine
        .settle_turn(
            TurnSettlementRequest::new(d2.session_id())
                .with_role(RetentionRole::Endpoint)
                .with_prefill_ns(1),
        )
        .unwrap();
    assert_eq!(s2.offload_outcome, Some(StoreOutcome::Queued));
    let fin2 = engine.reconcile_and_settle(Fence(2)).unwrap();
    assert!(fin2.invariants_ok && fin2.host_invariants_ok);
    assert_eq!(engine.telemetry().host_store.unwrap().disk_records, 0);

    // 3. Settle C3 (192 tok, child of C2) -> GPU snapshot pool is FULL (2/2), so publishing C3
    //    MUST compact interior C1 into its sole surviving heir C2 AND automatically forward
    //    `on_compacted(C2, C1)` to CompositeStore!
    let mut t3 = t2;
    t3.extend_from_slice(&make_tokens(400, 64));
    let d3 = engine
        .admit_session(SessionRequest::new(header, t3))
        .unwrap();
    let _s3 = engine
        .settle_turn(
            TurnSettlementRequest::new(d3.session_id())
                .with_role(RetentionRole::Endpoint)
                .with_prefill_ns(1),
        )
        .unwrap();

    let fin3 = engine.reconcile_and_settle(Fence(3)).unwrap();
    assert!(fin3.invariants_ok);
    assert!(fin3.host_invariants_ok);
    assert_eq!(fin3.leaked_pages, 0);
    let tel3 = engine.telemetry();
    assert!(
        tel3.compactions_forwarded >= 1,
        "expected GPU linear compaction to forward automatically to HostStore!"
    );
    // Linear compaction must NOT have falsely promoted dram_only C1 to disk!
    assert_eq!(tel3.host_store.unwrap().disk_records, 0);

    // 4. Directly verify CompositeStore self-parent pinning under tight disk budget AND
    //    post-order cascade invalidation of non-durable descendants when disk evicts an ancestor!
    let dir2 = unique_temp_dir("pass5-composite-pin");
    let slab2 = SlabPool::sized(&layout, 16 * 4096, 0).unwrap();
    let mem2 = MemoryStore::new(id, &geom, slab2, backend.clone(), true).unwrap();
    // Disk fits ~2 records (~28 KiB): enough for parent + child, NOT 3 records!
    let disk2 = DiskStore::open(&dir2, id, &geom, 28 * 1024, backend, Duration::ZERO).unwrap();
    let mut comp2 = CompositeStore::new(mem2, disk2).unwrap();

    let mut h_p = PrefixHistory::new(id);
    h_p.append(&make_tokens(1000, 64), &[]).unwrap();
    let k_p = h_p.key_at(64).unwrap();
    comp2
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Anchor,
            id: CheckpointId(10),
            key: k_p,
            ancestors: Vec::new(),
            bucket: h_p.bucket_at(64).unwrap(),
            chain_pages: vec![PageId(0)],
            tail_pages: 1,
            slot: StateSlotId(0),
            prefill_saved_ns: 100_000_000,
        })
        .unwrap();
    comp2.verify_invariants().unwrap();

    // Add a dram_only child under k_p, then store two unrelated profitable records to force
    // disk eviction of k_p -> must post-order cascade-drop the dram_only child cleanly!
    let mut h_dc = h_p.clone();
    h_dc.append(&make_tokens(1100, 64), &[]).unwrap();
    let k_dc = h_dc.key_at(128).unwrap();
    comp2
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Endpoint,
            id: CheckpointId(11),
            key: k_dc,
            ancestors: vec![k_p],
            bucket: h_dc.bucket_at(128).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 1,
            slot: StateSlotId(1),
            prefill_saved_ns: 1, // dram_only!
        })
        .unwrap();
    comp2.verify_invariants().unwrap();

    for idx in 0..2u32 {
        let mut hu = PrefixHistory::new(id);
        hu.append(&make_tokens(2000 + idx * 500, 128), &[]).unwrap();
        let ku = hu.key_at(128).unwrap();
        comp2
            .store(&PublishedCheckpoint {
                capture_role: RetentionRole::Endpoint,
                id: CheckpointId(20 + idx as u64),
                key: ku,
                ancestors: Vec::new(),
                bucket: hu.bucket_at(128).unwrap(),
                chain_pages: vec![PageId(2 + idx * 2), PageId(3 + idx * 2)],
                tail_pages: 2,
                slot: StateSlotId(2 + idx),
                prefill_saved_ns: 100_000_000,
            })
            .unwrap();
        comp2.verify_invariants().unwrap();
    }
    comp2.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn continuation_snapshot_persistence_restart_recovery_and_corrupt_tamper() {
    let dir = unique_temp_dir("pass5-cont-persist");
    let snap_path = dir.join("continuations.h3snap");
    let id = [0xD3; 32];
    let geom = test_geometry(1, 16, 32, KvCompression::Off);
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());

    for p in 0..16u32 {
        backend.write_page(0, PageId(p), &vec![0x50 + p as u8; 4096]);
    }
    for s in 0..16u32 {
        backend.write_row(0, StateSlotId(s), &vec![0xE0 + s as u8; 4096]);
    }

    let header = ContinuationHeader::new(
        "persist-agent",
        b"system: durable multi-turn state",
        [("temperature".to_owned(), -0.0_f32), ("top_p".to_owned(), 0.9)],
        Some("tenant-durable".into()),
        PrefixCacheWritePolicy::Default,
    );
    let cond = vec![ConditioningEvent {
        position: 8,
        identity: [0xAB; 32],
    }];

    // --- Process 1: settle trunk + 2 child branches to DiskStore & save continuation snapshot ---
    let trunk_toks = make_tokens(1, 32);
    let mut branch_a_toks = trunk_toks.clone();
    branch_a_toks.extend_from_slice(&make_tokens(100, 32));
    let mut branch_b_toks = trunk_toks.clone();
    branch_b_toks.extend_from_slice(&make_tokens(200, 32));
    {
        let disk = DiskStore::open(
            &dir,
            id,
            &geom,
            16 * 1024 * 1024,
            backend.clone(),
            Duration::ZERO,
        )
        .unwrap();
        let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
            .unwrap()
            .with_host_store(Box::new(disk));

        let d0 = engine
            .admit_session(
                SessionRequest::new(header.clone(), trunk_toks.clone())
                    .with_conditioning(cond.clone()),
            )
            .unwrap();
        engine
            .settle_turn(
                TurnSettlementRequest::new(d0.session_id())
                    .with_prefill_ns(50_000_000)
                    .with_continuation_id("trunk"),
            )
            .unwrap();

        let da = engine
            .admit_session(
                SessionRequest::new(header.clone(), branch_a_toks.clone())
                    .with_parent("trunk")
                    .with_conditioning(cond.clone()),
            )
            .unwrap();
        engine
            .settle_turn(
                TurnSettlementRequest::new(da.session_id())
                    .with_prefill_ns(50_000_000)
                    .with_continuation_id("branch-a"),
            )
            .unwrap();

        let db = engine
            .admit_session(
                SessionRequest::new(header.clone(), branch_b_toks.clone())
                    .with_parent("trunk")
                    .with_conditioning(cond.clone()),
            )
            .unwrap();
        engine
            .settle_turn(
                TurnSettlementRequest::new(db.session_id())
                    .with_prefill_ns(50_000_000)
                    .with_continuation_id("branch-b"),
            )
            .unwrap();

        let fin = engine.reconcile_and_settle(Fence(1)).unwrap();
        assert!(fin.invariants_ok && fin.host_invariants_ok);
        assert_eq!(fin.settled_host_stores, 3);

        let saved = engine.save_continuations(&snap_path).unwrap();
        assert_eq!(saved, 3);
        engine.host_store_mut().unwrap().close().unwrap();
    }

    // --- Adversarial tamper & cycle checks ---
    {
        let raw = fs::read(&snap_path).unwrap();
        let fresh_store = ContinuationStore::default();

        // 1. Bit flip in payload -> Checksum(Stored)
        let mut flipped = raw.clone();
        let mid = flipped.len() / 2;
        flipped[mid] ^= 0x01;
        let bad1 = dir.join("bad_payload.h3snap");
        fs::write(&bad1, &flipped).unwrap();
        assert!(matches!(
            fresh_store.load_snapshot(&bad1),
            Err(Error::Checksum(ChecksumDomain::Stored))
        ));

        // 2. Bit flip in magic header -> Checksum(Stored)
        let mut bad_hdr = raw.clone();
        bad_hdr[0] ^= 0x80;
        let bad2 = dir.join("bad_hdr.h3snap");
        fs::write(&bad2, &bad_hdr).unwrap();
        assert!(matches!(
            fresh_store.load_snapshot(&bad2),
            Err(Error::Checksum(ChecksumDomain::Stored))
        ));

        // 3. Truncated snapshot -> Checksum(Stored)
        let bad3 = dir.join("bad_trunc.h3snap");
        fs::write(&bad3, &raw[..12]).unwrap();
        assert!(matches!(
            fresh_store.load_snapshot(&bad3),
            Err(Error::Checksum(ChecksumDomain::Stored))
        ));
        assert!(fresh_store.is_empty());

        // 4. Multi-hop cycle rejection (`A -> B -> A`)!
        let pk = PrefixKey {
            consumed_tokens: 4,
            digest: [1; 16],
        };
        fresh_store
            .put(NewContinuation {
                continuation_id: "node-a".into(),
                parent_continuation_id: None,
                header: header.clone(),
                consumed_tokens: 4,
                prefix_key: pk,
                checkpoint_id: None,
                prompt_tokens: Arc::new(vec![1, 2, 3, 4]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 4,
            })
            .unwrap();
        fresh_store
            .put(NewContinuation {
                continuation_id: "node-b".into(),
                parent_continuation_id: Some("node-a".into()),
                header: header.clone(),
                consumed_tokens: 4,
                prefix_key: pk,
                checkpoint_id: None,
                prompt_tokens: Arc::new(vec![1, 2, 3, 4]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 4,
            })
            .unwrap();
        let cycle_err = fresh_store
            .put(NewContinuation {
                continuation_id: "node-a".into(),
                parent_continuation_id: Some("node-b".into()),
                header: header.clone(),
                consumed_tokens: 4,
                prefix_key: pk,
                checkpoint_id: None,
                prompt_tokens: Arc::new(vec![1, 2, 3, 4]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 4,
            })
            .unwrap_err();
        assert!(matches!(cycle_err, Error::InvalidInput(_)));
    }

    // --- Process 2 (Cold Restart): reopen DiskStore + load continuation snapshot ---
    {
        let disk2 = DiskStore::open(
            &dir,
            id,
            &geom,
            16 * 1024 * 1024,
            backend,
            Duration::ZERO,
        )
        .unwrap();
        let mut engine2 = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
            .unwrap()
            .with_host_store(Box::new(disk2));
        let loaded = engine2.load_continuations(&snap_path).unwrap();
        assert_eq!(loaded, 3);
        assert_eq!(engine2.continuations().active_children("trunk"), 2);
        assert_eq!(
            engine2
                .continuations()
                .find_common_ancestor("branch-a", "branch-b")
                .unwrap()
                .continuation_id,
            "trunk"
        );
        // Volatile GPU checkpoint_id was safely cleared across restart.
        assert_eq!(
            engine2.continuations().peek("branch-a").unwrap().checkpoint_id,
            None
        );

        // Resume extending "branch-a" -> exact prefix + conditioning check passes AND hits DiskStore!
        let mut turn2_toks = branch_a_toks;
        turn2_toks.extend_from_slice(&make_tokens(500, 16));
        let resumed = engine2
            .admit_session(
                SessionRequest::new(header, turn2_toks)
                    .with_parent("branch-a")
                    .with_conditioning(cond),
            )
            .unwrap();
        assert!(
            matches!(
                resumed,
                AdmissionDecision::StartedInboundRestore {
                    tier: Tier::Disk,
                    ..
                }
            ),
            "expected cold restart continuation resume to hit DiskStore, got {resumed:?}"
        );
        let fin_in = engine2.reconcile_and_settle(Fence(1)).unwrap();
        assert_eq!(fin_in.settled_inbound_ok, 1);
        assert_eq!(fin_in.awakened_inbound_sessions, vec![resumed.session_id()]);
        assert!(fin_in.invariants_ok && fin_in.host_invariants_ok);

        engine2
            .settle_turn(
                TurnSettlementRequest::new(resumed.session_id())
                    .with_prefill_ns(10_000_000)
                    .with_continuation_id("branch-a-turn2"),
            )
            .unwrap();
        let fin_end = engine2.reconcile_and_settle(Fence(2)).unwrap();
        assert!(fin_end.invariants_ok && fin_end.host_invariants_ok);
        assert_eq!(fin_end.leaked_pages, 0);
        engine2.host_store_mut().unwrap().close().unwrap();
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn nested_multi_hop_lca_branch_reconciliation_and_malformed_rans_defense() {
    let id = [0xD4; 32];
    let mut engine = KvCacheEngine::new(id, 64, 16, vec![0..0; 16]).unwrap();
    let hdr_default = ContinuationHeader::new(
        "lca-model",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );
    let hdr_gpu_only = ContinuationHeader::new(
        "lca-model",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::GpuOnly,
    );

    // Build 2-level nested forks:
    //   trunk (64) -> mid_win (128) -> leaf_win (192, GpuOnly)
    //   trunk (64) -> mid_lose (128) -> leaf_lose (192, GpuOnly)
    let trunk = make_tokens(1, 64);
    let d_trunk = engine
        .admit_session(SessionRequest::new(hdr_default, trunk.clone()))
        .unwrap();
    let s_trunk = engine
        .settle_turn(
            TurnSettlementRequest::new(d_trunk.session_id())
                .with_prefill_ns(5_000_000)
                .with_continuation_id("trunk"),
        )
        .unwrap();
    let trunk_cp = s_trunk.checkpoint.unwrap();

    let mut mid_win = trunk.clone();
    mid_win.extend_from_slice(&make_tokens(1_000, 64));
    let d_mw = engine
        .admit_session(
            SessionRequest::new(hdr_gpu_only.clone(), mid_win.clone()).with_parent("trunk"),
        )
        .unwrap();
    engine
        .settle_turn(
            TurnSettlementRequest::new(d_mw.session_id())
                .with_prefill_ns(2_000_000)
                .with_continuation_id("mid-win"),
        )
        .unwrap();

    let mut leaf_win = mid_win;
    leaf_win.extend_from_slice(&make_tokens(2_000, 64));
    let d_lw = engine
        .admit_session(
            SessionRequest::new(hdr_gpu_only.clone(), leaf_win).with_parent("mid-win"),
        )
        .unwrap();
    let s_lw = engine
        .settle_turn(
            TurnSettlementRequest::new(d_lw.session_id())
                .with_prefill_ns(2_000_000)
                .with_continuation_id("leaf-win"),
        )
        .unwrap();
    let leaf_win_cp = s_lw.checkpoint.unwrap();
    assert!(!engine.cache().checkpoint(leaf_win_cp).unwrap().offloadable());

    let mut mid_lose = trunk;
    mid_lose.extend_from_slice(&make_tokens(3_000, 64));
    let d_ml = engine
        .admit_session(
            SessionRequest::new(hdr_gpu_only.clone(), mid_lose.clone()).with_parent("trunk"),
        )
        .unwrap();
    engine
        .settle_turn(
            TurnSettlementRequest::new(d_ml.session_id())
                .with_prefill_ns(2_000_000)
                .with_continuation_id("mid-lose"),
        )
        .unwrap();

    let mut leaf_lose = mid_lose;
    leaf_lose.extend_from_slice(&make_tokens(4_000, 64));
    let d_ll = engine
        .admit_session(SessionRequest::new(hdr_gpu_only, leaf_lose).with_parent("mid-lose"))
        .unwrap();
    engine
        .settle_turn(
            TurnSettlementRequest::new(d_ll.session_id())
                .with_prefill_ns(2_000_000)
                .with_continuation_id("leaf-lose"),
        )
        .unwrap();

    // Verify exact multi-hop LCA and children_of queries!
    assert_eq!(
        engine
            .continuations()
            .find_common_ancestor("leaf-win", "leaf-lose")
            .unwrap()
            .continuation_id,
        "trunk"
    );
    let trunk_kids: Vec<String> = engine
        .continuations()
        .children_of("trunk")
        .into_iter()
        .map(|r| r.continuation_id.clone())
        .collect();
    assert_eq!(trunk_kids, vec!["mid-lose".to_owned(), "mid-win".to_owned()]);

    // Pass parent `mid-lose` BEFORE child `leaf-lose` -> MUST sort bottom-up and prune BOTH!
    let audit = engine
        .reconcile_divergent_branches("leaf-win", &["mid-lose", "leaf-lose"], true, true)
        .unwrap();
    assert!(audit.promoted_offloadable);
    assert_eq!(audit.pruned_continuations, vec!["leaf-lose", "mid-lose"]);
    assert_eq!(audit.retired_snapshots, 2);
    assert_eq!(audit.retired_pages, 8);

    // Winner lineage & shared trunk survive intact; losing subtree completely gone!
    assert!(engine.cache().checkpoint(trunk_cp).is_ok());
    assert!(engine.cache().checkpoint(leaf_win_cp).is_ok());
    assert!(engine.cache().checkpoint(leaf_win_cp).unwrap().offloadable());
    assert_eq!(
        engine.cache().checkpoint(leaf_win_cp).unwrap().role(),
        RetentionRole::Anchor
    );
    assert!(engine.continuations().peek("mid-lose").is_none());
    assert!(engine.continuations().peek("leaf-lose").is_none());
    assert_eq!(engine.continuations().active_children("trunk"), 1);

    let fin = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert!(fin.invariants_ok && fin.host_invariants_ok);
    assert_eq!(fin.leaked_pages, 0);

    // Adversarial malformed GKV1 rANS32 inputs MUST fail closed with Err (zero panics!).
    #[cfg(feature = "codec")]
    {
        use heav3ns_cache::codec::gkv1::{rans32_decode_chunk, rans32_encode_chunk};
        let mut dst = vec![0u8; 4096];

        // 1. Empty & 1-byte truncated input
        assert!(rans32_decode_chunk(&[], &mut dst).is_err());
        assert!(rans32_decode_chunk(&[1], &mut dst).is_err());
        // 2. Unknown mode byte
        assert!(rans32_decode_chunk(&[99, 0, 0, 0], &mut dst).is_err());
        // 3. Invalid RLE length (extra byte)
        assert!(rans32_decode_chunk(&[1, 0x42, 0x00], &mut dst).is_err());
        // 4. Unsorted sparse symbol table (take a valid sparse stream and swap symbols)
        let sparse_raw: Vec<u8> = (0..4096).map(|i| ((i % 5) * 7) as u8).collect();
        let (is_raw, valid_sparse) = rans32_encode_chunk(&sparse_raw);
        assert!(!is_raw && valid_sparse[0] == 2);
        let mut unsorted = valid_sparse.clone();
        unsorted.swap(2, 3);
        assert!(rans32_decode_chunk(&unsorted, &mut dst).is_err());
        // 5. Non-zero padding nibble for odd active count (k=5 -> odd!)
        let mut bad_pad = valid_sparse.clone();
        let k = usize::from(bad_pad[1]) + 1;
        assert_eq!(k % 2, 1);
        let fp_start = 2 + k;
        bad_pad[fp_start + (k >> 1) * 3 + 1] |= 0xf0;
        assert!(rans32_decode_chunk(&bad_pad, &mut dst).is_err());
        // 6. Corrupt initial lane state < RANS_L (zero out first state u32)
        let mut bad_state = valid_sparse.clone();
        let tbl_len = 2 + k + (k * 12).div_ceil(8);
        bad_state[tbl_len..tbl_len + 4].copy_from_slice(&0u32.to_le_bytes());
        assert!(rans32_decode_chunk(&bad_state, &mut dst).is_err());
        // 7. Trailing extra byte
        let mut trailing = valid_sparse;
        trailing.push(0xAA);
        assert!(rans32_decode_chunk(&trailing, &mut dst).is_err());
    }
}

// ============================================================================
// 11. Pass 6 Deep-Ceiling Hardening: Aliased VRAM Allocation, Exact Host Hits
//     + Tail-Token Mode + RestoreProfitability, Idempotent Replay Bridge,
//     Intermediate Compaction Lineage, DrainGuard, Sharded Consensus, & Shutdown
// ============================================================================

#[test]
fn pass6_aliased_vram_engine_snapshot_first_allocation_and_backing_accounting() {
    let id = [0xE1; 32];
    // Real aliased VRAM: 12 total pages, writable_limit = 10, 3 snapshots aliasing [0..2, 2..4, 4..6].
    // Previously `allocate_pages` stole [0, 1] FIRST and deadlocked SnapshotId(0)!
    let mut engine = KvCacheEngine::new(id, 12, 16, vec![0..2, 2..4, 4..6])
        .unwrap()
        .with_writable_limit(10);
    let header = ContinuationHeader::new(
        "aliased-vram",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // Publish 2 independent 2-page checkpoints (each needs 2 KV pages + 2 aliased snap pages = 4 pages).
    let mut cps = Vec::new();
    for branch in 0..2u32 {
        let toks = make_tokens(1000 * (branch + 1), 32); // 2 pages
        let d = engine
            .admit_session(SessionRequest::new(header.clone(), toks))
            .unwrap();
        let s = engine
            .settle_turn(TurnSettlementRequest::new(d.session_id()).with_prefill_ns(2_000_000))
            .unwrap();
        let cp = s.checkpoint.unwrap();
        // Every allocated KV page MUST respect writable_limit (0..10)!
        for p in engine.cache().page_chain(cp).unwrap() {
            assert!(p.0 < 10, "allocated KV page {} exceeded writable_limit 10", p.0);
        }
        // Snapshot backing pages (2) must be reflected in GDSF priority!
        let node = engine.cache().checkpoint(cp).unwrap();
        assert_eq!(
            engine.cache().gdsf_priority(node, false, None),
            engine.cache().gdsf_priority(node, false, Some(2))
        );
        cps.push(cp);
    }

    // Now publish a 3rd 2-page checkpoint under pressure -> forces alias-aware eviction
    // and cleanly succeeds with zero capacity deadlock!
    let toks3 = make_tokens(9_000, 32);
    let d3 = engine
        .admit_session(SessionRequest::new(header, toks3))
        .unwrap();
    let s3 = engine
        .settle_turn(TurnSettlementRequest::new(d3.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    assert!(s3.checkpoint.is_some());

    let fin = engine.reconcile_and_settle(Fence(5)).unwrap();
    assert!(fin.invariants_ok && fin.host_invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
}

#[test]
fn pass6_exact_host_hit_tail_token_mode_and_restore_profitability_gate() {
    let id = [0xE2; 32];
    let geom = test_geometry(1, 16, 32, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    let slab = SlabPool::sized(&layout, 32 * 4096, 0).unwrap();
    let mem = MemoryStore::new(id, &geom, slab, backend.clone(), false).unwrap();

    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .with_host_store(Box::new(mem));
    let header = ContinuationHeader::new(
        "exact-host",
        b"sys",
        [],
        None,
        PrefixCacheWritePolicy::Default,
    );

    // 1. Settle a 64-token prompt to GPU + MemoryStore.
    let prompt = make_tokens(1, 64);
    let d0 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt.clone()))
        .unwrap();
    engine
        .settle_turn(TurnSettlementRequest::new(d0.session_id()).with_prefill_ns(10_000_000))
        .unwrap();
    let fin0 = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert_eq!(fin0.settled_host_stores, 1);

    // 2. Test Helios `require_uncached_tail_token = true` while 64-tok is resident on GPU:
    //    MUST NOT return GpuExactHit at 64 (leaves tail tokens for logit computation!).
    let d_tail = engine
        .admit_session(
            SessionRequest::new(header.clone(), prompt.clone())
                .with_require_uncached_tail_token(true),
        )
        .unwrap();
    assert!(
        matches!(
            d_tail,
            AdmissionDecision::PrefillAsLeader {
                gpu_prefix_tokens: 0,
                ..
            }
        ),
        "expected require_uncached_tail_token to clamp strictly below 64, got {d_tail:?}"
    );
    engine.abort_session(d_tail.session_id(), false).unwrap();

    // 3. Evict GPU cache completely so the exact 64-token record lives ONLY in MemoryStore.
    let ev = engine.cache_mut().evict_all_unpinned();
    assert!(!ev.retired.is_empty());
    let fin_ev = engine.reconcile_and_settle(Fence(2)).unwrap();
    assert!(fin_ev.invariants_ok);
    // Sync pool snapshots that were evicted directly via cache_mut.
    for r in &ev.retired {
        let _ = engine.pool_mut().evict_published(r.snapshot, r.retire_after);
    }
    let _ = engine.pool_mut().advance_completed(Fence(2)).unwrap();
    assert!(engine.cache().is_empty());

    // 4. Re-admit EXACT 64-token prompt (require_uncached_tail_token = false):
    //    Stage 4 MUST hit MemoryStore at exact length 64!
    let lookups_before = engine.telemetry().host_store.unwrap().lookups;
    let d_in1 = engine
        .admit_session(SessionRequest::new(header.clone(), prompt.clone()))
        .unwrap();
    assert!(
        matches!(
            d_in1,
            AdmissionDecision::StartedInboundRestore {
                tier: Tier::Memory,
                ..
            }
        ),
        "expected exact-length HostStore restore at 64 tokens, got {d_in1:?}"
    );
    let lookups_after_first = engine.telemetry().host_store.unwrap().lookups;
    assert_eq!(lookups_after_first, lookups_before + 1);

    // 5. Concurrent sibling arrives for same prompt (or extending trunk) -> Stage 2
    //    `join_matching_inbound` MUST coalesce WITHOUT calling `HostStore::lookup` again!
    let mut extended = prompt.clone();
    extended.extend_from_slice(&make_tokens(500, 16));
    let d_in2 = engine
        .admit_session(SessionRequest::new(header.clone(), extended))
        .unwrap();
    assert!(matches!(
        d_in2,
        AdmissionDecision::JoinedInboundRestore {
            reused_tokens: 64,
            ..
        }
    ));
    assert_eq!(
        engine.telemetry().host_store.unwrap().lookups,
        lookups_after_first,
        "Stage 2 shared-trunk inbound join must skip redundant HostStore::lookup!"
    );

    let fin_in = engine.reconcile_and_settle(Fence(3)).unwrap();
    assert_eq!(fin_in.settled_inbound_ok, 1);
    assert_eq!(fin_in.awakened_inbound_sessions.len(), 2);
    engine.abort_session(d_in1.session_id(), false).unwrap();
    engine.abort_session(d_in2.session_id(), false).unwrap();

    // 6. RestoreProfitability gate: with 1 ns/token GPU prefill cost, slow DiskStore restore
    //    MUST be skipped as unprofitable and fall straight through to Stage 5 GPU prefill!
    let dir = unique_temp_dir("pass6-profit-gate");
    let mut disk = DiskStore::open(
        &dir,
        id,
        &geom,
        16 * 1024 * 1024,
        backend,
        Duration::ZERO,
    )
    .unwrap();
    let mut h_disk = PrefixHistory::with_core_parameters_and_salt(id, [], None);
    h_disk.append(&prompt, &[]).unwrap();
    disk.store(&PublishedCheckpoint {
        capture_role: RetentionRole::Anchor,
        id: CheckpointId(1),
        key: h_disk.key_at(64).unwrap(),
        ancestors: Vec::new(),
        bucket: h_disk.bucket_at(64).unwrap(),
        chain_pages: vec![PageId(0), PageId(1), PageId(2), PageId(3)],
        tail_pages: 4,
        slot: StateSlotId(0),
        prefill_saved_ns: 100_000_000,
    })
    .unwrap();
    let mut gated = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .with_host_store(Box::new(disk))
        .with_restore_profitability_ns_per_token(1);
    let d_skip = gated
        .admit_session(SessionRequest::new(header, prompt))
        .unwrap();
    assert!(
        matches!(d_skip, AdmissionDecision::PrefillAsLeader { .. }),
        "expected unprofitable slow DiskStore restore to fall through to GPU prefill, got {d_skip:?}"
    );
    assert_eq!(gated.telemetry().host_restores_skipped_unprofitable, 1);
    let fin_g = gated.close_gracefully(Fence(1), true).unwrap();
    assert!(fin_g.invariants_ok && fin_g.host_invariants_ok);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn pass6_idempotent_admit_or_reuse_settled_eliminates_async_retry_decode() {
    let dir = unique_temp_dir("pass6-idemp");
    let snap = dir.join("cont.h3snap");
    let id = [0xE3; 32];
    let shared = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .into_shared();
    let header = ContinuationHeader::new(
        "idemp-agent",
        b"system: deterministic workflow",
        [("temperature".to_owned(), 0.0)],
        Some("tenant-x".into()),
        PrefixCacheWritePolicy::Default,
    );
    let prompt = make_tokens(10, 48);
    let cond = vec![ConditioningEvent {
        position: 4,
        identity: [0x77; 32],
    }];

    // 1. First execution admits normally and settles with generated decode tokens!
    let lease = match shared
        .admit_or_reuse_settled(
            SessionRequest::new(header.clone(), prompt.clone()).with_conditioning(cond.clone()),
        )
        .unwrap()
    {
        SettledOrAdmitted::Admitted(l) => l,
        SettledOrAdmitted::AlreadySettled(_) => panic!("cold engine should admit first request"),
    };
    let sid = lease.session_id();
    lease
        .settle(
            TurnSettlementRequest::new(sid)
                .with_generated(vec![9001, 9002, 9003, 9004])
                .with_prefill_ns(3_000_000)
                .with_continuation_id("work-item-42"),
        )
        .unwrap();

    // 2. Async retry arrives with the exact same prompt + conditioning + header ->
    //    returns `AlreadySettled` with ZERO duplicate prefill AND ZERO duplicate decode!
    match shared
        .admit_or_reuse_settled(
            SessionRequest::new(header.clone(), prompt.clone()).with_conditioning(cond.clone()),
        )
        .unwrap()
    {
        SettledOrAdmitted::AlreadySettled(rec) => {
            assert_eq!(rec.continuation_id, "work-item-42");
            assert_eq!(rec.generated_tokens.as_slice(), &[9001, 9002, 9003, 9004]);
        }
        SettledOrAdmitted::Admitted(_) => {
            panic!("exact async retry MUST reuse settled continuation instead of re-executing!")
        }
    }

    // 3. Fail-closed specificity: 1-token flip OR different salt MUST NOT reuse settled result!
    let mut mutated_prompt = prompt.clone();
    mutated_prompt[12] ^= 1;
    match shared
        .admit_or_reuse_settled(
            SessionRequest::new(header.clone(), mutated_prompt).with_conditioning(cond.clone()),
        )
        .unwrap()
    {
        SettledOrAdmitted::Admitted(l) => drop(l),
        SettledOrAdmitted::AlreadySettled(_) => panic!("mutated prompt must NOT hit settled cache"),
    }
    let other_salt = ContinuationHeader::new(
        "idemp-agent",
        b"system: deterministic workflow",
        [("temperature".to_owned(), 0.0)],
        Some("tenant-y".into()),
        PrefixCacheWritePolicy::Default,
    );
    match shared
        .admit_or_reuse_settled(
            SessionRequest::new(other_salt, prompt.clone()).with_conditioning(cond.clone()),
        )
        .unwrap()
    {
        SettledOrAdmitted::Admitted(l) => drop(l),
        SettledOrAdmitted::AlreadySettled(_) => panic!("different cache_salt must NOT collide"),
    }

    // 4. Cold restart durability: save -> load into fresh engine -> retry STILL hits AlreadySettled!
    shared.save_continuations(&snap).unwrap();
    let restarted = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .into_shared();
    restarted.load_continuations(&snap).unwrap();
    match restarted
        .admit_or_reuse_settled(
            SessionRequest::new(header, prompt).with_conditioning(cond),
        )
        .unwrap()
    {
        SettledOrAdmitted::AlreadySettled(rec) => {
            assert_eq!(rec.continuation_id, "work-item-42");
            assert_eq!(rec.generated_tokens.as_slice(), &[9001, 9002, 9003, 9004]);
        }
        SettledOrAdmitted::Admitted(_) => {
            panic!("idempotent prompt index must survive save/load snapshot across restarts!")
        }
    }

    let fin = shared.close_gracefully(Fence(5), false).unwrap();
    assert!(fin.invariants_ok && fin.leaked_pages == 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn pass6_unoffered_intermediate_compaction_lineage_and_bucket_evict_branch_parity() {
    let id = [0xE4; 32];
    let mut cache = PrefixCheckpointCache::new(id, 256, 64, 16).unwrap();

    // 1. P1 (offered) -> P2 (NOT offered!) -> P3 (newly offered).
    //    Compact P1 into P2 -> `compacted_ancestors_for(cache, P3, offered)` MUST discover P1!
    let mut h = PrefixHistory::new(id);
    h.append(&make_tokens(1, 48), &[]).unwrap();
    let p1 = cache
        .publish(
            &h,
            &Publication {
                parent: None,
                consumed_tokens: 16,
                tail_pages: vec![PageId(0)],
                snapshot: StateSnapshot {
                    id: SnapshotId(0),
                    consumed_tokens: 16,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let p2 = cache
        .publish(
            &h,
            &Publication {
                parent: Some(p1),
                consumed_tokens: 32,
                tail_pages: vec![PageId(1)],
                snapshot: StateSnapshot {
                    id: SnapshotId(1),
                    consumed_tokens: 32,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let p3 = cache
        .publish(
            &h,
            &Publication {
                parent: Some(p2),
                consumed_tokens: 48,
                tail_pages: vec![PageId(2)],
                snapshot: StateSnapshot {
                    id: SnapshotId(2),
                    consumed_tokens: 48,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    let k1 = cache.checkpoint(p1).unwrap().prefix();
    let mut offered: HashSet<CheckpointId> = [p1].into_iter().collect();
    let mut tracker = EvictionNoticeTracker::new(64);
    let retired = cache.evict_checkpoint(p1).unwrap();
    let rep = heav3ns_cache::EvictionReport {
        pages_scheduled: 0,
        snapshots_scheduled: 1,
        retired: vec![retired],
    };
    tracker.record_evictions(&cache, &rep, &offered);
    offered.remove(&p1);
    // Direct `compacted_ancestors(p3)` is empty because P1 compacted into un-offered P2,
    // whereas `compacted_ancestors_for` walks through un-offered P2 and recovers `k1`!
    assert!(tracker.compacted_ancestors(p3).is_empty());
    assert_eq!(tracker.compacted_ancestors_for(&cache, p3, &offered), vec![k1]);

    // 2. Bucketized `evict_branch` parity across multi-block trees (sub-block, aligned, unaligned).
    let mut cache2 = PrefixCheckpointCache::new(id, 512, 128, 16).unwrap();
    let mut next_p = 0u32;
    let mut next_s = 0u32;
    let trunk_toks = make_tokens(100, 64);
    let mut h_trunk = PrefixHistory::new(id);
    h_trunk.append(&trunk_toks, &[]).unwrap();
    let trunk_cp = cache2
        .publish(
            &h_trunk,
            &Publication {
                parent: None,
                consumed_tokens: 64,
                tail_pages: (0..4).map(|i| PageId(next_p + i)).collect(),
                snapshot: StateSnapshot {
                    id: SnapshotId(next_s),
                    consumed_tokens: 64,
                },
                ready_after: Fence(0),
            },
        )
        .unwrap()
        .id();
    next_p += 4;
    next_s += 1;

    let mut branch_histories = Vec::new();
    for b in 0..6u32 {
        let mut hb = h_trunk.clone();
        let mut parent = trunk_cp;
        for step in 0..4u32 {
            hb.append(&make_tokens(5000 + b * 1000 + step * 50, 32), &[])
                .unwrap();
            let consumed = hb.token_count();
            let cid = cache2
                .publish(
                    &hb,
                    &Publication {
                        parent: Some(parent),
                        consumed_tokens: consumed,
                        tail_pages: vec![PageId(next_p), PageId(next_p + 1)],
                        snapshot: StateSnapshot {
                            id: SnapshotId(next_s),
                            consumed_tokens: consumed,
                        },
                        ready_after: Fence(0),
                    },
                )
                .unwrap()
                .id();
            next_p += 2;
            next_s += 1;
            parent = cid;
        }
        branch_histories.push(hb);
    }

    let l_before = cache2.inflation_clock();
    // Evict branches 0, 2, 4 strictly above 64 tokens; branches 1, 3, 5 + trunk MUST survive!
    let ev_rep = cache2
        .evict_branch(
            &[
                branch_histories[0].clone(),
                branch_histories[2].clone(),
                branch_histories[4].clone(),
            ],
            64,
        )
        .unwrap();
    assert_eq!(ev_rep.retired.len(), 12); // 3 branches * 4 checkpoints
    assert_eq!(ev_rep.pages_scheduled, 24);
    assert_eq!(cache2.inflation_clock(), l_before);
    assert!(cache2.checkpoint(trunk_cp).is_ok());
    for surviving in [1usize, 3, 5] {
        let lk = cache2.lookup(&branch_histories[surviving]).unwrap();
        assert_eq!(lk.consumed_tokens, 64 + 4 * 32);
    }
    for evicted in [0usize, 2, 4] {
        let lk = cache2.lookup(&branch_histories[evicted]).unwrap();
        assert_eq!(lk.consumed_tokens, 64);
    }
    cache2.verify_invariants().unwrap();
}

#[test]
fn pass6_drain_guard_unwind_safety_sharded_consensus_and_graceful_shutdown() {
    // 1. DrainGuard unwind & confirmation safety.
    struct TrackedDrop(Arc<AtomicUsize>);
    impl Drop for TrackedDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let unconfirmed = DrainGuard::new(TrackedDrop(drops.clone()));
        assert!(!unconfirmed.is_drained());
        drop(unconfirmed);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let drops_panic = drops.clone();
    let _ = std::panic::catch_unwind(move || {
        let _guard = DrainGuard::new(TrackedDrop(drops_panic));
        panic!("simulated panic before DMA drain confirmation");
    });
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let mut confirmed = DrainGuard::new(TrackedDrop(drops.clone()));
    confirmed.confirm_drained();
    assert!(confirmed.is_drained());
    let inner = confirmed.into_inner_if_drained().unwrap();
    drop(inner);
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    // 2. Sharded multi-rank fixed-point startup consensus (`agree_sharded_records`).
    let k_root = PrefixKey { consumed_tokens: 64, digest: [1; 16] };
    let k_mid = PrefixKey { consumed_tokens: 128, digest: [2; 16] };
    let k_leaf = PrefixKey { consumed_tokens: 192, digest: [3; 16] };
    let k_dead = PrefixKey { consumed_tokens: 128, digest: [4; 16] };
    let k_orph_p = PrefixKey { consumed_tokens: 64, digest: [5; 16] };
    let k_orph_c = PrefixKey { consumed_tokens: 128, digest: [6; 16] };
    let k_mismatch = PrefixKey { consumed_tokens: 64, digest: [7; 16] };

    let mk = |key, parent, shape, has_row, is_packed| ShardRecordSummary {
        key,
        parent,
        shape_digest: [shape; 16],
        has_row,
        is_packed,
    };
    let rank0 = vec![
        mk(k_root, None, 1, true, false),
        mk(k_mid, Some(k_root), 2, true, false),
        mk(k_leaf, Some(k_mid), 3, true, false),
        mk(k_dead, Some(k_root), 4, true, false),
        mk(k_orph_p, None, 5, true, false),
        mk(k_orph_c, Some(k_orph_p), 6, true, false),
        mk(k_mismatch, None, 7, true, false),
    ];
    let peer1: HashMap<PrefixKey, ShardRecordSummary> = [
        mk(k_root, None, 1, true, false),
        mk(k_mid, Some(k_root), 2, true, false),
        mk(k_leaf, Some(k_mid), 3, true, true), // packed on rank 1!
        mk(k_dead, Some(k_root), 4, false, false), // rowless leaf -> must be pruned!
        mk(k_orph_p, None, 5, true, false),
        mk(k_orph_c, Some(k_orph_p), 6, true, false),
        mk(k_mismatch, None, 99, true, false), // shape mismatch -> excluded!
    ]
    .into_iter()
    .map(|r| (r.key, r))
    .collect();
    let peer2: HashMap<PrefixKey, ShardRecordSummary> = [
        mk(k_root, None, 1, true, false),
        mk(k_mid, Some(k_root), 2, false, false), // rowless interior, kept because k_leaf needs it!
        mk(k_leaf, Some(k_mid), 3, true, false),
        mk(k_dead, Some(k_root), 4, true, false),
        // k_orph_p missing on rank 2 -> k_orph_c becomes orphan and must be pruned!
        mk(k_orph_c, Some(k_orph_p), 6, true, false),
        mk(k_mismatch, None, 7, true, false),
    ]
    .into_iter()
    .map(|r| (r.key, r))
    .collect();

    let agreement = agree_sharded_records(&rank0, &[peer1, peer2]);
    assert_eq!(agreement.records.len(), 3);
    assert_eq!(agreement.records.get(&k_root), Some(&true));
    assert_eq!(agreement.records.get(&k_mid), Some(&false));
    assert_eq!(agreement.records.get(&k_leaf), Some(&true));
    assert!(agreement.packed_keys.contains(&k_leaf));
    assert!(!agreement.records.contains_key(&k_dead));
    assert!(!agreement.records.contains_key(&k_orph_p));
    assert!(!agreement.records.contains_key(&k_orph_c));
    assert!(!agreement.records.contains_key(&k_mismatch));

    // 3. Graceful shutdown barrier on SharedKvCacheEngine with DiskStore.
    let dir = unique_temp_dir("pass6-graceful-close");
    let id = [0xE5; 32];
    let geom = test_geometry(1, 16, 16, KvCompression::Off);
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    let disk = DiskStore::open(&dir, id, &geom, 8 * 1024 * 1024, backend, Duration::ZERO).unwrap();
    let shared = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .with_host_store(Box::new(disk))
        .into_shared();
    let hdr = ContinuationHeader::new("m", b"sys", [], None, PrefixCacheWritePolicy::Default);
    let live_lease = shared
        .admit(SessionRequest::new(hdr, make_tokens(1, 32)))
        .unwrap();
    // Refuses non-forced close while a live lease exists.
    assert!(shared.close_gracefully(Fence(1), false).is_err());
    // Force-closing aborts remaining sessions, drains/saves `.catalog`, and audits finality!
    let fin = shared.close_gracefully(Fence(2), true).unwrap();
    assert!(fin.invariants_ok && fin.host_invariants_ok);
    assert_eq!(fin.active_sessions, 0);
    assert_eq!(fin.leaked_pages, 0);
    drop(live_lease);
    let _ = fs::remove_dir_all(&dir);
}

// ============================================================================
// 12. Pass 7 Adversarial Red-Team: Self-Healing Disk Scan, Atomic MemoryStore
//     Slot Rollback + Re-Offload, Failed Inbound GPU Parent Preservation, &
//     Full Engine Orchestration (Cut Planning, QuotePool, VMM Migration, View)
// ============================================================================

#[test]
fn pass7_self_healing_disk_scan_quarantines_corrupt_truncated_and_swapped_ckpt() {
    let dir = unique_temp_dir("pass7-self-heal");
    let id = [0xF1; 32];
    let geom = test_geometry(1, 64, 16, KvCompression::Off);
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    backend.write_page(0, PageId(0), &vec![0x11; 4096]);
    backend.write_page(0, PageId(1), &vec![0x22; 4096]);
    backend.write_page(0, PageId(2), &vec![0x33; 4096]);
    backend.write_row(0, StateSlotId(0), &vec![0xA1; 4096]);
    backend.write_row(0, StateSlotId(1), &vec![0xA2; 4096]);
    backend.write_row(0, StateSlotId(2), &vec![0xA3; 4096]);

    let mut keys = Vec::new();
    let mut paths = Vec::new();
    {
        let mut disk = DiskStore::open(
            &dir,
            id,
            &geom,
            16 * 1024 * 1024,
            backend.clone(),
            Duration::ZERO,
        )
        .unwrap();
        for i in 0..3u32 {
            let mut h = PrefixHistory::new(id);
            h.append(&make_tokens(1000 * (i + 1), 64), &[]).unwrap();
            let k = h.key_at(64).unwrap();
            disk.store(&PublishedCheckpoint {
                capture_role: RetentionRole::Anchor,
                id: CheckpointId(i as u64 + 1),
                key: k,
                ancestors: Vec::new(),
                bucket: h.bucket_at(64).unwrap(),
                chain_pages: vec![PageId(i)],
                tail_pages: 1,
                slot: StateSlotId(i),
                prefill_saved_ns: 10_000_000,
            })
            .unwrap();
            paths.push(disk.index().node(&k).unwrap().location.path.clone());
            keys.push(k);
        }
        disk.close().unwrap();
    }

    // 1. Truncate record 1 to 100 bytes (corrupt header).
    fs::write(&paths[1], vec![0xDE; 100]).unwrap();
    // 2. Rename record 2 to a mismatched valid-format filename (filename/header key swap!).
    let swapped = dir.join("0000000000000040-deadbeefdeadbeefdeadbeefdeadbeef.ckpt");
    fs::rename(&paths[2], &swapped).unwrap();
    // 3. Inject a completely garbage `.ckpt` file.
    let garbage = dir.join("0000000000000040-cafebabecafebabecafebabecafebabe.ckpt");
    fs::write(&garbage, b"NOT_A_FLARE_CHECKPOINT").unwrap();

    // Reopen MUST self-heal (quarantine all 3 corrupt files and recover healthy record 0)!
    let mut disk2 = DiskStore::open(
        &dir,
        id,
        &geom,
        16 * 1024 * 1024,
        backend.clone(),
        Duration::ZERO,
    )
    .unwrap();
    disk2.verify_invariants().unwrap();
    assert_eq!(disk2.index().len(), 1);
    assert!(disk2.index().contains(&keys[0]));
    assert!(!paths[1].exists());
    assert!(!swapped.exists());
    assert!(!garbage.exists());

    // Healthy record 0 restores bit-identically!
    let mut h0 = PrefixHistory::new(id);
    h0.append(&make_tokens(1000, 64), &[]).unwrap();
    let hit = disk2.lookup(&h0, 0, u64::MAX).unwrap();
    disk2
        .fetch(
            hit,
            InboundTicket {
                key: keys[0],
                pages: vec![PageId(5)],
                slot: StateSlotId(5),
            },
        )
        .unwrap();
    assert_eq!(backend.read_page(0, PageId(5)), vec![0x11; 4096]);
    assert_eq!(backend.read_row(0, StateSlotId(5)), vec![0xA1; 4096]);
    disk2.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn pass7_memory_store_atomic_slot_rollback_on_transfer_failure_and_reoffload_after_evict() {
    struct FailOnPage1Transfer;
    impl PageTransfer for FailOnPage1Transfer {
        fn copy_page_out(&self, _rank: usize, page: PageId, dst: &mut [u8]) -> heav3ns_cache::Result<()> {
            if page == PageId(1) {
                return Err(Error::state("injected PCIe DMA failure on page 1"));
            }
            dst.fill(0x42);
            Ok(())
        }
        fn copy_page_in(&self, _rank: usize, _page: PageId, _src: &[u8]) -> heav3ns_cache::Result<()> {
            Ok(())
        }
        fn copy_row_out(&self, _rank: usize, _slot: StateSlotId, dst: &mut [u8]) -> heav3ns_cache::Result<()> {
            dst.fill(0x24);
            Ok(())
        }
        fn copy_row_in(&self, _rank: usize, _slot: StateSlotId, _src: &[u8]) -> heav3ns_cache::Result<()> {
            Ok(())
        }
    }

    let id = [0xF2; 32];
    let geom = test_geometry(1, 16, 16, KvCompression::Off);
    let layout = Layout::new(&geom).unwrap();

    // 1. Transfer error mid-copy MUST atomically release every allocated slab slot!
    let slab = SlabPool::sized(&layout, 8 * 4096, 0).unwrap();
    let mut mem = MemoryStore::new(id, &geom, slab, Arc::new(FailOnPage1Transfer), false).unwrap();
    let mut h = PrefixHistory::new(id);
    h.append(&make_tokens(1, 32), &[]).unwrap();
    let err = mem
        .store(&PublishedCheckpoint {
            capture_role: RetentionRole::Anchor,
            id: CheckpointId(1),
            key: h.key_at(32).unwrap(),
            ancestors: Vec::new(),
            bucket: h.bucket_at(32).unwrap(),
            chain_pages: vec![PageId(0), PageId(1)],
            tail_pages: 2,
            slot: StateSlotId(0),
            prefill_saved_ns: 10_000_000,
        })
        .unwrap_err();
    assert!(matches!(err, Error::State(_)));
    assert_eq!(mem.pool().free_slots(), 8);
    mem.verify_invariants().unwrap();

    // 2. Re-offload after GPU + Host eviction MUST NOT be permanently blocked by `offered_keys`!
    let backend = Arc::new(InMemoryKvBackend::new(&geom).unwrap());
    // Tiny MemoryStore holding ONLY 1 record (2 slabs = 1 page + 1 row)!
    let tiny_slab = SlabPool::sized(&layout, 2 * 4096, 0).unwrap();
    let tiny_mem = MemoryStore::new(id, &geom, tiny_slab, backend, false).unwrap();
    // Tiny GPU cache holding ONLY 1 snapshot so storing a 2nd prompt evicts prompt 1 from BOTH GPU & Host!
    let mut engine = KvCacheEngine::new(id, 8, 16, vec![0..0; 1])
        .unwrap()
        .with_host_store(Box::new(tiny_mem));
    let hdr = ContinuationHeader::new("m", b"sys", [], None, PrefixCacheWritePolicy::Default);

    let p1 = make_tokens(1, 16);
    let p2 = make_tokens(500, 16);

    // Store p1 to GPU + tiny_mem.
    let d1 = engine
        .admit_session(SessionRequest::new(hdr.clone(), p1.clone()))
        .unwrap();
    let s1 = engine
        .settle_turn(TurnSettlementRequest::new(d1.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    assert_eq!(s1.offload_outcome, Some(StoreOutcome::Queued));
    let f1 = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert_eq!(f1.settled_host_stores, 1);

    // Store p2 -> evicts p1 from BOTH GPU (1-snap cap) AND tiny_mem (2-slab cap)!
    let d2 = engine
        .admit_session(SessionRequest::new(hdr.clone(), p2))
        .unwrap();
    let s2 = engine
        .settle_turn(TurnSettlementRequest::new(d2.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    assert_eq!(s2.offload_outcome, Some(StoreOutcome::Queued));
    let f2 = engine.reconcile_and_settle(Fence(2)).unwrap();
    assert!(f2.invariants_ok && f2.host_invariants_ok);

    // Recompute & settle p1 again -> MUST re-offload cleanly (`Some(StoreOutcome::Queued)`),
    // proving `offered_keys` cleaned retired keys instead of permanently locking them out!
    let d3 = engine
        .admit_session(SessionRequest::new(hdr, p1))
        .unwrap();
    assert!(matches!(d3, AdmissionDecision::PrefillAsLeader { .. }));
    let s3 = engine
        .settle_turn(TurnSettlementRequest::new(d3.session_id()).with_prefill_ns(5_000_000))
        .unwrap();
    assert_eq!(
        s3.offload_outcome,
        Some(StoreOutcome::Queued),
        "recomputed checkpoint after GPU+Host eviction must re-offload cleanly!"
    );
    let f3 = engine.reconcile_and_settle(Fence(3)).unwrap();
    assert!(f3.invariants_ok && f3.host_invariants_ok);
    assert_eq!(f3.leaked_pages, 0);
}

#[test]
fn pass7_failed_inbound_restore_preserves_gpu_parent_and_fallback_single_flight() {
    struct CorruptChildHostStore {
        child_key: PrefixKey,
        pending: Vec<StoreEvent>,
    }
    impl HostStore for CorruptChildHostStore {
        fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit> {
            let target = self.child_key.consumed_tokens;
            if target > resident && target < before && history.key_at(target) == Some(self.child_key) {
                let pages = ((target - resident) / 16) as usize;
                return Some(HostHit {
                    key: self.child_key,
                    consumed_tokens: target,
                    resident_tokens: resident,
                    pages,
                    bytes: pages as u64 * 4096,
                    tier: Tier::Disk,
                    estimated_seconds: 0.0001,
                    chain: heav3ns_cache::Match {
                        key: self.child_key,
                        consumed_tokens: target,
                        resident_tokens: resident,
                        nodes: vec![self.child_key],
                        skip_pages: 0,
                        pages,
                    },
                });
            }
            None
        }
        fn store(&mut self, _cp: &PublishedCheckpoint) -> heav3ns_cache::Result<StoreOutcome> {
            Ok(StoreOutcome::Present)
        }
        fn fetch(&mut self, hit: HostHit, _ticket: InboundTicket) -> heav3ns_cache::Result<()> {
            self.pending.push(StoreEvent::Fetched {
                key: hit.key,
                result: Err(Error::Checksum(ChecksumDomain::RawXxh3)),
            });
            Ok(())
        }
        fn poll(&mut self, events: &mut Vec<StoreEvent>) -> heav3ns_cache::Result<()> {
            events.append(&mut self.pending);
            Ok(())
        }
        fn stats(&self) -> StoreStats {
            StoreStats::default()
        }
        fn close(&mut self) -> heav3ns_cache::Result<()> {
            Ok(())
        }
    }

    let id = [0xF3; 32];
    let header = ContinuationHeader::new("m", b"sys", [], None, PrefixCacheWritePolicy::Default);
    let trunk = make_tokens(1, 32);
    let mut full = trunk.clone();
    full.extend_from_slice(&make_tokens(500, 32));
    let mut h_full = PrefixHistory::with_core_parameters_and_salt(id, [], None);
    h_full.append(&full, &[]).unwrap();
    let child_key = h_full.key_at(64).unwrap();

    let mut engine = KvCacheEngine::new(id, 32, 16, vec![0..0; 8])
        .unwrap()
        .with_host_store(Box::new(CorruptChildHostStore {
            child_key,
            pending: Vec::new(),
        }));

    // 1. Populate 32-token trunk on GPU.
    let d0 = engine
        .admit_session(SessionRequest::new(header.clone(), trunk))
        .unwrap();
    let trunk_cp = engine
        .settle_turn(TurnSettlementRequest::new(d0.session_id()).with_prefill_ns(2_000_000))
        .unwrap()
        .checkpoint
        .unwrap();

    // 2. Two siblings arrive for 64 tokens -> both attach to inbound restore off `trunk_cp`.
    let d1 = engine
        .admit_session(SessionRequest::new(header.clone(), full.clone()))
        .unwrap();
    let d2 = engine
        .admit_session(SessionRequest::new(header, full))
        .unwrap();
    assert!(matches!(d1, AdmissionDecision::StartedInboundRestore { .. }));
    assert!(matches!(d2, AdmissionDecision::JoinedInboundRestore { .. }));

    // 3. Reconcile delivers Checksum failure -> BOTH S1 and S2 MUST preserve & pin `trunk_cp`!
    let fin_fail = engine.reconcile_and_settle(Fence(1)).unwrap();
    assert_eq!(fin_fail.settled_inbound_failed, 1);
    assert_eq!(fin_fail.failed_inbound_sessions.len(), 2);
    assert!(fin_fail.invariants_ok && fin_fail.leaked_pages == 0);
    assert_eq!(engine.session_checkpoint(d1.session_id()), Some(trunk_cp));
    assert_eq!(engine.session_checkpoint(d2.session_id()), Some(trunk_cp));

    // 4. Seamless fallback to hierarchical single-flight GPU prefill from `trunk_cp` (32 -> 64)!
    let c1 = engine.claim_post_wait_execution(d1.session_id()).unwrap();
    let c2 = engine.claim_post_wait_execution(d2.session_id()).unwrap();
    assert!(matches!(
        c1,
        PostWaitDecision::ExecuteAsLeader {
            checkpoint: Some(cp),
            consumed_tokens: 32,
            ..
        } if cp == trunk_cp
    ));
    assert!(matches!(
        c2,
        PostWaitDecision::JoinedFlight {
            leader,
            trunk_tokens: None,
            ..
        } if leader == d1.session_id()
    ));

    let s1 = engine
        .settle_turn(TurnSettlementRequest::new(d1.session_id()).with_prefill_ns(2_000_000))
        .unwrap();
    assert_eq!(s1.awakened_followers, vec![d2.session_id()]);
    let cp64 = s1.checkpoint.unwrap();
    assert_eq!(engine.cache().checkpoint(cp64).unwrap().parent(), Some(trunk_cp));
    assert_eq!(engine.session_checkpoint(d2.session_id()), Some(cp64));
    engine
        .settle_turn(TurnSettlementRequest::new(d2.session_id()).with_prefill_ns(100_000))
        .unwrap();

    let fin_end = engine.reconcile_and_settle(Fence(2)).unwrap();
    assert!(fin_end.invariants_ok && fin_end.leaked_pages == 0);
}

#[test]
fn pass7_orchestrator_cut_planning_quote_pool_vmm_migration_and_session_inspection() {
    let id = [0xF4; 32];
    // Two-tier VMM: 20 total pages, 16 device writable pages (0..16), 4 host-tier pages (16..20).
    let mut engine = KvCacheEngine::new(id, 20, 16, vec![0..0; 8])
        .unwrap()
        .with_writable_limit(16);
    let hdr = ContinuationHeader::new("vmm-model", b"sys", [], None, PrefixCacheWritePolicy::Default);

    // 1. Settle an idle checkpoint (2 pages on device tier 0..16).
    let idle_toks = make_tokens(1, 32);
    let d_idle = engine
        .admit_session(SessionRequest::new(hdr.clone(), idle_toks))
        .unwrap();
    let idle_cp = engine
        .settle_turn(TurnSettlementRequest::new(d_idle.session_id()).with_prefill_ns(2_000_000))
        .unwrap()
        .checkpoint
        .unwrap();
    let orig_pages = engine.cache().page_chain(idle_cp).unwrap();
    assert_eq!(orig_pages.len(), 2);
    assert!(orig_pages.iter().all(|p| p.0 < 16));

    // 2. Admit an active fan-out leader + follower on a separate prompt and inspect both!
    let active_toks = make_tokens(1000, 128);
    let dl = engine
        .admit_session(
            SessionRequest::new(hdr.clone(), active_toks.clone()).with_shared_prefix_tokens(64),
        )
        .unwrap();
    let df = engine
        .admit_session(SessionRequest::new(hdr, active_toks))
        .unwrap();

    let v_leader = engine.inspect_session(dl.session_id()).unwrap();
    assert_eq!(v_leader.phase, SessionPhaseView::Active);
    assert_eq!(v_leader.prompt_tokens, 128);
    assert!(v_leader.leading_flight.is_some());
    assert_eq!(v_leader.leading_trunk_flight.map(|(_, t)| t), Some(64));

    let v_follower = engine.inspect_session(df.session_id()).unwrap();
    assert!(matches!(v_follower.phase, SessionPhaseView::WaitingPrefill(_)));

    // 3. Work-budgeted cut planning directly through `KvCacheEngine::plan_session_cuts`:
    //    Fan-out leader with open reasoning preserves message anchor (64) AND adds prompt Endpoint (128)!
    let cuts = engine
        .plan_session_cuts(
            dl.session_id(),
            &[32, 64],
            100_000_000,
            1_000_000,
            true,
            false,
            |_, _, _| 500_000,
        )
        .unwrap();
    assert!(cuts.iter().any(|c| c.endpoint == 64 && c.preserve_boundary));
    assert!(cuts.iter().any(|c| c.endpoint == 128 && c.role == RetentionRole::Endpoint));

    // 4. Read-only `snapshot_quote_pool()` simulation without mutating live VRAM!
    let sim = engine.snapshot_quote_pool();
    let q = sim.quote_snapshots(
        1,
        2,
        RetentionRank {
            use_epoch: 100,
            role: RetentionRole::Anchor,
            consumed_tokens: 128,
        },
    );
    assert!(q.is_some());

    // 5. Two-tier VMM demotion via `select_demotable_checkpoints` + `commit_page_migration`:
    //    Demote `idle_cp`'s pages from device tier -> host tier [16, 17] and audit zero page leak!
    let demotable = engine.select_demotable_checkpoints(16, Some(dl.session_id()));
    assert_eq!(demotable, vec![idle_cp]);
    engine
        .commit_page_migration(idle_cp, &[(orig_pages[0], PageId(16)), (orig_pages[1], PageId(17))])
        .unwrap();
    assert_eq!(
        engine.cache().page_chain(idle_cp).unwrap(),
        vec![PageId(16), PageId(17)]
    );
    assert_eq!(engine.cache().promotable_host_page_count(idle_cp, 16), 2);

    // Clean up sessions and verify 100% invariant & page conservation finality!
    engine.abort_session(df.session_id(), false).unwrap();
    engine.abort_session(dl.session_id(), false).unwrap();
    let fin = engine.reconcile_and_settle(Fence(5)).unwrap();
    assert!(fin.invariants_ok && fin.host_invariants_ok);
    assert_eq!(fin.leaked_pages, 0);
}
