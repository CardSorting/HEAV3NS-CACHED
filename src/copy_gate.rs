// SPDX-License-Identifier: Apache-2.0

//! Coordinates host prefix-cache Copy Engine transfers against in-graph peer copies
//! (`specs/CopyEngineGate.tla`).
//!
//! Separates latency-critical inbound H2D restores (`OffloadPriority::Urgent`) from
//! opportunistic outbound D2H checkpoint captures (`OffloadPriority::Background`),
//! with independent peer-admission streaks, duty-cycled urgent background waves,
//! and terminal poisoning on unconfirmed GPU drain.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::migration::BATCH_BYTES;
use crate::types::{Error, Result};

/// Maximum time a model worker waits for in-flight offload batches to drain.
pub const PEER_GRAPH_GATE_TIMEOUT: Duration = Duration::from_secs(120);

/// Maximum consecutive peer-copy admissions while an urgent offload batch is waiting.
pub const MAX_PEER_STREAK_URGENT: usize = 4;

/// Maximum consecutive peer-copy admissions while only opportunistic background offload
/// batches are waiting.
pub const MAX_PEER_STREAK_BACKGROUND: usize = 64;

/// Maximum urgent waves that may preempt a ready background capture before it earns a wave.
pub const MAX_URGENT_WAVES_BEFORE_BACKGROUND: usize = 2;

/// Nominal peer-copy step duration used to translate longer peer-copy intervals into
/// background streak credits.
pub const BACKGROUND_PEER_STEP_CREDIT: Duration = Duration::from_millis(4);

/// Target urgent background D2H duty-cycle ratio (`1/5 = 20%` of peer-active time).
pub const URGENT_BACKGROUND_WAVE_DUTY_NUM: u32 = 1;
pub const URGENT_BACKGROUND_WAVE_DUTY_DEN: u32 = 5;

/// Hard upper bound on a single urgent background D2H wave duration (8 ms).
pub const MAX_URGENT_BACKGROUND_WAVE_DURATION: Duration = Duration::from_millis(8);

const MAX_BG_PEER_BUSY_CREDIT: Duration = Duration::from_millis(
    (MAX_URGENT_BACKGROUND_WAVE_DURATION.as_millis() as u64)
        * (URGENT_BACKGROUND_WAVE_DUTY_DEN as u64)
        / (URGENT_BACKGROUND_WAVE_DUTY_NUM as u64),
);

/// Default bytes transferred per gated background D2H batch quantum (4 MiB).
pub const GATED_BACKGROUND_BATCH_BYTES: usize = 4 << 20;
/// Minimum configurable gated background D2H batch quantum (1 MiB).
pub const GATED_BACKGROUND_BATCH_MIN_BYTES: usize = 1 << 20;
/// Maximum configurable gated background D2H batch quantum (16 MiB).
pub const GATED_BACKGROUND_BATCH_MAX_BYTES: usize = BATCH_BYTES;

/// Validate an explicit gated background D2H batch quantum in bytes (`1M..=16M`).
pub fn validate_background_batch_bytes(bytes: u64) -> Result<usize> {
    let min = GATED_BACKGROUND_BATCH_MIN_BYTES as u64;
    let max = GATED_BACKGROUND_BATCH_MAX_BYTES as u64;
    if bytes < min || bytes > max {
        return Err(Error::invalid(format!(
            "background batch bytes must be between {min} and {max} bytes (1M..=16M), got {bytes}"
        )));
    }
    Ok(bytes as usize)
}

/// Lock-free snapshot of background D2H gating counters and configured quantum size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyGateStats {
    pub background_wait_ns: u64,
    pub background_quanta: u64,
    pub background_batch_bytes: u64,
}

/// Scheduling priority of an offload Copy Engine batch at [`CopyEngineGate`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum OffloadPriority {
    #[default]
    Urgent,
    Background,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Turn {
    #[default]
    Peer,
    UrgentOffload,
    BackgroundOffload,
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Hash)]
struct State {
    peer_graphs_active: usize,
    peer_graphs_waiting: usize,
    urgent_active: usize,
    background_active: usize,
    urgent_waiting: usize,
    background_waiting: usize,
    background_urgent: bool,
    urgent_peer_streak: usize,
    background_peer_streak: usize,
    bg_deferrals: usize,
    turn: Turn,
    offload_wave_remaining: usize,
    poisoned: bool,
}

impl State {
    fn offload_active(&self) -> usize {
        self.urgent_active + self.background_active
    }

    fn background_streak_limit(&self, urgent_limit: usize, background_limit: usize) -> usize {
        if self.background_urgent {
            urgent_limit
        } else {
            background_limit
        }
    }

    fn bg_deferral_limit(&self, max_bg_deferrals: usize) -> usize {
        if self.background_urgent {
            1
        } else {
            max_bg_deferrals
        }
    }

    fn urgent_ready_for_wave(&self, urgent_limit: usize) -> bool {
        self.urgent_waiting > 0 && self.urgent_peer_streak >= urgent_limit
    }

    fn background_ready_for_wave(&self, urgent_limit: usize, background_limit: usize) -> bool {
        self.background_waiting > 0
            && self.background_peer_streak
                >= self.background_streak_limit(urgent_limit, background_limit)
    }

    fn background_aged_out(&self, max_bg_deferrals: usize) -> bool {
        self.background_waiting > 0 && self.bg_deferrals >= self.bg_deferral_limit(max_bg_deferrals)
    }

    fn arm_urgent_wave(&mut self, bg_ready: bool, max_bg_deferrals: usize) {
        self.turn = Turn::UrgentOffload;
        self.offload_wave_remaining = self.urgent_waiting;
        self.urgent_peer_streak = 0;
        if bg_ready {
            self.bg_deferrals = (self.bg_deferrals + 1).min(max_bg_deferrals);
        }
    }

    fn arm_background_wave(&mut self) {
        self.turn = Turn::BackgroundOffload;
        self.offload_wave_remaining = self.background_waiting;
        self.urgent_peer_streak = 0;
        self.background_peer_streak = 0;
        self.bg_deferrals = 0;
    }

    fn maybe_arm_offload_wave(
        &mut self,
        urgent_limit: usize,
        background_limit: usize,
        max_bg_deferrals: usize,
    ) -> bool {
        if self.poisoned
            || self.peer_graphs_active > 0
            || self.offload_active() > 0
            || self.turn != Turn::Peer
        {
            return false;
        }
        let urgent_ready = self.urgent_ready_for_wave(urgent_limit);
        let bg_ready = self.background_ready_for_wave(urgent_limit, background_limit);
        let bg_aged_out = self.background_aged_out(max_bg_deferrals);
        if urgent_ready {
            if bg_ready && bg_aged_out {
                self.arm_background_wave();
            } else {
                self.arm_urgent_wave(bg_ready, max_bg_deferrals);
            }
            true
        } else if (bg_ready && self.urgent_waiting == 0)
            || (bg_aged_out && self.peer_graphs_waiting == 0)
        {
            self.arm_background_wave();
            true
        } else {
            false
        }
    }

    fn should_yield_to_offload_with_extra(
        &self,
        urgent_limit: usize,
        background_limit: usize,
        extra_bg_credits: usize,
    ) -> bool {
        let effective_bg_ready = self.background_waiting > 0
            && self
                .background_peer_streak
                .saturating_add(extra_bg_credits)
                >= self.background_streak_limit(urgent_limit, background_limit);
        !self.poisoned
            && (self.turn != Turn::Peer
                || self.urgent_ready_for_wave(urgent_limit)
                || (self.urgent_waiting == 0 && effective_bg_ready))
    }

    fn peer_needs_wait(&self) -> bool {
        self.offload_active() > 0
            || (self.peer_graphs_active == 0
                && self.turn != Turn::Peer
                && self.offload_wave_remaining > 0)
    }

    fn enter_peer(&mut self, urgent_limit: usize, background_limit: usize) {
        self.turn = Turn::Peer;
        if self.urgent_waiting > 0 {
            self.urgent_peer_streak = (self.urgent_peer_streak + 1).min(urgent_limit);
        } else {
            self.urgent_peer_streak = 0;
        }
        if self.background_waiting > 0 {
            self.background_peer_streak = (self.background_peer_streak + 1).min(background_limit);
        } else {
            self.background_peer_streak = 0;
            self.bg_deferrals = 0;
        }
        self.peer_graphs_active += 1;
    }

    fn exit_peer(
        &mut self,
        urgent_limit: usize,
        background_limit: usize,
        max_bg_deferrals: usize,
        extra_bg_credits: usize,
    ) -> bool {
        self.peer_graphs_active = self.peer_graphs_active.saturating_sub(1);
        if self.peer_graphs_active == 0 {
            if !self.poisoned {
                if self.background_waiting > 0 && extra_bg_credits > 0 {
                    self.background_peer_streak = self
                        .background_peer_streak
                        .saturating_add(extra_bg_credits)
                        .min(background_limit);
                }
                if !self.maybe_arm_offload_wave(urgent_limit, background_limit, max_bg_deferrals)
                    && self.urgent_waiting == 0
                    && self.background_waiting == 0
                    && self.offload_wave_remaining == 0
                {
                    self.turn = Turn::Peer;
                }
            }
            true
        } else {
            false
        }
    }

    fn offload_must_wait(&self, priority: OffloadPriority) -> bool {
        if self.peer_graphs_active > 0 {
            return true;
        }
        match priority {
            OffloadPriority::Urgent => {
                (self.turn == Turn::BackgroundOffload && self.offload_wave_remaining > 0)
                    || (self.peer_graphs_waiting > 0
                        && !(self.turn == Turn::UrgentOffload && self.offload_wave_remaining > 0))
            }
            OffloadPriority::Background => {
                if self.urgent_active > 0 {
                    return true;
                }
                if self.turn == Turn::BackgroundOffload && self.offload_wave_remaining > 0 {
                    false
                } else {
                    self.turn == Turn::UrgentOffload
                        || self.peer_graphs_waiting > 0
                        || self.urgent_waiting > 0
                }
            }
        }
    }

    fn inc_waiting(&mut self, priority: OffloadPriority) {
        match priority {
            OffloadPriority::Urgent => self.urgent_waiting += 1,
            OffloadPriority::Background => self.background_waiting += 1,
        }
    }

    fn dec_waiting(&mut self, priority: OffloadPriority) {
        match priority {
            OffloadPriority::Urgent => {
                self.urgent_waiting = self.urgent_waiting.saturating_sub(1);
                if self.urgent_waiting == 0 {
                    self.urgent_peer_streak = 0;
                }
            }
            OffloadPriority::Background => {
                self.background_waiting = self.background_waiting.saturating_sub(1);
                if self.background_waiting == 0 {
                    self.background_peer_streak = 0;
                    self.bg_deferrals = 0;
                }
            }
        }
    }

    fn take_offload_lease(&mut self, priority: OffloadPriority, max_bg_deferrals: usize) {
        let consumes_wave = match priority {
            OffloadPriority::Urgent => {
                self.turn == Turn::UrgentOffload && self.offload_wave_remaining > 0
            }
            OffloadPriority::Background => {
                self.turn == Turn::BackgroundOffload && self.offload_wave_remaining > 0
            }
        };
        if consumes_wave {
            self.offload_wave_remaining -= 1;
            if self.offload_wave_remaining == 0 {
                self.turn = Turn::Peer;
            }
        } else {
            match priority {
                OffloadPriority::Urgent => {
                    self.urgent_peer_streak = 0;
                    if self.background_waiting > 0 {
                        self.bg_deferrals = (self.bg_deferrals + 1).min(max_bg_deferrals);
                    }
                }
                OffloadPriority::Background => {
                    self.background_peer_streak = 0;
                    self.bg_deferrals = 0;
                }
            }
        }
        match priority {
            OffloadPriority::Urgent => self.urgent_active += 1,
            OffloadPriority::Background => self.background_active += 1,
        }
    }

    fn exit_offload(&mut self, priority: OffloadPriority, max_bg_deferrals: usize) -> bool {
        match priority {
            OffloadPriority::Urgent => {
                self.urgent_active = self.urgent_active.saturating_sub(1);
                if self.urgent_active == 0 {
                    if !self.poisoned
                        && self.peer_graphs_active == 0
                        && self.peer_graphs_waiting == 0
                        && self.turn == Turn::Peer
                        && self.background_aged_out(max_bg_deferrals)
                    {
                        self.arm_background_wave();
                    }
                    true
                } else {
                    false
                }
            }
            OffloadPriority::Background => {
                self.background_active = self.background_active.saturating_sub(1);
                self.offload_active() == 0
            }
        }
    }

    fn set_background_urgent(
        &mut self,
        urgent: bool,
        urgent_limit: usize,
        background_limit: usize,
        max_bg_deferrals: usize,
    ) -> bool {
        if self.poisoned || self.background_urgent == urgent {
            return false;
        }
        self.background_urgent = urgent;
        urgent && self.maybe_arm_offload_wave(urgent_limit, background_limit, max_bg_deferrals)
    }

    fn poison(&mut self) -> bool {
        let newly_poisoned = !self.poisoned;
        self.poisoned = true;
        self.turn = Turn::Peer;
        self.offload_wave_remaining = 0;
        newly_poisoned
    }
}

#[derive(Default, Debug)]
struct GateInner {
    state: State,
    poison_reason: Option<String>,
    bg_wait_peer_started: Option<Instant>,
    bg_wait_peer_entries: usize,
    bg_peer_busy: Duration,
    bg_wave_deadline: Option<Instant>,
}

impl GateInner {
    fn is_background_wave(&self) -> bool {
        self.state.turn == Turn::BackgroundOffload && self.state.offload_wave_remaining > 0
    }

    fn clear_bg_timing(&mut self) {
        self.bg_wait_peer_started = None;
        self.bg_wait_peer_entries = 0;
        self.bg_peer_busy = Duration::ZERO;
        self.bg_wave_deadline = None;
    }

    fn extra_bg_credits_for(elapsed: Duration, entries: usize) -> usize {
        let step_ns = BACKGROUND_PEER_STEP_CREDIT.as_nanos();
        let time_credits = (elapsed.as_nanos() / step_ns).min(usize::MAX as u128) as usize;
        time_credits.saturating_sub(entries)
    }

    fn live_extra_bg_credits(&self) -> usize {
        if self.state.peer_graphs_active == 0 || self.state.background_waiting == 0 {
            return 0;
        }
        let Some(started) = self.bg_wait_peer_started else {
            return 0;
        };
        Self::extra_bg_credits_for(started.elapsed(), self.bg_wait_peer_entries)
    }

    fn sync_wave_deadline_after_arm(&mut self, was_bg_wave: bool) {
        if !was_bg_wave && self.is_background_wave() {
            let peer_busy = std::mem::take(&mut self.bg_peer_busy);
            if self.state.background_urgent && !peer_busy.is_zero() {
                let budget = (peer_busy
                    .saturating_mul(URGENT_BACKGROUND_WAVE_DUTY_NUM)
                    / URGENT_BACKGROUND_WAVE_DUTY_DEN)
                    .min(MAX_URGENT_BACKGROUND_WAVE_DURATION);
                self.bg_wave_deadline = (!budget.is_zero()).then(|| Instant::now() + budget);
            } else {
                self.bg_wave_deadline = None;
            }
        }
    }
}

/// Per-runtime gate serializing offload Copy Engine batches against peer-copy graphs.
#[derive(Debug)]
pub struct CopyEngineGate {
    inner: Mutex<GateInner>,
    changed: Condvar,
    epoch: Instant,
    urgent_streak_limit: usize,
    background_streak_limit: usize,
    max_bg_deferrals: usize,
    background_batch_bytes: usize,
    bg_wave_deadline_ns: AtomicU64,
    background_wait_ns: AtomicU64,
    background_quanta: AtomicU64,
}

impl Default for CopyEngineGate {
    fn default() -> Self {
        Self::new()
    }
}

impl CopyEngineGate {
    pub fn new() -> Self {
        Self::with_limits_and_batch(
            MAX_PEER_STREAK_URGENT,
            MAX_PEER_STREAK_BACKGROUND,
            MAX_URGENT_WAVES_BEFORE_BACKGROUND,
            GATED_BACKGROUND_BATCH_BYTES,
        )
    }

    pub fn with_background_batch_bytes(background_batch_bytes: Option<usize>) -> Result<Self> {
        let batch_bytes = match background_batch_bytes {
            Some(bytes) => validate_background_batch_bytes(bytes as u64)?,
            None => GATED_BACKGROUND_BATCH_BYTES,
        };
        Ok(Self::with_limits_and_batch(
            MAX_PEER_STREAK_URGENT,
            MAX_PEER_STREAK_BACKGROUND,
            MAX_URGENT_WAVES_BEFORE_BACKGROUND,
            batch_bytes,
        ))
    }

    fn with_limits_and_batch(
        urgent_streak_limit: usize,
        background_streak_limit: usize,
        max_bg_deferrals: usize,
        background_batch_bytes: usize,
    ) -> Self {
        Self {
            inner: Mutex::new(GateInner::default()),
            changed: Condvar::new(),
            epoch: Instant::now(),
            urgent_streak_limit,
            background_streak_limit,
            max_bg_deferrals,
            background_batch_bytes,
            bg_wave_deadline_ns: AtomicU64::new(0),
            background_wait_ns: AtomicU64::new(0),
            background_quanta: AtomicU64::new(0),
        }
    }

    fn publish_bg_wave_deadline(&self, inner: &GateInner) {
        let deadline_ns = if !inner.state.poisoned
            && inner.state.background_urgent
            && inner.state.urgent_waiting == 0
            && inner.state.urgent_active == 0
        {
            inner.bg_wave_deadline.map_or(0, |deadline| {
                deadline
                    .saturating_duration_since(self.epoch)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64
            })
        } else {
            0
        };
        self.bg_wave_deadline_ns.store(deadline_ns, Ordering::Release);
    }

    fn sync_and_publish_bg_wave_deadline(&self, inner: &mut GateInner, was_bg_wave: bool) {
        inner.sync_wave_deadline_after_arm(was_bg_wave);
        self.publish_bg_wave_deadline(inner);
    }

    pub fn background_batch_bytes(&self) -> usize {
        self.background_batch_bytes
    }

    pub fn stats(&self) -> CopyGateStats {
        CopyGateStats {
            background_wait_ns: self.background_wait_ns.load(Ordering::Relaxed),
            background_quanta: self.background_quanta.load(Ordering::Relaxed),
            background_batch_bytes: self.background_batch_bytes as u64,
        }
    }

    fn poisoned_error(inner: &GateInner) -> Error {
        let detail = inner
            .poison_reason
            .as_deref()
            .unwrap_or("peer-copy graph execution failed or did not confirm drain");
        Error::poisoned(format!("CopyEngineGate poisoned: {detail}"))
    }

    pub fn poison(&self, reason: impl Into<String>) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let newly_poisoned = inner.state.poison();
        inner.clear_bg_timing();
        self.publish_bg_wave_deadline(&inner);
        if inner.poison_reason.is_none() {
            inner.poison_reason = Some(reason.into());
        }
        if newly_poisoned {
            self.changed.notify_all();
        }
    }

    pub fn is_poisoned(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state
            .poisoned
    }

    pub fn set_background_urgent(&self, urgent: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let was_bg_wave = inner.is_background_wave();
        if !urgent {
            inner.bg_wave_deadline = None;
        }
        let armed = inner.state.set_background_urgent(
            urgent,
            self.urgent_streak_limit,
            self.background_streak_limit,
            self.max_bg_deferrals,
        );
        self.sync_and_publish_bg_wave_deadline(&mut inner, was_bg_wave);
        if armed {
            self.changed.notify_all();
        }
    }

    pub fn should_yield_to_offload(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let extra_bg_credits = inner.live_extra_bg_credits();
        inner.state.should_yield_to_offload_with_extra(
            self.urgent_streak_limit,
            self.background_streak_limit,
            extra_bg_credits,
        )
    }

    pub fn enter_peer_graph(self: &Arc<Self>) -> Result<PeerGraphGuard> {
        self.enter_peer_graph_timeout(PEER_GRAPH_GATE_TIMEOUT)
    }

    pub fn enter_peer_graph_timeout(
        self: &Arc<Self>,
        timeout: Duration,
    ) -> Result<PeerGraphGuard> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.state.poisoned {
            return Err(Self::poisoned_error(&inner));
        }
        let was_bg_wave = inner.is_background_wave();
        if inner.state.maybe_arm_offload_wave(
            self.urgent_streak_limit,
            self.background_streak_limit,
            self.max_bg_deferrals,
        ) {
            self.sync_and_publish_bg_wave_deadline(&mut inner, was_bg_wave);
            self.changed.notify_all();
        }
        if inner.state.peer_needs_wait() {
            inner.state.peer_graphs_waiting += 1;
            let deadline = Instant::now() + timeout;
            while !inner.state.poisoned && inner.state.peer_needs_wait() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    inner.state.peer_graphs_waiting =
                        inner.state.peer_graphs_waiting.saturating_sub(1);
                    if inner.state.peer_graphs_waiting == 0 {
                        self.changed.notify_all();
                    }
                    return Err(Error::timeout(format!(
                        "timed out after {timeout:?} waiting for offload Copy Engine batches to drain"
                    )));
                }
                let (guard, wait_res) = self
                    .changed
                    .wait_timeout(inner, remaining)
                    .unwrap_or_else(|e| e.into_inner());
                inner = guard;
                if wait_res.timed_out() && !inner.state.poisoned && inner.state.peer_needs_wait() {
                    continue;
                }
            }
            inner.state.peer_graphs_waiting = inner.state.peer_graphs_waiting.saturating_sub(1);
            if inner.state.poisoned {
                return Err(Self::poisoned_error(&inner));
            }
        }
        inner
            .state
            .enter_peer(self.urgent_streak_limit, self.background_streak_limit);
        if inner.state.background_waiting > 0 {
            inner.bg_wait_peer_started.get_or_insert_with(Instant::now);
            inner.bg_wait_peer_entries = inner.bg_wait_peer_entries.saturating_add(1);
        } else {
            inner.bg_wait_peer_started = None;
            inner.bg_wait_peer_entries = 0;
        }
        Ok(PeerGraphGuard {
            gate: Arc::clone(self),
        })
    }

    fn take_offload_lease(
        &self,
        inner: &mut GateInner,
        priority: OffloadPriority,
    ) -> OffloadBatchGuard<'_> {
        inner.state.take_offload_lease(priority, self.max_bg_deferrals);
        if priority == OffloadPriority::Urgent {
            self.publish_bg_wave_deadline(inner);
        } else {
            self.background_quanta.fetch_add(1, Ordering::Relaxed);
        }
        OffloadBatchGuard {
            gate: self,
            priority,
        }
    }

    pub fn enter_offload_batch(&self, priority: OffloadPriority) -> Result<OffloadBatchGuard<'_>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.state.poisoned {
            return Err(Self::poisoned_error(&inner));
        }
        if inner.state.offload_must_wait(priority) {
            let wait_started = (priority == OffloadPriority::Background).then(Instant::now);
            let was_bg_idle = inner.state.background_waiting == 0;
            inner.state.inc_waiting(priority);
            if priority == OffloadPriority::Urgent {
                self.publish_bg_wave_deadline(&inner);
            }
            if priority == OffloadPriority::Background
                && was_bg_idle
                && inner.state.peer_graphs_active > 0
            {
                inner.bg_wait_peer_started = Some(Instant::now());
                inner.bg_wait_peer_entries = 0;
            }
            while !inner.state.poisoned && inner.state.offload_must_wait(priority) {
                inner = self.changed.wait(inner).unwrap_or_else(|e| e.into_inner());
            }
            inner.state.dec_waiting(priority);
            if priority == OffloadPriority::Background && inner.state.background_waiting == 0 {
                inner.bg_wait_peer_started = None;
                inner.bg_wait_peer_entries = 0;
            }
            if let Some(started) = wait_started {
                let waited = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                self.background_wait_ns.fetch_add(waited, Ordering::Relaxed);
            }
            if inner.state.poisoned {
                return Err(Self::poisoned_error(&inner));
            }
        }
        Ok(self.take_offload_lease(&mut inner, priority))
    }

    pub fn try_enter_offload_batch(
        &self,
        priority: OffloadPriority,
    ) -> Result<Option<OffloadBatchGuard<'_>>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.state.poisoned {
            return Err(Self::poisoned_error(&inner));
        }
        if inner.state.offload_must_wait(priority) {
            return Ok(None);
        }
        Ok(Some(self.take_offload_lease(&mut inner, priority)))
    }

    pub fn would_wait_offload(&self, priority: OffloadPriority) -> Result<bool> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.state.poisoned {
            return Err(Self::poisoned_error(&inner));
        }
        Ok(inner.state.offload_must_wait(priority))
    }
}

/// Active peer-copy graph lease.
#[derive(Debug)]
pub struct PeerGraphGuard {
    gate: Arc<CopyEngineGate>,
}

impl PeerGraphGuard {
    pub fn poison(self, reason: impl Into<String>) {
        self.gate.poison(reason);
        drop(self);
    }
}

impl Drop for PeerGraphGuard {
    fn drop(&mut self) {
        let mut inner = self.gate.inner.lock().unwrap_or_else(|e| e.into_inner());
        let was_bg_wave = inner.is_background_wave();
        let extra_bg_credits = if inner.state.peer_graphs_active <= 1 {
            let elapsed = inner
                .bg_wait_peer_started
                .take()
                .map_or(Duration::ZERO, |started| started.elapsed());
            let entries = std::mem::take(&mut inner.bg_wait_peer_entries);
            if !inner.state.poisoned && inner.state.background_waiting > 0 {
                inner.bg_peer_busy = inner
                    .bg_peer_busy
                    .saturating_add(elapsed)
                    .min(MAX_BG_PEER_BUSY_CREDIT);
                GateInner::extra_bg_credits_for(elapsed, entries)
            } else {
                0
            }
        } else {
            0
        };
        let became_idle = inner.state.exit_peer(
            self.gate.urgent_streak_limit,
            self.gate.background_streak_limit,
            self.gate.max_bg_deferrals,
            extra_bg_credits,
        );
        self.gate
            .sync_and_publish_bg_wave_deadline(&mut inner, was_bg_wave);
        if became_idle {
            self.gate.changed.notify_all();
        }
    }
}

/// Active offload Copy Engine batch lease.
#[derive(Debug)]
pub struct OffloadBatchGuard<'a> {
    gate: &'a CopyEngineGate,
    priority: OffloadPriority,
}

impl OffloadBatchGuard<'_> {
    pub fn should_continue_wave(&self) -> bool {
        if self.priority != OffloadPriority::Background {
            return false;
        }
        let deadline_ns = self.gate.bg_wave_deadline_ns.load(Ordering::Acquire);
        if deadline_ns == 0 {
            return false;
        }
        let now_ns = self
            .gate
            .epoch
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        now_ns < deadline_ns
    }

    pub fn record_continued_quantum(&self) {
        if self.priority == OffloadPriority::Background {
            self.gate.background_quanta.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Drop for OffloadBatchGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.gate.inner.lock().unwrap_or_else(|e| e.into_inner());
        let was_bg_wave = inner.is_background_wave();
        let notify = inner
            .state
            .exit_offload(self.priority, self.gate.max_bg_deferrals);
        if self.priority == OffloadPriority::Background
            && inner.state.background_active == 0
            && !inner.is_background_wave()
        {
            inner.bg_wave_deadline = None;
        }
        self.gate
            .sync_and_publish_bg_wave_deadline(&mut inner, was_bg_wave);
        if notify {
            self.gate.changed.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urgent_yields_after_4_and_background_yields_after_64_or_urgent_pressure() {
        let gate = Arc::new(CopyEngineGate::new());
        let mut inner = gate.inner.lock().unwrap();
        inner.state.urgent_waiting = 1;
        for _ in 0..MAX_PEER_STREAK_URGENT {
            inner.state.enter_peer(4, 64);
            inner.state.exit_peer(4, 64, 2, 0);
        }
        assert_eq!(inner.state.turn, Turn::UrgentOffload);
        drop(inner);

        let gate2 = Arc::new(CopyEngineGate::new());
        gate2.set_background_urgent(true);
        let mut inner2 = gate2.inner.lock().unwrap();
        inner2.state.background_waiting = 1;
        for _ in 0..MAX_PEER_STREAK_URGENT {
            inner2.state.enter_peer(4, 64);
            inner2.state.exit_peer(4, 64, 2, 0);
        }
        assert_eq!(inner2.state.turn, Turn::BackgroundOffload);
    }

    #[test]
    fn poisoning_terminally_blocks_both_peer_and_offload() {
        let gate = Arc::new(CopyEngineGate::new());
        let peer = gate.enter_peer_graph().unwrap();
        peer.poison("unconfirmed drain");
        assert!(gate.is_poisoned());
        assert!(matches!(gate.enter_peer_graph(), Err(Error::Poisoned(_))));
        assert!(matches!(
            gate.enter_offload_batch(OffloadPriority::Urgent),
            Err(Error::Poisoned(_))
        ));
    }
}
