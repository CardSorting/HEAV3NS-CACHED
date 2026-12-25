// SPDX-License-Identifier: Apache-2.0

//! Transfer rate estimators, copier wait accounting, and restore profitability models.

use std::time::{Duration, Instant};

/// Cold-start prefill rate fallback (tokens/s) before prefill graphs are measured.
pub const INITIAL_PREFILL_RATE: f64 = 8_000.0;
/// Cold-start host DRAM transfer rate seed (~18.6 GiB/s).
pub const INITIAL_MEMORY_RATE: f64 = 20e9;
/// Cold-start staged NVMe disk transfer rate seed (~2.79 GiB/s).
pub const INITIAL_STAGED_DISK_RATE: f64 = 3e9;
/// Cold-start remote pool transfer rate seed (400 MiB/s).
pub const INITIAL_REMOTE_RATE: f64 = 400.0 * 1024.0 * 1024.0;

/// Interval over which a degraded rate doubles back toward its seed without new samples.
const RECOVERY: Duration = Duration::from_secs(10);

/// Storage hierarchy level for restore cost ranking.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Level {
    ThisGpu,
    NeighbourGpu,
    HostDram,
    HostNvme,
    RemoteNvme,
}

impl Level {
    fn index(self) -> usize {
        match self {
            Self::ThisGpu => 0,
            Self::NeighbourGpu => 1,
            Self::HostDram => 2,
            Self::HostNvme => 3,
            Self::RemoteNvme => 4,
        }
    }
}

/// Rolling 3-sample median transfer rate (bytes/s) with exponential recovery toward `seed`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rate {
    seed: f64,
    median: f64,
    samples: [f64; 3],
    count: usize,
    next: usize,
    last: Option<Instant>,
    #[cfg(test)]
    aged: Duration,
}

impl Rate {
    pub fn new(seed: f64) -> Self {
        let seed = if seed.is_finite() && seed > 0.0 {
            seed
        } else {
            1.0
        };
        Self {
            seed,
            median: seed,
            samples: [0.0; 3],
            count: 0,
            next: 0,
            last: None,
            #[cfg(test)]
            aged: Duration::ZERO,
        }
    }

    pub fn seed(&self) -> f64 {
        self.seed
    }

    pub fn observe(&mut self, bytes: u64, elapsed: Duration) {
        let secs = elapsed.as_secs_f64();
        if bytes == 0 || !secs.is_finite() || secs <= 0.0 {
            return;
        }
        let sample = bytes as f64 / secs;
        if !sample.is_finite() || sample <= 0.0 {
            return;
        }
        self.samples[self.next] = sample;
        self.next = (self.next + 1) % 3;
        self.count = (self.count + 1).min(3);
        self.last = Some(Instant::now());
        #[cfg(test)]
        {
            self.aged = Duration::ZERO;
        }
        let mut values = self.samples;
        values[..self.count].sort_by(f64::total_cmp);
        self.median = values[self.count / 2];
    }

    pub fn get(&self) -> f64 {
        match self.last {
            Some(last) if self.median < self.seed => {
                #[cfg(test)]
                let elapsed = last.elapsed().saturating_add(self.aged);
                #[cfg(not(test))]
                let elapsed = last.elapsed();
                (self.median * 2f64.powf(elapsed.as_secs_f64() / RECOVERY.as_secs_f64()))
                    .min(self.seed)
            }
            _ => self.median,
        }
    }

    /// Hold a degraded estimate at its current median while a probe transfer is in flight.
    pub fn started(&mut self) {
        if self.median < self.seed {
            self.last = Some(Instant::now());
            #[cfg(test)]
            {
                self.aged = Duration::ZERO;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn age(&mut self, by: Duration) {
        if self.last.is_some() {
            self.aged = self.aged.saturating_add(by);
        }
    }
}

/// Pool restore levels paired with their metric labels.
pub const POOL_LEVELS: [(Level, &str); 4] = [
    (Level::NeighbourGpu, "neighbour_gpu"),
    (Level::HostDram, "host_dram"),
    (Level::HostNvme, "host_nvme"),
    (Level::RemoteNvme, "remote_nvme"),
];

/// Tracks active transfer bandwidth across all five storage levels.
#[derive(Clone, Debug, PartialEq)]
pub struct TierRanking {
    rates: [Rate; 5],
}

impl Default for TierRanking {
    fn default() -> Self {
        Self {
            rates: [
                Rate::new(INITIAL_MEMORY_RATE),
                Rate::new(INITIAL_MEMORY_RATE),
                Rate::new(INITIAL_MEMORY_RATE),
                Rate::new(INITIAL_STAGED_DISK_RATE),
                Rate::new(INITIAL_REMOTE_RATE),
            ],
        }
    }
}

impl TierRanking {
    pub fn observe(&mut self, level: Level, bytes: u64, elapsed: Duration) {
        if level != Level::ThisGpu {
            self.rates[level.index()].observe(bytes, elapsed);
        }
    }

    pub fn started(&mut self, level: Level) {
        self.rates[level.index()].started();
    }

    pub fn part_seconds(&self, level: Level, bytes: u64) -> f64 {
        bytes as f64 / self.rates[level.index()].get()
    }

    pub fn rate(&self, level: Level) -> f64 {
        self.rates[level.index()].get()
    }

    pub fn rates(&self) -> [f64; 4] {
        POOL_LEVELS.map(|(level, _)| self.rates[level.index()].get())
    }

    pub fn is_degraded(&self, level: Level) -> bool {
        let rate = &self.rates[level.index()];
        rate.get() < rate.seed
    }
}

/// Accumulates non-overlapping wall time spent with at least one copier job in
/// flight alongside the sum of per-job active durations so multi-window stores
/// exclude copier queue wait, execution-gate wait, and host poll lag without
/// double-counting concurrent windows.
#[derive(Default, Debug)]
pub struct CopierWaitTracker {
    in_flight: usize,
    busy_since: Option<Instant>,
    wall: Duration,
    active: Duration,
    reported_active: bool,
    missing_active: bool,
}

impl CopierWaitTracker {
    pub fn on_submit(&mut self) {
        if self.in_flight == 0 {
            self.busy_since = Some(Instant::now());
        }
        self.in_flight += 1;
    }

    pub fn on_reply(&mut self, ok: bool, active_elapsed: Option<Duration>) {
        self.in_flight = self.in_flight.saturating_sub(1);
        if self.in_flight == 0
            && let Some(since) = self.busy_since.take()
        {
            self.wall = self.wall.saturating_add(since.elapsed());
        }
        if ok {
            match active_elapsed {
                Some(active) => {
                    self.active = self.active.saturating_add(active);
                    self.reported_active = true;
                }
                None => {
                    self.missing_active = true;
                }
            }
        }
    }

    /// Wall wait attributable to copier queuing, execution-gate blocking, or
    /// host poll lag. Returns zero unless every successful job reported `active_elapsed`.
    pub fn excluded_wait(&self) -> Duration {
        if self.reported_active && !self.missing_active {
            self.wall.saturating_sub(self.active)
        } else {
            Duration::ZERO
        }
    }
}

/// Admission restore profitability and wait-budget helpers.
pub struct RestoreProfitability;

impl RestoreProfitability {
    /// A restore is worthwhile when its active transfer duration is strictly less
    /// than half of the saved GPU prefill duration.
    pub fn worth_restore(transfer_seconds: f64, saved_prefill_seconds: f64) -> bool {
        transfer_seconds >= 0.0
            && saved_prefill_seconds > 0.0
            && transfer_seconds < 0.5 * saved_prefill_seconds
    }

    /// Remaining wait budget (in seconds) before `wait + transfer >= 0.5 * saved_prefill`.
    /// Returns `None` when the restore is no longer profitable.
    pub fn wait_budget_remaining(
        waited_seconds: f64,
        transfer_seconds: f64,
        saved_prefill_seconds: f64,
    ) -> Option<f64> {
        let cap = 0.5 * saved_prefill_seconds;
        let used = waited_seconds + transfer_seconds;
        (used < cap).then_some(cap - used)
    }

    /// Cold fallback prefill duration in seconds for `tokens` at [`INITIAL_PREFILL_RATE`].
    pub fn cold_prefill_seconds(tokens: u64) -> f64 {
        tokens as f64 / INITIAL_PREFILL_RATE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_use_recent_completed_transfers_and_ignore_empty_samples() {
        let mut rate = Rate::new(1000.0);
        rate.observe(0, Duration::from_secs(1));
        rate.observe(500, Duration::ZERO);
        assert_eq!(rate.get(), 1000.0);
        for bytes in [4000, 1000, 100_000, 2000] {
            rate.observe(bytes, Duration::from_secs(1));
        }
        assert_eq!(rate.get(), 2000.0);
    }

    #[test]
    fn a_slow_rate_recovers_toward_its_seed_without_new_samples() {
        let mut rate = Rate::new(3000.0);
        rate.observe(100, Duration::from_secs(1));
        assert!((rate.get() - 100.0).abs() < 1.0);
        rate.age(RECOVERY * 2);
        assert!((rate.get() - 400.0).abs() < 1.0);
        rate.age(RECOVERY * 10);
        assert_eq!(rate.get(), 3000.0);
    }

    #[test]
    fn profitability_enforces_half_prefill_threshold() {
        assert!(RestoreProfitability::worth_restore(0.49, 1.0));
        assert!(!RestoreProfitability::worth_restore(0.50, 1.0));
        assert!(!RestoreProfitability::worth_restore(0.1, 0.0));
        let rem = RestoreProfitability::wait_budget_remaining(0.1, 0.2, 1.0).unwrap();
        assert!((rem - 0.2).abs() < 1e-9);
        assert!(RestoreProfitability::wait_budget_remaining(0.3, 0.2, 1.0).is_none());
    }

    #[test]
    fn copier_wait_tracker_measures_wall_union_minus_active() {
        let mut tracker = CopierWaitTracker::default();
        tracker.on_submit();
        std::thread::sleep(Duration::from_millis(20));
        tracker.on_submit();
        std::thread::sleep(Duration::from_millis(20));
        tracker.on_reply(true, Some(Duration::from_millis(2)));
        tracker.on_reply(true, Some(Duration::from_millis(3)));
        let excluded = tracker.excluded_wait();
        assert!(excluded >= Duration::from_millis(25));
    }
}
