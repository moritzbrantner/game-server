//! Opt-in elapsed-time observations from the authoritative server runtime.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A reader can inspect up to five one-second windows, including the current one.
pub const RETAINED_RUNTIME_WINDOWS: usize = 5;

/// Inclusive elapsed-nanosecond histogram bounds. The last bucket is above the last bound.
pub const RUNTIME_HISTOGRAM_BOUNDS_NS: [u64; 7] = [
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
];

/// Operations observed at the server's own boundaries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RuntimeTiming {
    SimulationTick,
    CanonicalSnapshot,
    PlayerProjection,
}

impl RuntimeTiming {
    pub const ALL: [Self; 3] = [
        Self::SimulationTick,
        Self::CanonicalSnapshot,
        Self::PlayerProjection,
    ];
}

/// A fixed histogram of one operation's elapsed time in a window.
#[derive(Clone, Copy, Debug, Default)]
pub struct ElapsedSamples {
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
    pub buckets: [u64; RUNTIME_HISTOGRAM_BOUNDS_NS.len() + 1],
}

impl ElapsedSamples {
    fn record(&mut self, nanos: u64) {
        self.count = self.count.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(nanos);
        self.max_ns = self.max_ns.max(nanos);
        let bucket = RUNTIME_HISTOGRAM_BOUNDS_NS.partition_point(|&bound| nanos > bound);
        self.buckets[bucket] = self.buckets[bucket].saturating_add(1);
    }
}

/// An observed second relative to the collector's monotonic start.
#[derive(Clone, Copy, Debug)]
pub struct RuntimeMeasurementWindow {
    pub second: u64,
    timings: [ElapsedSamples; RuntimeTiming::ALL.len()],
}

impl RuntimeMeasurementWindow {
    pub fn timing(&self, timing: RuntimeTiming) -> ElapsedSamples {
        self.timings[timing as usize]
    }
}

#[derive(Debug)]
struct Inner {
    start: Instant,
    windows: Mutex<[Option<RuntimeMeasurementWindow>; RETAINED_RUNTIME_WINDOWS]>,
}

/// Optional measurement scope. Sharing a handle aggregates the attached runtimes.
/// It contains elapsed times and never enters a simulation, replay or wire snapshot.
#[derive(Clone, Debug)]
pub struct RuntimeMeasurements(Arc<Inner>);

impl Default for RuntimeMeasurements {
    fn default() -> Self {
        Self(Arc::new(Inner {
            start: Instant::now(),
            windows: Mutex::new([None; RETAINED_RUNTIME_WINDOWS]),
        }))
    }
}

impl RuntimeMeasurements {
    /// Copies the retained non-empty windows in chronological order.
    pub fn snapshot(&self) -> Vec<RuntimeMeasurementWindow> {
        self.snapshot_at(self.0.start.elapsed().as_secs())
    }

    fn snapshot_at(&self, now: u64) -> Vec<RuntimeMeasurementWindow> {
        let oldest = now.saturating_sub((RETAINED_RUNTIME_WINDOWS - 1) as u64);
        let mut windows: Vec<_> = self
            .0
            .windows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .flatten()
            .filter(|window| (oldest..=now).contains(&window.second))
            .copied()
            .collect();
        windows.sort_unstable_by_key(|window| window.second);
        windows
    }

    pub(crate) fn time<T>(
        measurements: Option<&Self>,
        timing: RuntimeTiming,
        operation: impl FnOnce() -> T,
    ) -> T {
        let Some(measurements) = measurements else {
            return operation();
        };
        let start = Instant::now();
        let result = operation();
        measurements.record(timing, start.elapsed());
        result
    }

    pub(crate) fn record(&self, timing: RuntimeTiming, elapsed: Duration) {
        let now = self.0.start.elapsed().as_secs();
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.record_at(now, timing, nanos);
    }

    fn record_at(&self, second: u64, timing: RuntimeTiming, nanos: u64) {
        let mut windows = self
            .0
            .windows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let index = (second % RETAINED_RUNTIME_WINDOWS as u64) as usize;
        let slot = &mut windows[index];
        if slot.is_some_and(|window| window.second > second) {
            return;
        }
        if slot.is_none_or(|window| window.second != second) {
            *slot = Some(RuntimeMeasurementWindow {
                second,
                timings: [ElapsedSamples::default(); RuntimeTiming::ALL.len()],
            });
        }
        if let Some(window) = slot {
            window.timings[timing as usize].record(nanos);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_measurement_windows_reuse_slots_without_accepting_stale_samples() {
        let measurements = RuntimeMeasurements::default();
        for second in 0..15 {
            measurements.record_at(second, RuntimeTiming::SimulationTick, 2_000);
        }
        measurements.record_at(4, RuntimeTiming::SimulationTick, 50_000);

        let windows = measurements.snapshot_at(14);
        assert_eq!(windows.len(), RETAINED_RUNTIME_WINDOWS);
        assert_eq!(windows.first().unwrap().second, 10);
        assert_eq!(windows.last().unwrap().second, 14);
        let latest = windows
            .last()
            .unwrap()
            .timing(RuntimeTiming::SimulationTick);
        assert_eq!(latest.count, 1);
        assert_eq!(latest.total_ns, 2_000);
        assert_eq!(latest.buckets[1], 1);
    }
}
