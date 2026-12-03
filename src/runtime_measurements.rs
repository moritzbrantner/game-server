//! Opt-in observations from the authoritative server runtime.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::MutexGuard;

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
    Command,
    Admission,
    Reconnect,
    SchedulerLag,
    RuntimeLockWait,
    RuntimeLockHeld,
    SnapshotEncoding,
    SnapshotPublication,
    TransportEnqueue,
    CheckpointCapture,
    JournalCapture,
    CommitElapsed,
    CommitQueueAge,
    CommitBackpressure,
    ControlQueueWait,
}

impl RuntimeTiming {
    pub const ALL: [Self; 18] = [
        Self::SimulationTick,
        Self::CanonicalSnapshot,
        Self::PlayerProjection,
        Self::Command,
        Self::Admission,
        Self::Reconnect,
        Self::SchedulerLag,
        Self::RuntimeLockWait,
        Self::RuntimeLockHeld,
        Self::SnapshotEncoding,
        Self::SnapshotPublication,
        Self::TransportEnqueue,
        Self::CheckpointCapture,
        Self::JournalCapture,
        Self::CommitElapsed,
        Self::CommitQueueAge,
        Self::CommitBackpressure,
        Self::ControlQueueWait,
    ];
}

/// Counts of distinct events within a window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RuntimeCounter {
    MissedDeadlines,
    LaggedPublications,
    DroppedSnapshotEnqueues,
    DurableFailures,
}

impl RuntimeCounter {
    pub const ALL: [Self; 4] = [
        Self::MissedDeadlines,
        Self::LaggedPublications,
        Self::DroppedSnapshotEnqueues,
        Self::DurableFailures,
    ];
}

/// Depth samples in counts of pending publications or uncommitted ticks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RuntimeQueue {
    SnapshotPublications,
    UncommittedTicks,
}

impl RuntimeQueue {
    pub const ALL: [Self; 2] = [Self::SnapshotPublications, Self::UncommittedTicks];
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DepthSamples {
    pub count: u64,
    pub total: u64,
    pub max: u64,
}

/// A fixed histogram of one operation's durations in a window.
#[derive(Clone, Copy, Debug, Default)]
pub struct DurationSamples {
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
    pub buckets: [u64; RUNTIME_HISTOGRAM_BOUNDS_NS.len() + 1],
}

impl DurationSamples {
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
    timings: [DurationSamples; RuntimeTiming::ALL.len()],
    cpu: [DurationSamples; RuntimeTiming::ALL.len()],
    counters: [u64; RuntimeCounter::ALL.len()],
    queues: [DepthSamples; RuntimeQueue::ALL.len()],
}

impl RuntimeMeasurementWindow {
    pub fn timing(&self, timing: RuntimeTiming) -> DurationSamples {
        self.timings[timing as usize]
    }

    /// Thread CPU time for synchronous work. A zero sample count means no CPU sample was collected.
    pub fn cpu(&self, timing: RuntimeTiming) -> DurationSamples {
        self.cpu[timing as usize]
    }

    pub fn count(&self, counter: RuntimeCounter) -> u64 {
        self.counters[counter as usize]
    }

    pub fn queue(&self, queue: RuntimeQueue) -> DepthSamples {
        self.queues[queue as usize]
    }
}

#[derive(Debug)]
struct Inner {
    start: Instant,
    windows: Mutex<[Option<RuntimeMeasurementWindow>; RETAINED_RUNTIME_WINDOWS]>,
}

impl Inner {
    fn new(start: Instant) -> Self {
        Self {
            start,
            windows: Mutex::new([None; RETAINED_RUNTIME_WINDOWS]),
        }
    }

    fn observe_at(&self, second: u64, update: impl FnOnce(&mut RuntimeMeasurementWindow)) {
        let mut windows = self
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
                timings: [DurationSamples::default(); RuntimeTiming::ALL.len()],
                cpu: [DurationSamples::default(); RuntimeTiming::ALL.len()],
                counters: [0; RuntimeCounter::ALL.len()],
                queues: [DepthSamples::default(); RuntimeQueue::ALL.len()],
            });
        }
        if let Some(window) = slot {
            update(window);
        }
    }
}

/// Optional measurement scope. Sharing a handle aggregates the attached runtimes.
/// It contains numeric observations and never enters a simulation, replay or wire snapshot.
#[derive(Clone, Debug)]
pub struct RuntimeMeasurements {
    scope: Arc<Inner>,
    aggregate: Option<Arc<Inner>>,
}

impl Default for RuntimeMeasurements {
    fn default() -> Self {
        Self {
            scope: Arc::new(Inner::new(Instant::now())),
            aggregate: None,
        }
    }
}

impl RuntimeMeasurements {
    /// Creates a local scope that also contributes to this scope's windows.
    /// Create match scopes directly from the host aggregate.
    pub fn match_scope(&self) -> Self {
        Self {
            scope: Arc::new(Inner::new(self.scope.start)),
            aggregate: Some(Arc::clone(&self.scope)),
        }
    }

    /// Copies the retained non-empty windows in chronological order.
    pub fn snapshot(&self) -> Vec<RuntimeMeasurementWindow> {
        self.snapshot_at(self.scope.start.elapsed().as_secs())
    }

    fn snapshot_at(&self, now: u64) -> Vec<RuntimeMeasurementWindow> {
        let oldest = now.saturating_sub((RETAINED_RUNTIME_WINDOWS - 1) as u64);
        let mut windows: Vec<_> = self
            .scope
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

    pub(crate) fn time_cpu<T>(
        measurements: Option<&Self>,
        timing: RuntimeTiming,
        operation: impl FnOnce() -> T,
    ) -> T {
        let Some(measurements) = measurements else {
            return operation();
        };
        let started = Instant::now();
        let cpu_started = thread_cpu_ns();
        let result = operation();
        let cpu = cpu_started.and_then(|start| thread_cpu_ns()?.checked_sub(start));
        let elapsed = duration_ns(started.elapsed());
        measurements.observe(|window| {
            window.timings[timing as usize].record(elapsed);
            if let Some(cpu) = cpu {
                window.cpu[timing as usize].record(cpu);
            }
        });
        result
    }

    pub(crate) fn record(&self, timing: RuntimeTiming, elapsed: Duration) {
        let nanos = duration_ns(elapsed);
        self.observe(|window| window.timings[timing as usize].record(nanos));
    }

    pub(crate) fn span(&self, timing: RuntimeTiming) -> ElapsedSpan<'_> {
        ElapsedSpan {
            measurements: self,
            timing,
            start: Instant::now(),
        }
    }

    pub(crate) fn increment(&self, counter: RuntimeCounter, count: u64) {
        if count > 0 {
            self.observe(|window| {
                let value = &mut window.counters[counter as usize];
                *value = value.saturating_add(count);
            });
        }
    }

    pub(crate) fn record_depth(&self, queue: RuntimeQueue, depth: u64) {
        self.observe(|window| {
            let samples = &mut window.queues[queue as usize];
            samples.count = samples.count.saturating_add(1);
            samples.total = samples.total.saturating_add(depth);
            samples.max = samples.max.max(depth);
        });
    }

    pub(crate) fn scheduled(&self, deadline: tokio::time::Instant, interval: Duration) {
        let late = tokio::time::Instant::now().saturating_duration_since(deadline);
        self.record(RuntimeTiming::SchedulerLag, late);
        if late >= interval {
            self.increment(RuntimeCounter::MissedDeadlines, 1);
        }
    }

    fn observe(&self, mut update: impl FnMut(&mut RuntimeMeasurementWindow)) {
        let second = self.scope.start.elapsed().as_secs();
        self.scope.observe_at(second, &mut update);
        if let Some(aggregate) = &self.aggregate {
            aggregate.observe_at(second, update);
        }
    }
}

pub(crate) struct ElapsedSpan<'a> {
    measurements: &'a RuntimeMeasurements,
    timing: RuntimeTiming,
    start: Instant,
}

impl Drop for ElapsedSpan<'_> {
    fn drop(&mut self) {
        self.measurements.record(self.timing, self.start.elapsed());
    }
}

fn duration_ns(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(target_os = "linux")]
fn thread_cpu_ns() -> Option<u64> {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    u64::try_from(time.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(time.tv_nsec).ok()?)
}

#[cfg(not(target_os = "linux"))]
fn thread_cpu_ns() -> Option<u64> {
    None
}

/// Releases the runtime mutex before recording how long it was held.
pub(crate) struct MeasuredRuntimeLock<'a, T> {
    // Drop the guard first so recording cannot extend the runtime's lock hold.
    guard: MutexGuard<'a, T>,
    _held: Option<LockHold>,
}

struct LockHold {
    measurements: RuntimeMeasurements,
    start: Instant,
}

impl Drop for LockHold {
    fn drop(&mut self) {
        self.measurements
            .record(RuntimeTiming::RuntimeLockHeld, self.start.elapsed());
    }
}

impl<T> Deref for MeasuredRuntimeLock<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for MeasuredRuntimeLock<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

pub(crate) async fn lock<'a, T>(
    runtime: &'a tokio::sync::Mutex<T>,
    measurements: Option<&RuntimeMeasurements>,
) -> MeasuredRuntimeLock<'a, T> {
    let waiting = measurements.map(|measurements| (measurements, Instant::now()));
    let guard = runtime.lock().await;
    let held = waiting.map(|(measurements, waiting)| {
        let acquired = Instant::now();
        measurements.record(RuntimeTiming::RuntimeLockWait, acquired - waiting);
        LockHold {
            measurements: measurements.clone(),
            start: acquired,
        }
    });
    MeasuredRuntimeLock { guard, _held: held }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_measurement_windows_reuse_slots_without_accepting_stale_samples() {
        let measurements = RuntimeMeasurements::default();
        for second in 0..15 {
            measurements.scope.observe_at(second, |window| {
                window.timings[RuntimeTiming::SimulationTick as usize].record(2_000);
            });
        }
        measurements
            .scope
            .observe_at(4, |_| panic!("retired window"));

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

    #[test]
    fn match_scopes_keep_local_samples_and_contribute_to_the_same_host_windows() {
        let host = RuntimeMeasurements::default();
        let first = host.match_scope();
        let second = host.match_scope();
        assert_eq!(first.scope.start, host.scope.start);
        assert_eq!(second.scope.start, host.scope.start);
        first.record(RuntimeTiming::CommitElapsed, Duration::from_millis(6));
        second.record(RuntimeTiming::CommitElapsed, Duration::from_millis(9));
        first.increment(RuntimeCounter::DurableFailures, 1);
        second.record_depth(RuntimeQueue::UncommittedTicks, 3);

        assert_eq!(
            first.snapshot()[0]
                .timing(RuntimeTiming::CommitElapsed)
                .count,
            1
        );
        assert_eq!(
            first.snapshot()[0]
                .queue(RuntimeQueue::UncommittedTicks)
                .count,
            0
        );
        assert_eq!(
            second.snapshot()[0].count(RuntimeCounter::DurableFailures),
            0
        );
        let combined = host.snapshot()[0];
        assert_eq!(
            combined.timing(RuntimeTiming::CommitElapsed).total_ns,
            15_000_000
        );
        assert_eq!(combined.count(RuntimeCounter::DurableFailures), 1);
        assert_eq!(combined.queue(RuntimeQueue::UncommittedTicks).max, 3);
    }
}
