//! Pipelined durable commits (ADR 0016): the tick loop keeps simulating while
//! one commit is in flight, within a bounded window, and publishes a tick only
//! after the batch carrying it is durable, or, under
//! [`DurablePublication::Immediate`] (ADR 0018), as soon as it is simulated.
use super::HostedMatch;
use crate::connection::{
    SnapshotPublication, committed_snapshot_publication, snapshot_publication,
};
use crate::runtime_measurements::{
    self, RuntimeCounter, RuntimeMeasurements, RuntimeQueue, RuntimeTiming,
};
use crate::{
    DurablePublication, GameSimulation, MatchId, MatchRuntime, PersistenceError,
    SimulationSnapshot, SnapshotCommitBatch, SnapshotPersistence, SnapshotScope,
};
use std::time::Instant;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::{Mutex, broadcast},
    time::MissedTickBehavior,
};

/// Whether a durable match holds simulation that is not yet committed.
/// Updated under the runtime lock, so a lock holder reads a consistent value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DurableWindow {
    /// Every advanced tick is durable and no commit is in flight.
    Empty,
    /// A commit is in flight or advanced ticks await the next batch.
    Open,
    /// A commit failed, timed out or was abandoned; the writer is fenced.
    Failed,
}

struct CapturedBatch {
    batch: SnapshotCommitBatch,
    /// The frames released when the batch commits; `None` under immediate
    /// publication, which already published every tick of the batch.
    publication: Option<SnapshotPublication>,
    /// Replay length at capture: the records the batch made durable.
    replay_end: usize,
}

type Completion = (Result<(), PersistenceError>, CapturedBatch);
type InFlight = Pin<Box<dyn Future<Output = Completion> + Send>>;

struct Pipeline<S: GameSimulation> {
    id: MatchId,
    runtime: Arc<Mutex<MatchRuntime<S>>>,
    snapshots: broadcast::Sender<SnapshotPublication>,
    owner: Weak<HostedMatch<S>>,
    measurements: Option<RuntimeMeasurements>,
    persistence: SnapshotPersistence,
    window_ticks: u64,
    /// Replay index of the first record not yet carried by a batch.
    cursor: usize,
    committed_tick: u64,
    latest_tick: u64,
    in_flight: Option<InFlight>,
    /// The canonical snapshot of `latest_tick` while no batch carries it yet: a commit
    /// that lands starts the next batch from it at once (no second encode).
    pending_snapshot: Option<SimulationSnapshot>,
    queued_since: Option<Instant>,
    /// Encoded bytes of the last batch's checkpoint and publication, and the
    /// journal bytes the last tick added: the estimate that keeps a pending
    /// batch inside `max_batch_bytes` before it is captured.
    fixed_bytes: usize,
    pending_journal_bytes: usize,
    last_growth: usize,
}

impl<S: GameSimulation> Pipeline<S> {
    fn immediate(&self) -> bool {
        self.persistence.publication == DurablePublication::Immediate
    }
    /// Publishes a just-simulated tick without waiting for its commit, as a
    /// host without persistence does: shared frames are encoded now,
    /// player-scoped connections project the live runtime. Encoding failures
    /// are reported and skipped there too; they are not durability failures.
    fn publish_now(&self, scope: SnapshotScope, snapshot: &SimulationSnapshot) {
        let publication = match scope {
            SnapshotScope::PlayerScoped => Ok(SnapshotPublication::PlayerScoped),
            SnapshotScope::Shared => {
                snapshot_publication(scope, snapshot.clone(), self.measurements.as_ref())
            }
        };
        match publication {
            Ok(publication) => RuntimeMeasurements::time(
                self.measurements.as_ref(),
                RuntimeTiming::SnapshotPublication,
                || {
                    let _ = self.snapshots.send(publication);
                },
            ),
            Err(error) => eprintln!("snapshot encoding failed for match {}: {error}", self.id),
        }
    }
    fn dirty(&self) -> bool {
        self.in_flight.is_some() || self.latest_tick > self.committed_tick
    }
    fn hosted(&self) -> Option<Arc<HostedMatch<S>>> {
        self.owner.upgrade()
    }
    fn retired(&self) -> bool {
        self.hosted()
            .is_none_or(|hosted| hosted.retired.load(Ordering::Acquire))
    }
    /// Call with the runtime lock held.
    fn report_window(&self) {
        if let Some(hosted) = self.hosted() {
            hosted.window.send_replace(if self.dirty() {
                DurableWindow::Open
            } else {
                DurableWindow::Empty
            });
        }
    }
    /// Whether the tick loop must wait for the in-flight commit before
    /// advancing: the tick or byte bound of the uncommitted window is reached.
    /// The byte estimate reserves two ticks of growth: the tick about to run
    /// and the one that captures the next batch right after this commit lands.
    fn window_full(&self) -> bool {
        self.in_flight.is_some()
            && (self.latest_tick.saturating_sub(self.committed_tick) >= self.window_ticks
                || self
                    .pending_journal_bytes
                    .saturating_add(self.last_growth.saturating_mul(2))
                    .saturating_add(self.fixed_bytes)
                    > self.persistence.max_batch_bytes)
    }
}

impl<S: GameSimulation> Drop for Pipeline<S> {
    /// Cancellation (host stop, abort) or a panic with uncommitted simulation
    /// leaves the writer fenced, exactly like a failed commit.
    fn drop(&mut self) {
        if !self.dirty() {
            return;
        }
        if let Some(hosted) = self.hosted() {
            hosted.window.send_replace(DurableWindow::Failed);
        }
        if let Ok(mut runtime) = self.runtime.try_lock() {
            runtime.fail_persistence();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let runtime = Arc::clone(&self.runtime);
            handle.spawn(async move { runtime.lock().await.fail_persistence() });
        }
    }
}

impl<S: GameSimulation> Pipeline<S> {
    /// Captures the batch of every tick since the last one at the current
    /// tick boundary, then starts its commit. Runtime lock held.
    fn start_commit(
        &mut self,
        runtime: &MatchRuntime<S>,
        snapshot: SimulationSnapshot,
    ) -> Result<(), PersistenceError> {
        if let Some(measurements) = &self.measurements
            && let Some(since) = self.queued_since.take()
        {
            measurements.record(RuntimeTiming::CommitQueueAge, since.elapsed());
        }
        let failure = |error: &dyn std::fmt::Display| PersistenceError::new(error.to_string());
        let limit = self.persistence.max_batch_bytes;
        let snapshot_limit = self.persistence.max_checkpoint_snapshot_bytes;
        if snapshot.payload.len() > snapshot_limit {
            return Err(PersistenceError::new(format!(
                "canonical checkpoint snapshot of {} bytes exceeds configured limit of {snapshot_limit}",
                snapshot.payload.len()
            )));
        }
        let (checkpoint, checkpoint_bytes) = RuntimeMeasurements::time_cpu(
            self.measurements.as_ref(),
            RuntimeTiming::CheckpointCapture,
            || runtime.checkpoint_image(snapshot.clone()),
        )
        .map_err(|error| failure(&error))?;
        let (journal, journal_bytes) = RuntimeMeasurements::time_cpu(
            self.measurements.as_ref(),
            RuntimeTiming::JournalCapture,
            || runtime.replay_suffix(self.cursor, limit),
        )
        .map_err(|error| failure(&error))?;
        let remaining = limit
            .checked_sub(journal_bytes)
            .and_then(|left| left.checked_sub(checkpoint_bytes))
            .ok_or_else(|| {
                PersistenceError::new("persistence batch exceeds configured byte limit")
            })?;
        // Immediate publication already sent every tick of the batch: the
        // batch carries no frames and the byte limit bounds storage only.
        let publication = if self.immediate() {
            None
        } else {
            Some(
                committed_snapshot_publication(
                    runtime,
                    snapshot.clone(),
                    checkpoint
                        .sessions
                        .sessions
                        .iter()
                        .map(|session| session.player_id),
                    remaining,
                )
                .map_err(PersistenceError::new)?,
            )
        };
        self.pending_snapshot = None;
        self.fixed_bytes = checkpoint_bytes + publication.as_ref().map_or(0, publication_bytes);
        self.pending_journal_bytes = 0;
        self.last_growth = 0;
        self.cursor = runtime.replay_len();
        let captured = CapturedBatch {
            batch: SnapshotCommitBatch {
                match_id: self.id.clone(),
                snapshot,
                journal,
                checkpoint,
            },
            publication,
            replay_end: self.cursor,
        };
        let persistence = self.persistence.clone();
        let measurements = self.measurements.clone();
        self.in_flight = Some(Box::pin(async move {
            let _elapsed = measurements
                .as_ref()
                .map(|one| one.span(RuntimeTiming::CommitElapsed));
            let result = persistence.commit(&captured.batch).await;
            (result, captured)
        }));
        Ok(())
    }

    /// Settles a finished commit. Returns false when the tick loop must end.
    async fn finish(&mut self, (result, captured): Completion) -> bool {
        let lock = Arc::clone(&self.runtime);
        let mut runtime = runtime_measurements::lock(&lock, self.measurements.as_ref()).await;
        if let Err(error) = result {
            self.fail(&mut runtime, &error);
            return false;
        }
        let checkpoint = captured.batch.checkpoint;
        self.cursor = runtime.rebase_committed_checkpoint(&checkpoint, captured.replay_end);
        self.committed_tick = checkpoint.current_tick;
        let Some(hosted) = self.hosted() else {
            return false;
        };
        *hosted
            .committed_checkpoint
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(checkpoint);
        self.report_window();
        if hosted.retired.load(Ordering::Acquire) {
            // Retirement settles the in-flight commit but publishes nothing.
            return false;
        }
        if let Some(publication) = captured.publication {
            RuntimeMeasurements::time(
                self.measurements.as_ref(),
                RuntimeTiming::SnapshotPublication,
                || {
                    let _ = self.snapshots.send(publication);
                },
            );
        }
        self.start_pending(&mut runtime)
    }

    /// A frozen, still-hosted match (empty-match suspension) commits the ticks
    /// it advanced before freezing, so its window can drain to empty. Retired
    /// matches discard them instead. Returns false when the tick loop must end.
    fn flush_if_frozen(&mut self, runtime: &mut MatchRuntime<S>) -> bool {
        if !runtime.is_frozen() {
            return true;
        }
        self.start_pending(runtime)
    }

    /// Starts the batch of the ticks advanced while the last commit ran as soon
    /// as it lands, at the current tick boundary, instead of at the next tick:
    /// a durable outcome then waits for at most the rest of the commit in flight
    /// and one more. Retired matches discard those ticks instead. Runtime lock
    /// held. Returns false when the tick loop must end.
    fn start_pending(&mut self, runtime: &mut MatchRuntime<S>) -> bool {
        if self.in_flight.is_some() || self.latest_tick <= self.committed_tick || self.retired() {
            return true;
        }
        let snapshot = match self
            .pending_snapshot
            .take()
            .filter(|snapshot| snapshot.tick == runtime.current_tick())
        {
            Some(snapshot) => Ok(snapshot),
            None => runtime
                .snapshot()
                .map_err(|error| PersistenceError::new(error.to_string())),
        };
        let started = snapshot.and_then(|snapshot| self.start_commit(runtime, snapshot));
        match started {
            Ok(()) => {
                self.report_window();
                true
            }
            Err(error) => {
                self.fail(runtime, &error);
                false
            }
        }
    }

    /// One scheduled tick: wait for the in-flight commit if the window is
    /// full, advance, then start a commit unless one is still in flight.
    /// Returns false when the tick loop must end.
    async fn tick(&mut self, deadline: tokio::time::Instant, interval: Duration) -> bool {
        if self.window_full() {
            // Serial backpressure: the window is full.
            let measurements = self.measurements.clone();
            let waiting = measurements
                .as_ref()
                .map(|one| one.span(RuntimeTiming::CommitBackpressure));
            let completion = self.next_completion().await;
            drop(waiting);
            if !self.finish(completion).await {
                return false;
            }
        }
        if let Some(measurements) = &self.measurements {
            measurements.scheduled(deadline, interval);
        }
        let lock = Arc::clone(&self.runtime);
        let mut runtime = runtime_measurements::lock(&lock, self.measurements.as_ref()).await;
        if runtime.is_frozen() {
            return self.flush_if_frozen(&mut runtime);
        }
        let scope = runtime.snapshot_scope();
        let immediate = self.immediate();
        let advanced = runtime
            .advance_tick()
            .map_err(|error| PersistenceError::new(error.to_string()));
        let result = advanced.and_then(|snapshot| {
            self.latest_tick = snapshot.tick;
            if immediate {
                // Published before its batch is captured or committed (ADR
                // 0018); a failure below still fences the writer.
                self.publish_now(scope, &snapshot);
            }
            if let Some(measurements) = &self.measurements {
                self.queued_since.get_or_insert_with(Instant::now);
                measurements.record_depth(
                    RuntimeQueue::UncommittedTicks,
                    self.latest_tick.saturating_sub(self.committed_tick),
                );
            }
            if self.in_flight.is_none() {
                return self.start_commit(&runtime, snapshot);
            }
            let pending = runtime
                .replay_suffix_bytes(self.cursor)
                .map_err(|error| PersistenceError::new(error.to_string()))?;
            self.last_growth = pending.saturating_sub(self.pending_journal_bytes);
            self.pending_journal_bytes = pending;
            self.pending_snapshot = Some(snapshot);
            Ok(())
        });
        if let Err(error) = result {
            self.fail(&mut runtime, &error);
            return false;
        }
        self.report_window();
        true
    }

    async fn next_completion(&mut self) -> Completion {
        let Some(in_flight) = self.in_flight.as_mut() else {
            return std::future::pending().await;
        };
        let completion = in_flight.await;
        self.in_flight = None;
        completion
    }

    /// Fences the writer, closes its connections and publishes nothing more:
    /// recovery resumes at the last committed tick.
    fn fail(&mut self, runtime: &mut MatchRuntime<S>, error: &PersistenceError) {
        if let Some(measurements) = &self.measurements {
            measurements.increment(RuntimeCounter::DurableFailures, 1);
        }
        runtime.fail_persistence();
        self.in_flight = None;
        if let Some(hosted) = self.hosted() {
            hosted.window.send_replace(DurableWindow::Failed);
            let _ = hosted.shutdown.send(());
        }
        eprintln!(
            "persistence_commit_failed match={} tick={} committed_tick={} error={error}",
            self.id,
            runtime.current_tick(),
            self.committed_tick
        );
        // Already fenced: the drop guard has nothing left to do.
        self.committed_tick = self.latest_tick;
    }
}

fn publication_bytes(publication: &SnapshotPublication) -> usize {
    match publication {
        SnapshotPublication::Shared(frame) => frame.len(),
        SnapshotPublication::PlayerScoped => 0,
        SnapshotPublication::CommittedPlayers(frames) => frames.values().map(|f| f.len()).sum(),
    }
}

/// The durable tick loop of one match. Host stop aborts it (the in-flight
/// commit is cancelled and the writer fenced); match shutdown (retirement)
/// lets it settle the in-flight commit first, publishing nothing more.
pub(super) fn run<S: GameSimulation>(
    id: MatchId,
    hosted: &Arc<HostedMatch<S>>,
    stop: broadcast::Receiver<()>,
    tick_hz: u16,
    persistence: SnapshotPersistence,
) -> impl Future<Output = ()> + Send + 'static {
    let pipeline = Pipeline {
        id,
        runtime: Arc::clone(&hosted.runtime),
        snapshots: hosted.snapshots.clone(),
        owner: Arc::downgrade(hosted),
        measurements: hosted.measurements.clone(),
        window_ticks: persistence.max_uncommitted_ticks(tick_hz),
        persistence,
        cursor: hosted.initial_replay_len,
        committed_tick: 0,
        latest_tick: 0,
        in_flight: None,
        pending_snapshot: None,
        queued_since: None,
        fixed_bytes: 0,
        pending_journal_bytes: 0,
        last_growth: 0,
    };
    run_pipeline(pipeline, stop, hosted.shutdown.subscribe(), tick_hz)
}

async fn run_pipeline<S: GameSimulation>(
    mut pipeline: Pipeline<S>,
    mut stop: broadcast::Receiver<()>,
    mut shutdown: broadcast::Receiver<()>,
    tick_hz: u16,
) {
    // The initial runtime state is the application's durable basis.
    let current_tick = pipeline.runtime.lock().await.current_tick();
    pipeline.committed_tick = current_tick;
    pipeline.latest_tick = current_tick;
    let interval = Duration::from_micros(1_000_000 / u64::from(tick_hz));
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let in_flight = pipeline.in_flight.is_some();
        tokio::select! {
            biased;
            _ = stop.recv() => return,
            _ = shutdown.recv() => {
                if in_flight {
                    let completion = pipeline.next_completion().await;
                    pipeline.finish(completion).await;
                }
                return;
            }
            completion = pipeline.next_completion(), if in_flight => {
                if !pipeline.finish(completion).await {
                    return;
                }
            }
            deadline = ticker.tick() => {
                if !pipeline.tick(deadline, interval).await {
                    return;
                }
            }
        }
    }
}
