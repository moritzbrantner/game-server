//! Optional immutable commit boundary between authoritative ticks and publication.
use crate::{MatchId, RecoveryImage, ReplayLog, SimulationSnapshot};
use std::{error::Error, fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistenceError(String);
impl PersistenceError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}
impl fmt::Display for PersistenceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}
impl Error for PersistenceError {}

/// Immutable state and authoritative replay records of every tick since the
/// previous committed batch. `journal` is the replay suffix since that batch;
/// `snapshot` and `checkpoint` are taken at the batch's last tick, which may be
/// several ticks after the previous batch while a commit was in flight
/// (ADR 0016). The checkpoint also carries reconnect/session and per-lane
/// sequence metadata. Database fencing, grant deduplication and
/// uncertain-commit resolution belong to the consumer.
#[derive(Debug)]
pub struct SnapshotCommitBatch {
    pub match_id: MatchId,
    pub snapshot: SimulationSnapshot,
    pub journal: ReplayLog,
    pub checkpoint: RecoveryImage,
}

pub type SnapshotCommitFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), PersistenceError>> + Send + 'a>>;

pub trait SnapshotCommitter: Send + Sync + 'static {
    /// Returns success only after the required durable commit. No live runtime is
    /// exposed. The future must propagate cancellation to any owned I/O or workers;
    /// it is dropped on deadline or lifecycle cancellation. Never block the executor.
    /// At most one commit per match is in flight; batches arrive in tick order.
    fn commit<'a>(&'a self, batch: &'a SnapshotCommitBatch) -> SnapshotCommitFuture<'a>;
}

/// Default bound on simulation that may run ahead of the last durable commit
/// (owner decision 2026-12-02: adjustable, one second or longer).
pub const DEFAULT_MAX_UNCOMMITTED: Duration = Duration::from_secs(1);

/// Default limit on the canonical snapshot payload a committed checkpoint
/// carries. It is independent of the 64 KiB client snapshot wire limit
/// (`MAX_SNAPSHOT_PAYLOAD_BYTES`): the canonical recovery snapshot grows with
/// the whole match, client frames stay player-scoped. Every batch is still
/// bounded by `max_batch_bytes` as well.
pub const DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES: usize = 8 * 1024 * 1024;

/// When a durable match publishes a tick to its clients.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DurablePublication {
    /// A tick is published only after the batch carrying it commits, so no
    /// client ever sees an uncommitted tick (ADR 0012, ADR 0016). The default.
    #[default]
    AfterCommit,
    /// Every tick is published as soon as it is simulated, as a host without
    /// persistence does, while its batch commits asynchronously (ADR 0018).
    /// Batches still reach the committer in tick order, one in flight; the
    /// uncommitted window and byte limits still stall the tick loop, now
    /// bounding memory rather than visibility; a failed commit still fences
    /// the writer. Clients may therefore have seen ticks that a crash or a
    /// failed commit loses: recovery resumes at the last committed tick.
    Immediate,
}

#[derive(Clone)]
pub struct SnapshotPersistence {
    pub(crate) service: Arc<dyn SnapshotCommitter>,
    pub(crate) timeout: Duration,
    pub(crate) max_batch_bytes: usize,
    pub(crate) max_uncommitted: Duration,
    pub(crate) max_checkpoint_snapshot_bytes: usize,
    pub(crate) publication: DurablePublication,
}
impl SnapshotPersistence {
    /// Uses [`DEFAULT_MAX_UNCOMMITTED`]; see [`Self::with_max_uncommitted`].
    pub fn new(
        service: Arc<dyn SnapshotCommitter>,
        timeout: Duration,
        max_batch_bytes: usize,
    ) -> Result<Self, PersistenceError> {
        if max_batch_bytes == 0 {
            return Err(PersistenceError::new(
                "persistence byte limit must be nonzero",
            ));
        }
        if timeout.is_zero() {
            return Err(PersistenceError::new("persistence timeout must be nonzero"));
        }
        Ok(Self {
            service,
            timeout,
            max_batch_bytes,
            max_uncommitted: DEFAULT_MAX_UNCOMMITTED,
            max_checkpoint_snapshot_bytes: DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES,
            publication: DurablePublication::AfterCommit,
        })
    }

    /// Selects when ticks are published (default
    /// [`DurablePublication::AfterCommit`]). [`DurablePublication::Immediate`]
    /// publishes each tick without waiting for its commit; see its
    /// documentation and ADR 0018 for what recovery then means.
    pub fn with_publication(mut self, publication: DurablePublication) -> Self {
        self.publication = publication;
        self
    }

    pub fn publication(&self) -> DurablePublication {
        self.publication
    }

    /// Limits the canonical snapshot payload of each committed checkpoint
    /// (default [`DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES`]). A batch whose
    /// canonical snapshot exceeds it fails closed before storage is called,
    /// exactly like an exceeded `max_batch_bytes`. Rejects zero and values
    /// above [`crate::MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES`], the most the
    /// replay and recovery formats decode.
    pub fn with_max_checkpoint_snapshot_bytes(
        mut self,
        bytes: usize,
    ) -> Result<Self, PersistenceError> {
        if bytes == 0 || bytes > crate::MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES {
            return Err(PersistenceError::new(format!(
                "checkpoint snapshot limit must be between 1 and {} bytes",
                crate::MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES
            )));
        }
        self.max_checkpoint_snapshot_bytes = bytes;
        Ok(self)
    }

    pub fn max_checkpoint_snapshot_bytes(&self) -> usize {
        self.max_checkpoint_snapshot_bytes
    }

    /// Bounds how far a match may simulate ahead of its last durable commit
    /// while one commit is in flight: `ceil(window × tick_hz)` ticks, at least
    /// one (the tick being committed). When that many ticks are uncommitted,
    /// or the next batch would exceed `max_batch_bytes`, the tick loop waits
    /// for the in-flight commit (serial backpressure). `Duration::ZERO` keeps
    /// strictly serial commits. Under [`DurablePublication::AfterCommit`]
    /// command and publication latency grows by at most this window and
    /// nothing uncommitted is ever published; under
    /// [`DurablePublication::Immediate`] it bounds only the memory held for
    /// uncommitted ticks.
    pub fn with_max_uncommitted(mut self, window: Duration) -> Self {
        self.max_uncommitted = window;
        self
    }

    pub fn max_uncommitted(&self) -> Duration {
        self.max_uncommitted
    }

    /// The window in ticks of a match running at `tick_hz`.
    pub fn max_uncommitted_ticks(&self, tick_hz: u16) -> u64 {
        let ticks = self
            .max_uncommitted
            .as_nanos()
            .saturating_mul(u128::from(tick_hz))
            .div_ceil(1_000_000_000);
        u64::try_from(ticks).unwrap_or(u64::MAX).max(1)
    }

    pub(crate) async fn commit(&self, batch: &SnapshotCommitBatch) -> Result<(), PersistenceError> {
        tokio::time::timeout(self.timeout, self.service.commit(batch))
            .await
            .map_err(|_| {
                PersistenceError::new("persistence commit timed out; outcome is uncertain")
            })?
    }
}
