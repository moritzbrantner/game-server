use crate::{
    LiveMatchHost, MatchHost, MatchId, MatchRuntime, PersistenceError, ReconnectToken, ReplayLog,
    ReplayRecord, RuntimeRecoveryError, SnapshotCommitBatch, SnapshotCommitFuture,
    SnapshotCommitter, SnapshotPersistence, connection::SnapshotPublication,
    tests::checkpoint_tests::CounterSimulation,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

type Reply = oneshot::Sender<Result<(), PersistenceError>>;
struct Pending {
    tick: u64,
    journal: ReplayLog,
    checkpoint: crate::RecoveryImage,
    reply: Reply,
}
struct ControlledCommit(mpsc::UnboundedSender<Pending>);
impl SnapshotCommitter for ControlledCommit {
    fn commit<'a>(&'a self, batch: &'a SnapshotCommitBatch) -> SnapshotCommitFuture<'a> {
        Box::pin(async move {
            assert_eq!(batch.snapshot.tick, batch.checkpoint.current_tick);
            let (reply, response) = oneshot::channel();
            self.0
                .send(Pending {
                    tick: batch.snapshot.tick,
                    journal: batch.journal.clone(),
                    checkpoint: batch.checkpoint.clone(),
                    reply,
                })
                .map_err(|_| PersistenceError::new("test receiver closed"))?;
            response
                .await
                .map_err(|_| PersistenceError::new("test commit abandoned"))?
        })
    }
}
type Host = (
    LiveMatchHost<CounterSimulation>,
    MatchId,
    mpsc::UnboundedReceiver<Pending>,
);
/// A durable host with the default uncommitted window.
fn host(timeout: Duration, limit: usize) -> Host {
    host_with(timeout, limit, crate::DEFAULT_MAX_UNCOMMITTED, 2)
}
fn host_with(timeout: Duration, limit: usize, window: Duration, players: u8) -> Host {
    host_from(CounterSimulation::default(), players, |service| {
        SnapshotPersistence::new(service, timeout, limit)
            .unwrap()
            .with_max_uncommitted(window)
    })
}
fn host_from(
    simulation: CounterSimulation,
    players: u8,
    persistence: impl FnOnce(Arc<dyn SnapshotCommitter>) -> SnapshotPersistence,
) -> Host {
    let mut runtime = MatchRuntime::new_with_replay_capture(simulation, 30);
    // A multi-player canonical payload exercises the compact digest journal path.
    for player in 1..=players {
        runtime.admit(ReconnectToken([player; 16])).unwrap();
    }
    let id = MatchId::new("durable").unwrap();
    let mut matches = MatchHost::new(1).unwrap();
    matches.insert(id.clone(), runtime).unwrap();
    let (requests, receiver) = mpsc::unbounded_channel();
    let persistence = persistence(Arc::new(ControlledCommit(requests)));
    (
        LiveMatchHost::with_persistence(matches, persistence).unwrap(),
        id,
        receiver,
    )
}
async fn next(receiver: &mut mpsc::UnboundedReceiver<Pending>) -> Pending {
    tokio::time::timeout(Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn live_client_distinguishes_storage_wait_from_tick_and_transport_work() {
    use crate::connection::{AdmissionRequest, ConnectionState, handle_connection};
    use crate::control::RejectControlService;
    use crate::protocol::{WELCOME_BYTES, decode_welcome};
    use crate::runtime_measurements::{
        RuntimeCounter, RuntimeMeasurements, RuntimeQueue, RuntimeTiming,
    };
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Instant;
    use tokio::sync::Semaphore;
    use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig, VarInt};

    let aggregate = RuntimeMeasurements::default();
    let runtime = MatchRuntime::new_with_replay_capture(CounterSimulation::default(), 30)
        .with_measurements(aggregate.match_scope());
    let id = MatchId::new("observed").unwrap();
    let mut matches = MatchHost::new(1).unwrap();
    matches.insert(id.clone(), runtime).unwrap();
    let (requests, mut pending) = mpsc::unbounded_channel();
    let persistence = SnapshotPersistence::new(
        Arc::new(ControlledCommit(requests)),
        Duration::from_secs(2),
        1_000_000,
    )
    .unwrap()
    .with_max_uncommitted(Duration::ZERO);
    let host = LiveMatchHost::with_persistence(matches, persistence).unwrap();
    let hosted = host.get(&id).unwrap();
    let state = ConnectionState {
        measurements: host.match_measurements(&id),
        runtime: Arc::clone(&hosted.runtime),
        snapshots: hosted.snapshots.clone(),
        shutdown: hosted.shutdown.clone(),
        control: Arc::new(RejectControlService),
        control_handlers: Arc::new(Semaphore::new(1)),
        admission_gate: None,
    };

    let identity = Identity::self_signed(["127.0.0.1"]).unwrap();
    let hash = identity.certificate_chain().as_slice()[0].hash();
    let server = Endpoint::server(
        ServerConfig::builder()
            .with_bind_address(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .with_identity(identity)
            .build(),
    )
    .unwrap();
    let port = server.local_addr().unwrap().port();
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await.await.unwrap().accept().await.unwrap();
        handle_connection(connection, state, AdmissionRequest::New)
            .await
            .unwrap();
    });
    let client = Endpoint::client(
        ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([hash])
            .build(),
    )
    .unwrap();
    let wait = tokio::time::timeout(Duration::from_secs(5), async {
        let connection = client
            .connect(format!("https://127.0.0.1:{port}/game"))
            .await
            .unwrap();
        let mut welcome_stream = connection.accept_uni().await.unwrap();
        let mut welcome = [0; WELCOME_BYTES];
        welcome_stream.read_exact(&mut welcome).await.unwrap();
        assert_eq!(decode_welcome(&welcome).unwrap().player_id, 1);
        host.claim().unwrap();
        host.start().await;
        let first = next(&mut pending).await;
        assert_eq!(first.tick, 1);
        let started = Instant::now();
        assert!(
            tokio::time::timeout(Duration::from_millis(125), connection.receive_datagram())
                .await
                .is_err(),
            "durable snapshots must stay private until storage confirms them"
        );
        let withheld = started.elapsed();
        first.reply.send(Ok(())).unwrap();
        let datagram = connection.receive_datagram().await.unwrap();
        let snapshot = crate::decode_snapshot(&datagram).unwrap();
        assert_eq!(snapshot.tick, 1);
        assert_eq!(snapshot.payload, 1_u64.to_be_bytes());
        let second = next(&mut pending).await;
        assert_eq!(second.tick, 2);
        second.reply.send(Ok(())).unwrap();
        connection.close(VarInt::from_u32(0), b"done");
        server_task.await.unwrap();
        withheld
    })
    .await
    .expect("client receives the first committed snapshot");

    let windows = host.match_measurements(&id).unwrap().snapshot();
    for timing in [
        RuntimeTiming::Admission,
        RuntimeTiming::SimulationTick,
        RuntimeTiming::SchedulerLag,
        RuntimeTiming::CanonicalSnapshot,
        RuntimeTiming::PlayerProjection,
        RuntimeTiming::SnapshotEncoding,
        RuntimeTiming::SnapshotPublication,
        RuntimeTiming::TransportEnqueue,
        RuntimeTiming::CheckpointCapture,
        RuntimeTiming::JournalCapture,
        RuntimeTiming::CommitQueueAge,
        RuntimeTiming::CommitBackpressure,
        RuntimeTiming::RuntimeLockWait,
        RuntimeTiming::RuntimeLockHeld,
    ] {
        assert!(
            windows.iter().any(|window| window.timing(timing).count > 0),
            "{timing:?}"
        );
    }
    let aggregate_windows = aggregate.snapshot();
    for windows in [&windows, &aggregate_windows] {
        assert!(windows.iter().any(|window| u128::from(
            window.timing(RuntimeTiming::CommitElapsed).max_ns
        ) >= wait.as_nanos()));
        assert!(
            windows
                .iter()
                .any(|window| window.queue(RuntimeQueue::UncommittedTicks).max >= 1)
        );
        assert!(
            windows
                .iter()
                .all(|window| window.cpu(RuntimeTiming::CommitElapsed).count == 0)
        );
        assert!(
            windows
                .iter()
                .any(|window| window.count(RuntimeCounter::MissedDeadlines) > 0)
        );
    }
    #[cfg(target_os = "linux")]
    assert!(
        windows
            .iter()
            .any(|window| window.cpu(RuntimeTiming::SimulationTick).count > 0)
    );
    host.stop().await;
}

#[tokio::test]
async fn serial_window_gates_ticks_publication_and_checkpoint_visibility() {
    // A zero window keeps strictly serial commits: no later tick advances
    // while one is in flight, so the next batch carries exactly one tick.
    let (host, id, mut requests) = host_with(Duration::from_secs(2), 1_000_000, Duration::ZERO, 2);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    assert_eq!(first.tick, 1);
    assert!(matches!(
        snapshots.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        host.checkpoint(&id).await,
        Err(crate::LiveHostError::NotCommitted)
    ));
    let writer = host.clone();
    let route = id.clone();
    // The runtime lock is not held across storage I/O: input is accepted into
    // the in-memory runtime, but no later tick runs or publishes.
    writer.submit_host_input(&route, 1, 1, &[9]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        requests.try_recv().is_err(),
        "a pending commit prevents a later tick"
    );
    assert_eq!(hosted.runtime.lock().await.current_tick(), 1);
    first.reply.send(Ok(())).unwrap();
    let publication = tokio::time::timeout(Duration::from_secs(2), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    let SnapshotPublication::CommittedPlayers(frames) = publication else {
        panic!("expected captured private frames");
    };
    let frame = crate::decode_snapshot(&frames[&1]).unwrap();
    assert_eq!(frame.tick, 1);
    assert_eq!(frame.payload, 1_u64.to_be_bytes());
    let second = next(&mut requests).await;
    assert_eq!(second.tick, 2);
    assert_eq!(
        second
            .journal
            .records()
            .iter()
            .filter(|record| matches!(record, ReplayRecord::HostInputApplied { .. }))
            .count(),
        1
    );
    assert!(
        !second
            .journal
            .records()
            .iter()
            .any(|record| matches!(record, ReplayRecord::Baseline { .. })),
        "the committed baseline is not re-journaled"
    );
    assert_eq!(
        host.checkpoint(&id).await.unwrap().current_tick,
        1,
        "a pending tick cannot replace the committed checkpoint"
    );
    assert!(matches!(
        second.journal.records().last(),
        Some(ReplayRecord::DigestCheckpoint { .. })
    ));
    let mut recovery = host.checkpoint(&id).await.unwrap();
    recovery.replay.append_journal(&second.journal).unwrap();
    recovery.current_tick = second.tick;
    recovery.sessions = second.checkpoint.sessions.clone();
    let mut unverified = recovery.clone();
    unverified.replay.append(ReplayRecord::HostInputApplied {
        tick: recovery.current_tick,
        player_id: 1,
        payload: vec![1],
    });
    assert!(matches!(
        unverified.encode(),
        Err(crate::RecoveryError::MissingFinalCheckpoint)
    ));
    let mut corrupt = recovery.clone();
    corrupt.replay.append(ReplayRecord::DigestCheckpoint {
        tick: recovery.current_tick,
        digest: [0; 32],
    });
    assert!(MatchRuntime::restore_from_recovery(CounterSimulation::default(), corrupt).is_err());
    let decoded = crate::RecoveryImage::decode(&recovery.encode().unwrap()).unwrap();
    let restored =
        MatchRuntime::restore_from_recovery(CounterSimulation::default(), decoded).unwrap();
    assert_eq!(
        restored.snapshot().unwrap(),
        second
            .checkpoint
            .replay
            .records()
            .first()
            .and_then(|record| {
                if let ReplayRecord::Baseline { baseline } = record {
                    Some(baseline.snapshot.clone())
                } else {
                    None
                }
            })
            .unwrap()
    );
    second.reply.send(Ok(())).unwrap();
    let third = next(&mut requests).await;
    assert_eq!(host.checkpoint(&id).await.unwrap().current_tick, 2);
    assert!(
        !third
            .journal
            .records()
            .iter()
            .any(|record| matches!(record, ReplayRecord::HostInputApplied { .. })),
        "accepted inputs are not repeated"
    );
    // Stop aborts the owned tick task and drops the consumer's in-flight future.
    host.stop().await;
    assert!(third.reply.is_closed());
    assert_eq!(
        hosted.runtime.lock().await.recovery_image().unwrap_err(),
        RuntimeRecoveryError::PersistenceFailed
    );
}

#[tokio::test]
async fn failed_commit_freezes_writer_without_publishing_or_saving_uncommitted_state() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut closed = hosted.shutdown.subscribe();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    first
        .reply
        .send(Err(PersistenceError::new("uncertain database commit")))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(snapshots.try_recv().is_err());
    let mut runtime = hosted.runtime.lock().await;
    assert!(runtime.is_frozen());
    assert!(runtime.admit(ReconnectToken([2; 16])).is_err());
    assert_eq!(
        runtime.recovery_image().unwrap_err(),
        RuntimeRecoveryError::PersistenceFailed
    );
    runtime.resume_after_failed_recovery();
    assert!(runtime.is_frozen());
    drop(runtime);
    host.retire(&id).await.unwrap();
    assert!(
        host.statuses().await.is_empty(),
        "failed matches can be retired to release capacity"
    );
    host.stop().await;
}

#[tokio::test]
async fn deadline_cancels_commit_and_byte_limit_rejects_before_calling_storage() {
    let (host, id, mut requests) = host(Duration::from_millis(30), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut closed = hosted.shutdown.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(first.reply.is_closed());
    assert!(hosted.runtime.lock().await.is_frozen());
    host.stop().await;

    let (limited, id, mut requests) = self::host(Duration::from_secs(2), 16);
    let hosted = limited.get(&id).unwrap();
    let mut closed = hosted.shutdown.subscribe();
    limited.claim().unwrap();
    limited.start().await;
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(requests.try_recv().is_err());
    assert!(hosted.runtime.lock().await.is_frozen());
    limited.stop().await;
}

#[test]
fn invalid_journal_append_preserves_the_checkpoint_prefix() {
    let mut runtime = MatchRuntime::new_with_replay_capture(CounterSimulation::default(), 30);
    runtime.advance_tick().unwrap();
    let checkpoint = runtime.checkpoint_replay().unwrap();
    let mut joined = checkpoint.replay.clone();
    assert!(joined.append_journal(&checkpoint.replay).is_err());
    assert_eq!(joined, checkpoint.replay);
    let mut backwards = ReplayLog::default();
    backwards.append(ReplayRecord::PlayerAdmitted {
        tick: 0,
        player_id: 1,
    });
    assert!(joined.append_journal(&backwards).is_err());
    assert_eq!(joined, checkpoint.replay);
}

#[test]
fn persistence_requires_explicit_limits_and_replay_capture() {
    let (requests, _) = mpsc::unbounded_channel();
    let service = Arc::new(ControlledCommit(requests));
    assert!(SnapshotPersistence::new(service.clone(), Duration::ZERO, 1000).is_err());
    assert!(SnapshotPersistence::new(service.clone(), Duration::from_secs(1), 0).is_err());
    let mut matches = MatchHost::new(1).unwrap();
    matches
        .insert(
            MatchId::new("uncaptured").unwrap(),
            MatchRuntime::new(CounterSimulation::default(), 10),
        )
        .unwrap();
    let persistence = SnapshotPersistence::new(service, Duration::from_secs(1), 1000).unwrap();
    assert!(matches!(
        LiveMatchHost::with_persistence(matches, persistence),
        Err(crate::LiveHostError::ReplayCaptureDisabled)
    ));
}

// Pipelined group commit (ADR 0016).

fn published_tick(publication: SnapshotPublication) -> u64 {
    let SnapshotPublication::CommittedPlayers(frames) = publication else {
        panic!("expected captured private frames");
    };
    crate::decode_snapshot(frames.values().next().expect("a player frame"))
        .unwrap()
        .tick
}
async fn current_tick(host: &LiveMatchHost<CounterSimulation>, id: &MatchId) -> u64 {
    host.get(id).unwrap().runtime.lock().await.current_tick()
}
async fn wait_for_tick(host: &LiveMatchHost<CounterSimulation>, id: &MatchId, tick: u64) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while current_tick(host, id).await < tick {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the match keeps ticking");
}
fn assert_unpublished(snapshots: &mut tokio::sync::broadcast::Receiver<SnapshotPublication>) {
    assert!(matches!(
        snapshots.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}
fn baseline_snapshot(image: &crate::RecoveryImage) -> crate::SimulationSnapshot {
    let Some(ReplayRecord::Baseline { baseline }) = image.replay.records().first() else {
        panic!("a committed checkpoint starts with its baseline");
    };
    baseline.snapshot.clone()
}

#[test]
fn window_converts_to_ticks_and_defaults_to_one_second() {
    let (requests, _) = mpsc::unbounded_channel();
    let persistence = SnapshotPersistence::new(
        Arc::new(ControlledCommit(requests)),
        Duration::from_secs(1),
        1000,
    )
    .unwrap();
    assert_eq!(persistence.max_uncommitted(), Duration::from_secs(1));
    assert_eq!(persistence.max_uncommitted_ticks(60), 60);
    assert_eq!(persistence.max_uncommitted_ticks(20), 20);
    let persistence = persistence.with_max_uncommitted(Duration::from_millis(150));
    assert_eq!(persistence.max_uncommitted_ticks(20), 3);
    assert_eq!(persistence.max_uncommitted_ticks(60), 9);
    let persistence = persistence.with_max_uncommitted(Duration::from_nanos(1));
    assert_eq!(persistence.max_uncommitted_ticks(20), 1);
    let serial = persistence.with_max_uncommitted(Duration::ZERO);
    assert_eq!(serial.max_uncommitted_ticks(60), 1);
}

#[tokio::test]
async fn ticks_continue_during_a_commit_and_the_next_batch_carries_every_later_tick() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    assert_eq!(first.tick, 1);
    // The simulation keeps its rate while storage is pending.
    wait_for_tick(&host, &id, 3).await;
    host.submit_host_input(&id, 1, 1, &[9]).await.unwrap();
    wait_for_tick(&host, &id, 5).await;
    assert!(
        requests.try_recv().is_err(),
        "one commit in flight per match"
    );
    assert_unpublished(&mut snapshots);
    assert!(matches!(
        host.checkpoint(&id).await,
        Err(crate::LiveHostError::NotCommitted)
    ));

    first.reply.send(Ok(())).unwrap();
    let publication = tokio::time::timeout(Duration::from_secs(2), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        published_tick(publication),
        1,
        "only the committed tick is published, never a later one"
    );
    let committed = host.checkpoint(&id).await.unwrap();
    assert_eq!(committed.current_tick, 1);

    let second = next(&mut requests).await;
    assert!(
        second.tick >= 5,
        "a batch carries every tick since the last"
    );
    assert_eq!(second.checkpoint.current_tick, second.tick);
    let records = second.journal.records();
    assert!(
        !records
            .iter()
            .any(|record| matches!(record, ReplayRecord::Baseline { .. }))
    );
    let tick_records: Vec<u64> = records
        .iter()
        .filter(|record| {
            matches!(
                record,
                ReplayRecord::Checkpoint { .. } | ReplayRecord::DigestCheckpoint { .. }
            )
        })
        .map(ReplayRecord::tick)
        .collect();
    assert_eq!(tick_records, (2..=second.tick).collect::<Vec<_>>());
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, ReplayRecord::HostInputApplied { .. }))
            .count(),
        1
    );
    // Deterministic recovery: committed checkpoint + journal suffix reaches
    // exactly the batch's checkpoint.
    let mut recovery = committed.clone();
    recovery.replay.append_journal(&second.journal).unwrap();
    recovery.current_tick = second.tick;
    recovery.sessions = second.checkpoint.sessions.clone();
    let decoded = crate::RecoveryImage::decode(&recovery.encode().unwrap()).unwrap();
    let restored =
        MatchRuntime::restore_from_recovery(CounterSimulation::default(), decoded).unwrap();
    assert_eq!(
        restored.snapshot().unwrap(),
        baseline_snapshot(&second.checkpoint)
    );
    assert_unpublished(&mut snapshots);

    second.reply.send(Ok(())).unwrap();
    let publication = tokio::time::timeout(Duration::from_secs(2), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published_tick(publication), second.tick);
    assert_eq!(
        host.checkpoint(&id).await.unwrap().current_tick,
        second.tick
    );
    let third = next(&mut requests).await;
    let first_record = third.journal.records().first().unwrap();
    assert_eq!(
        first_record.tick(),
        second.tick + 1,
        "the rebased replay neither repeats nor drops a tick"
    );
    assert!(
        !third
            .journal
            .records()
            .iter()
            .any(|record| matches!(record, ReplayRecord::HostInputApplied { .. }))
    );
    host.stop().await;
    assert!(third.reply.is_closed());
}

/// A commit that lands between ticks starts the next batch at once, at the tick
/// the match has reached, instead of at the next tick boundary: a durable outcome
/// waits for the rest of the commit in flight and one more, not a tick longer.
#[tokio::test(start_paused = true)]
async fn a_landed_commit_starts_the_next_batch_without_waiting_for_a_tick() {
    let (host, id, mut requests) = host(Duration::from_secs(5), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    assert_eq!(first.tick, 1);
    wait_for_tick(&host, &id, 3).await;
    // Well inside the 50 ms tick that follows tick 3.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let reached = current_tick(&host, &id).await;
    let landed = tokio::time::Instant::now();
    first.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    assert_eq!(
        landed.elapsed(),
        Duration::ZERO,
        "the next batch starts when the commit lands"
    );
    assert_eq!(second.tick, reached);
    assert_eq!(current_tick(&host, &id).await, reached);
    assert_eq!(
        published_tick(snapshots.recv().await.unwrap()),
        1,
        "only the committed tick is published"
    );
    // The batch carries every tick after the committed one, exactly once.
    let ticks: Vec<u64> = second
        .journal
        .records()
        .iter()
        .filter(|record| {
            matches!(
                record,
                ReplayRecord::Checkpoint { .. } | ReplayRecord::DigestCheckpoint { .. }
            )
        })
        .map(ReplayRecord::tick)
        .collect();
    assert_eq!(ticks, (2..=reached).collect::<Vec<_>>());
    second.reply.send(Ok(())).unwrap();
    assert_eq!(published_tick(snapshots.recv().await.unwrap()), reached);
    let third = next(&mut requests).await;
    assert_eq!(third.journal.records().first().unwrap().tick(), reached + 1);
    host.stop().await;
}

#[tokio::test]
async fn full_tick_window_falls_back_to_serial_backpressure() {
    // 150 ms at 20 Hz: at most three uncommitted ticks.
    let (host, id, mut requests) = host_with(
        Duration::from_secs(5),
        1_000_000,
        Duration::from_millis(150),
        2,
    );
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    wait_for_tick(&host, &id, 3).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(current_tick(&host, &id).await, 3, "the full window stalls");
    first.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    assert_eq!(
        second.tick, 3,
        "the stalled window's ticks commit as soon as the first commit lands"
    );
    wait_for_tick(&host, &id, 4).await;
    second.reply.send(Ok(())).unwrap();
    let third = next(&mut requests).await;
    assert!(third.tick >= 4);
    host.stop().await;
}

#[tokio::test]
async fn byte_bound_stalls_the_window_instead_of_failing_the_batch() {
    // Measure one-tick batch sizes, then allow only a few ticks of journal.
    let (probe, probe_id, mut probe_requests) = host(Duration::from_secs(2), 1_000_000);
    let mut published = probe.get(&probe_id).unwrap().snapshots.subscribe();
    probe.claim().unwrap();
    probe.start().await;
    let sample = next(&mut probe_requests).await;
    sample.reply.send(Ok(())).unwrap();
    let SnapshotPublication::CommittedPlayers(frames) = published.recv().await.unwrap() else {
        panic!("expected captured private frames");
    };
    let journal = sample.journal.encode().unwrap().len();
    let fixed = sample.checkpoint.encode().unwrap().len()
        + frames.values().map(|frame| frame.len()).sum::<usize>();
    probe.stop().await;

    let (host, id, mut requests) = host(Duration::from_secs(5), fixed + 4 * journal);
    let hosted = host.get(&id).unwrap();
    let mut closed = hosted.shutdown.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stalled = current_tick(&host, &id).await;
    assert!(
        (2..10).contains(&stalled),
        "bytes, not the 20-tick window, stall the match at tick {stalled}"
    );
    first.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    second.reply.send(Ok(())).unwrap();
    next(&mut requests).await;
    assert!(closed.try_recv().is_err(), "the writer was not failed");
    host.stop().await;
}

#[tokio::test]
async fn failed_commit_mid_window_publishes_nothing_later_and_keeps_the_committed_boundary() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    let mut closed = hosted.shutdown.subscribe();
    host.claim().unwrap();
    host.start().await;
    next(&mut requests).await.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    wait_for_tick(&host, &id, second.tick + 3).await;
    second
        .reply
        .send(Err(PersistenceError::new("uncertain database commit")))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    let published: Vec<u64> = std::iter::from_fn(|| snapshots.try_recv().ok())
        .map(published_tick)
        .collect();
    assert_eq!(published, [1], "no tick of the failed window is published");
    assert!(requests.try_recv().is_err());
    assert_eq!(host.checkpoint(&id).await.unwrap().current_tick, 1);
    let mut runtime = hosted.runtime.lock().await;
    assert!(runtime.is_frozen());
    assert!(runtime.advance_tick().is_err());
    assert_eq!(
        runtime.recovery_image().unwrap_err(),
        RuntimeRecoveryError::PersistenceFailed
    );
    drop(runtime);
    host.stop().await;
}

#[tokio::test]
async fn deadline_mid_window_fences_without_publishing() {
    let (host, id, mut requests) = host(Duration::from_millis(200), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    let mut closed = hosted.shutdown.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    wait_for_tick(&host, &id, 3).await;
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(first.reply.is_closed(), "the deadline drops the commit");
    assert_unpublished(&mut snapshots);
    assert!(hosted.runtime.lock().await.is_frozen());
    assert!(matches!(
        host.checkpoint(&id).await,
        Err(crate::LiveHostError::NotCommitted)
    ));
    host.stop().await;
}

#[tokio::test]
async fn retirement_settles_the_in_flight_commit_and_discards_later_ticks() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    wait_for_tick(&host, &id, 3).await;
    let retiring = {
        let host = host.clone();
        let id = id.clone();
        tokio::spawn(async move { host.retire(&id).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !retiring.is_finished(),
        "retirement waits for the in-flight commit"
    );
    assert!(
        hosted.runtime.lock().await.is_frozen(),
        "but fences at once"
    );
    first.reply.send(Ok(())).unwrap();
    retiring.await.unwrap().unwrap();
    assert!(host.get(&id).is_none());
    assert_unpublished(&mut snapshots);
    assert!(requests.try_recv().is_err(), "unsent ticks are discarded");
    assert_eq!(
        hosted.runtime.lock().await.recovery_image().unwrap_err(),
        RuntimeRecoveryError::PersistenceFailed,
        "the discarded ticks can never be saved as a durable image"
    );
    host.stop().await;
}

#[tokio::test]
async fn retirement_after_a_failed_in_flight_commit_still_releases_the_match() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    let retiring = {
        let host = host.clone();
        let id = id.clone();
        tokio::spawn(async move { host.retire(&id).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    first
        .reply
        .send(Err(PersistenceError::new("lost lease")))
        .unwrap();
    retiring.await.unwrap().unwrap();
    assert!(host.statuses().await.is_empty());
    assert_unpublished(&mut snapshots);
    host.stop().await;
}

#[tokio::test]
async fn drain_during_an_in_flight_commit_keeps_committing_and_publishing() {
    let (host, id, mut requests) = host(Duration::from_secs(2), 1_000_000);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    host.begin_drain().await;
    let drained_at = current_tick(&host, &id).await;
    wait_for_tick(&host, &id, drained_at + 2).await;
    first.reply.send(Ok(())).unwrap();
    assert_eq!(
        published_tick(snapshots.recv().await.unwrap()),
        1,
        "drain does not withhold committed publication"
    );
    let second = next(&mut requests).await;
    assert!(second.tick > drained_at);
    second.reply.send(Ok(())).unwrap();
    assert_eq!(published_tick(snapshots.recv().await.unwrap()), second.tick);
    let runtime = hosted.runtime.lock().await;
    assert!(runtime.is_draining() && !runtime.is_frozen());
    drop(runtime);
    host.stop().await;
}

#[tokio::test]
async fn suspension_mid_window_commits_advanced_ticks_and_suspends_that_durable_boundary() {
    let (host, id, mut requests) = host_with(
        Duration::from_secs(2),
        1_000_000,
        crate::DEFAULT_MAX_UNCOMMITTED,
        0,
    );
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    wait_for_tick(&host, &id, 3).await;
    let (confirmed, mut confirmation) = mpsc::unbounded_channel();
    let suspending = {
        let host = host.clone();
        let id = id.clone();
        tokio::spawn(async move {
            host.suspend_empty(&id, Duration::from_secs(2), move |image| async move {
                confirmed.send(image).unwrap();
                Ok(())
            })
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !host.get(&id).unwrap().runtime.lock().await.is_frozen() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let frozen_at = current_tick(&host, &id).await;
    first.reply.send(Ok(())).unwrap();
    // The ticks advanced before the freeze are flushed in one more batch.
    let flush = next(&mut requests).await;
    assert_eq!(flush.tick, frozen_at);
    assert!(
        confirmation.try_recv().is_err(),
        "nothing uncommitted is suspended"
    );
    flush.reply.send(Ok(())).unwrap();
    let image = suspending.await.unwrap().unwrap();
    assert_eq!(image.current_tick, frozen_at);
    assert_eq!(
        image, flush.checkpoint,
        "the suspended image is the durable one"
    );
    assert_eq!(confirmation.recv().await.unwrap(), image);
    assert!(host.statuses().await.is_empty());
    host.stop().await;
}

/// Measurement: a committer that takes 300 ms per commit. Pipelined, the match
/// keeps its configured 20 Hz while publication lags by at most the window;
/// serially it would fall to about three ticks per second.
#[tokio::test(start_paused = true)]
async fn slow_commits_keep_the_tick_rate_while_publication_lags_within_the_window() {
    struct SlowCommit;
    impl SnapshotCommitter for SlowCommit {
        fn commit<'a>(&'a self, _: &'a SnapshotCommitBatch) -> SnapshotCommitFuture<'a> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok(())
            })
        }
    }
    async fn measure(window: Duration) -> (u64, u64) {
        let mut runtime = MatchRuntime::new_with_replay_capture(CounterSimulation::default(), 30);
        runtime.admit(ReconnectToken([1; 16])).unwrap();
        let id = MatchId::new("slow").unwrap();
        let mut matches = MatchHost::new(1).unwrap();
        matches.insert(id.clone(), runtime).unwrap();
        let persistence =
            SnapshotPersistence::new(Arc::new(SlowCommit), Duration::from_secs(5), 1_000_000)
                .unwrap()
                .with_max_uncommitted(window);
        let host = LiveMatchHost::with_persistence(matches, persistence).unwrap();
        let hosted = host.get(&id).unwrap();
        let mut snapshots = hosted.snapshots.subscribe();
        host.claim().unwrap();
        host.start().await;
        let mut max_lag = 0;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while let Ok(Ok(publication)) = tokio::time::timeout_at(deadline, snapshots.recv()).await {
            let tick = published_tick(publication);
            let current = hosted.runtime.lock().await.current_tick();
            max_lag = max_lag.max(current - tick);
        }
        let ticks = hosted.runtime.lock().await.current_tick();
        host.stop().await;
        (ticks, max_lag)
    }
    let (pipelined, lag) = measure(crate::DEFAULT_MAX_UNCOMMITTED).await;
    let (serial, _) = measure(Duration::ZERO).await;
    eprintln!(
        "pipelined_commit_measurement commit_ms=300 hz=20 seconds=3 \
         pipelined_ticks={pipelined} max_publication_lag_ticks={lag} serial_ticks={serial}"
    );
    assert!(pipelined >= 59, "pipelined ticks {pipelined} keep 20 Hz");
    assert!(
        lag <= 20,
        "publication lags by {lag} ticks, within the 1 s window"
    );
    assert!(
        lag >= 6,
        "the 300 ms commit is visible as lag ({lag} ticks)"
    );
    assert!(
        serial <= 12,
        "serial commits fall to ~3 Hz ({serial} ticks)"
    );
}

// Canonical checkpoints beyond the client snapshot wire limit (#105).

/// About 105 KiB of canonical zone state; player projections stay 8 bytes.
const LARGE_ZONE_BALLAST: usize = 9_000;
const LARGE_BATCH_BYTES: usize = 16 * 1024 * 1024;

#[test]
fn checkpoint_snapshot_limit_defaults_generously_and_rejects_out_of_range_values() {
    let (requests, _) = mpsc::unbounded_channel();
    let persistence = SnapshotPersistence::new(
        Arc::new(ControlledCommit(requests)),
        Duration::from_secs(1),
        LARGE_BATCH_BYTES,
    )
    .unwrap();
    assert_eq!(
        persistence.max_checkpoint_snapshot_bytes(),
        crate::DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES
    );
    const {
        assert!(crate::DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES > crate::MAX_SNAPSHOT_PAYLOAD_BYTES);
        assert!(
            crate::DEFAULT_MAX_CHECKPOINT_SNAPSHOT_BYTES
                <= crate::MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES
        );
    }
    let canonical = crate::MAX_CANONICAL_SNAPSHOT_PAYLOAD_BYTES;
    assert!(
        persistence
            .clone()
            .with_max_checkpoint_snapshot_bytes(0)
            .is_err()
    );
    assert!(
        persistence
            .clone()
            .with_max_checkpoint_snapshot_bytes(canonical + 1)
            .is_err()
    );
    let widest = persistence
        .with_max_checkpoint_snapshot_bytes(canonical)
        .unwrap();
    assert_eq!(widest.max_checkpoint_snapshot_bytes(), canonical);
}

#[tokio::test]
async fn checkpoints_beyond_the_client_frame_limit_commit_recover_and_replay() {
    let (host, id, mut requests) = host_from(
        CounterSimulation::with_ballast(LARGE_ZONE_BALLAST),
        2,
        |service| {
            SnapshotPersistence::new(service, Duration::from_secs(2), LARGE_BATCH_BYTES).unwrap()
        },
    );
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    assert!(baseline_snapshot(&first.checkpoint).payload.len() > crate::MAX_SNAPSHOT_PAYLOAD_BYTES);
    // The pipelined window keeps ticking while the large commit is in flight.
    wait_for_tick(&host, &id, 3).await;
    host.submit_host_input(&id, 1, 1, &[9]).await.unwrap();
    wait_for_tick(&host, &id, 5).await;
    assert_unpublished(&mut snapshots);

    first.reply.send(Ok(())).unwrap();
    let publication = tokio::time::timeout(Duration::from_secs(2), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    let SnapshotPublication::CommittedPlayers(frames) = &publication else {
        panic!("expected captured private frames");
    };
    assert!(
        frames
            .values()
            .all(|frame| frame.len() <= crate::MAX_SNAPSHOT_FRAME_BYTES),
        "client frames stay player-scoped and within the wire limit"
    );
    assert_eq!(published_tick(publication), 1);
    let committed = host.checkpoint(&id).await.unwrap();
    assert_eq!(committed.current_tick, 1);

    let second = next(&mut requests).await;
    assert!(
        second.tick >= 5,
        "a batch carries every tick since the last"
    );
    let checkpoint = second.checkpoint.encode().unwrap();
    assert!(checkpoint.len() > crate::MAX_SNAPSHOT_FRAME_BYTES);
    assert_eq!(
        crate::RecoveryImage::decode(&checkpoint).unwrap(),
        second.checkpoint
    );
    // Committed large checkpoint + multi-tick journal recovers and replays to
    // exactly the next batch's canonical state.
    let mut recovery = committed.clone();
    recovery.replay.append_journal(&second.journal).unwrap();
    recovery.current_tick = second.tick;
    recovery.sessions = second.checkpoint.sessions.clone();
    let decoded = crate::RecoveryImage::decode(&recovery.encode().unwrap()).unwrap();
    crate::verify_replay(CounterSimulation::default(), &decoded.replay).unwrap();
    let restored =
        MatchRuntime::restore_from_recovery(CounterSimulation::default(), decoded).unwrap();
    assert_eq!(
        restored.snapshot().unwrap(),
        baseline_snapshot(&second.checkpoint)
    );

    second.reply.send(Ok(())).unwrap();
    let publication = tokio::time::timeout(Duration::from_secs(2), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published_tick(publication), second.tick);
    host.stop().await;
}

#[tokio::test]
async fn canonical_checkpoints_over_a_configured_limit_fail_closed_before_storage() {
    let limited_snapshot = |service: Arc<dyn SnapshotCommitter>| {
        SnapshotPersistence::new(service, Duration::from_secs(2), LARGE_BATCH_BYTES)
            .unwrap()
            .with_max_checkpoint_snapshot_bytes(crate::MAX_SNAPSHOT_PAYLOAD_BYTES)
            .unwrap()
    };
    // The batch byte limit bounds the canonical checkpoint as well.
    let limited_batch = |service: Arc<dyn SnapshotCommitter>| {
        SnapshotPersistence::new(service, Duration::from_secs(2), 100_000).unwrap()
    };
    for persistence in [
        &limited_snapshot as &dyn Fn(Arc<dyn SnapshotCommitter>) -> SnapshotPersistence,
        &limited_batch,
    ] {
        let (host, id, mut requests) = host_from(
            CounterSimulation::with_ballast(LARGE_ZONE_BALLAST),
            2,
            persistence,
        );
        let hosted = host.get(&id).unwrap();
        let mut closed = hosted.shutdown.subscribe();
        let mut snapshots = hosted.snapshots.subscribe();
        host.claim().unwrap();
        host.start().await;
        tokio::time::timeout(Duration::from_secs(2), closed.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(requests.try_recv().is_err(), "storage is never called");
        assert!(hosted.runtime.lock().await.is_frozen());
        assert_unpublished(&mut snapshots);
        assert!(matches!(
            host.checkpoint(&id).await,
            Err(crate::LiveHostError::NotCommitted)
        ));
        host.stop().await;
    }
}

// Immediate publication (ADR 0018).

fn immediate_host(timeout: Duration, window: Duration) -> Host {
    host_from(CounterSimulation::default(), 2, |service| {
        SnapshotPersistence::new(service, timeout, 1_000_000)
            .unwrap()
            .with_max_uncommitted(window)
            .with_publication(crate::DurablePublication::Immediate)
    })
}
/// Counts the publications sent since the last call, including those a
/// lagging receiver skipped (the channel keeps only the latest frame).
fn count_published(snapshots: &mut tokio::sync::broadcast::Receiver<SnapshotPublication>) -> u64 {
    use tokio::sync::broadcast::error::TryRecvError;
    let mut count = 0;
    loop {
        match snapshots.try_recv() {
            Ok(publication) => {
                assert_eq!(
                    publication,
                    SnapshotPublication::PlayerScoped,
                    "connections project the live runtime, as without persistence"
                );
                count += 1;
            }
            Err(TryRecvError::Lagged(skipped)) => count += skipped,
            Err(_) => return count,
        }
    }
}

#[test]
fn publication_defaults_to_after_commit() {
    let (requests, _) = mpsc::unbounded_channel();
    let persistence = SnapshotPersistence::new(
        Arc::new(ControlledCommit(requests)),
        Duration::from_secs(1),
        1000,
    )
    .unwrap();
    assert_eq!(
        persistence.publication(),
        crate::DurablePublication::AfterCommit
    );
    assert_eq!(
        persistence
            .with_publication(crate::DurablePublication::Immediate)
            .publication(),
        crate::DurablePublication::Immediate
    );
}

#[tokio::test]
async fn immediate_publication_publishes_every_tick_before_its_commit_lands() {
    let (host, id, mut requests) = immediate_host(Duration::from_secs(2), DEFAULT_WINDOW);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    assert_eq!(first.tick, 1);
    wait_for_tick(&host, &id, 3).await;
    host.submit_host_input(&id, 1, 1, &[9]).await.unwrap();
    wait_for_tick(&host, &id, 6).await;
    // Every simulated tick is published while the first commit is pending.
    let published = count_published(&mut snapshots);
    assert!(published >= 6, "published {published} ticks before commit");
    assert!(
        requests.try_recv().is_err(),
        "one commit in flight per match"
    );
    assert!(
        matches!(
            host.checkpoint(&id).await,
            Err(crate::LiveHostError::NotCommitted)
        ),
        "the checkpoint stays the last committed boundary"
    );

    first.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    assert!(
        second.tick >= 6,
        "a batch carries every tick since the last"
    );
    let records = second.journal.records();
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, ReplayRecord::HostInputApplied { .. }))
            .count(),
        1
    );
    let committed = host.checkpoint(&id).await.unwrap();
    assert_eq!(committed.current_tick, 1);
    // Committed checkpoint + journal suffix still recovers deterministically.
    let mut recovery = committed;
    recovery.replay.append_journal(&second.journal).unwrap();
    recovery.current_tick = second.tick;
    recovery.sessions = second.checkpoint.sessions.clone();
    let restored =
        MatchRuntime::restore_from_recovery(CounterSimulation::default(), recovery).unwrap();
    assert_eq!(
        restored.snapshot().unwrap(),
        baseline_snapshot(&second.checkpoint)
    );
    second.reply.send(Ok(())).unwrap();
    next(&mut requests).await;
    host.stop().await;
}

#[tokio::test]
async fn immediate_publication_keeps_the_uncommitted_window_bound() {
    // 150 ms at 20 Hz: at most three uncommitted ticks, published or not.
    let (host, id, mut requests) =
        immediate_host(Duration::from_secs(5), Duration::from_millis(150));
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    host.claim().unwrap();
    host.start().await;
    let first = next(&mut requests).await;
    wait_for_tick(&host, &id, 3).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(current_tick(&host, &id).await, 3, "the full window stalls");
    assert_eq!(count_published(&mut snapshots), 3);
    first.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    assert_eq!(second.tick, 3);
    wait_for_tick(&host, &id, 4).await;
    assert!(count_published(&mut snapshots) >= 1, "ticking resumes");
    second.reply.send(Ok(())).unwrap();
    next(&mut requests).await;
    host.stop().await;
}

#[tokio::test]
async fn immediate_publication_failed_commit_still_fences_at_the_committed_boundary() {
    let (host, id, mut requests) = immediate_host(Duration::from_secs(2), DEFAULT_WINDOW);
    let hosted = host.get(&id).unwrap();
    let mut snapshots = hosted.snapshots.subscribe();
    let mut closed = hosted.shutdown.subscribe();
    host.claim().unwrap();
    host.start().await;
    next(&mut requests).await.reply.send(Ok(())).unwrap();
    let second = next(&mut requests).await;
    wait_for_tick(&host, &id, second.tick + 3).await;
    second
        .reply
        .send(Err(PersistenceError::new("uncertain database commit")))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), closed.recv())
        .await
        .unwrap()
        .unwrap();
    let published = count_published(&mut snapshots);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_unpublished(&mut snapshots);
    assert!(requests.try_recv().is_err(), "no commit after the failure");
    let mut runtime = hosted.runtime.lock().await;
    let fenced_at = runtime.current_tick();
    assert_eq!(published, fenced_at, "every simulated tick was published");
    assert!(runtime.is_frozen());
    assert!(runtime.advance_tick().is_err());
    assert_eq!(
        runtime.recovery_image().unwrap_err(),
        RuntimeRecoveryError::PersistenceFailed
    );
    drop(runtime);
    // Clients saw ticks past the committed boundary; recovery resumes there.
    let committed = host.checkpoint(&id).await.unwrap().current_tick;
    assert_eq!(committed, 1);
    assert!(fenced_at > committed);
    host.stop().await;
}

const DEFAULT_WINDOW: Duration = crate::DEFAULT_MAX_UNCOMMITTED;
