//! Opt-in attribution measurements for persisted ticks and player-scoped
//! snapshot delivery (#78). Kept apart from `benchmarks.rs` so the gated
//! `benchmarks/run.py` harness digest and its baselines stay unchanged.
//! They print medians and assert correctness only, never timings. See
//! benchmarks/README.md, "Persistence and per-player snapshot attribution".
use crate::connection::{
    SnapshotPublication, committed_snapshot_publication, snapshot_for_connection,
    snapshot_publication,
};
use crate::{
    GameSimulation, MAX_SNAPSHOT_PAYLOAD_BYTES, MatchRuntime, PlayerId, ReconnectToken,
    SessionLease, SimulationError, SimulationSnapshot, SnapshotFrame, SnapshotScope,
    decode_snapshot, encode_snapshot, snapshot_hash,
};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

const SAMPLES: usize = 31;
const WARMUP_BATCHES: usize = 5;
const PLAYERS: u8 = 16;
const COMMAND_BYTES: usize = 32;
/// Canonical snapshot sizes: small, largest shared wire frame, and a large
/// checkpoint-only state (shared publication cannot carry it).
const PERSISTED_PAYLOADS: [usize; 3] = [1024, MAX_SNAPSHOT_PAYLOAD_BYTES, 1024 * 1024];
/// One tick per batch (serial commits) and 20 ticks per batch (the default
/// one-second uncommitted window at 20 Hz).
const BATCH_TICKS: [usize; 2] = [1, 20];
const SCOPED_PAYLOADS: [usize; 3] = [1024, 16 * 1024, MAX_SNAPSHOT_PAYLOAD_BYTES];
const SCOPED_PLAYERS: [usize; 3] = [4, 16, 64];
const SCOPED_TICKS_PER_SAMPLE: usize = 16;

/// Simulation whose canonical state is a payload derived from the tick, so a
/// checkpoint restores exactly. Commands are accepted and ignored.
#[derive(Clone)]
struct PayloadSimulation {
    tick: u64,
    payload_bytes: usize,
    scope: SnapshotScope,
    /// Player-scoped projections differ per player instead of copying the
    /// canonical payload.
    distinct_projections: bool,
}

impl PayloadSimulation {
    fn new(payload_bytes: usize, scope: SnapshotScope, distinct_projections: bool) -> Self {
        Self {
            tick: 0,
            payload_bytes,
            scope,
            distinct_projections,
        }
    }

    fn payload(&self, fill: u8) -> Vec<u8> {
        vec![fill; self.payload_bytes]
    }
}

impl GameSimulation for PayloadSimulation {
    fn tick_hz(&self) -> u16 {
        20
    }
    fn max_players(&self) -> usize {
        64
    }
    fn current_tick(&self) -> u64 {
        self.tick
    }
    fn add_player(&mut self, _player_id: PlayerId) -> Result<(), SimulationError> {
        Ok(())
    }
    fn remove_player(&mut self, _player_id: PlayerId) -> bool {
        true
    }
    fn apply_command(
        &mut self,
        _player_id: PlayerId,
        _sequence: u32,
        payload: &[u8],
    ) -> Result<(), SimulationError> {
        black_box(payload);
        Ok(())
    }
    fn advance_tick(&mut self) -> Result<(), SimulationError> {
        self.tick += 1;
        Ok(())
    }
    fn snapshot_scope(&self) -> SnapshotScope {
        self.scope
    }
    fn snapshot(&self) -> Result<SimulationSnapshot, SimulationError> {
        Ok(SimulationSnapshot::new(
            self.tick,
            self.payload(self.tick as u8),
        ))
    }
    fn snapshot_for(&self, player_id: PlayerId) -> Result<SimulationSnapshot, SimulationError> {
        let fill = if self.distinct_projections {
            0x80 | player_id as u8
        } else {
            self.tick as u8
        };
        Ok(SimulationSnapshot::new(self.tick, self.payload(fill)))
    }
    fn restore_checkpoint(&mut self, snapshot: &SimulationSnapshot) -> Result<(), SimulationError> {
        self.tick = snapshot.tick;
        Ok(())
    }
}

fn admitted(runtime: &mut MatchRuntime<PayloadSimulation>, players: usize) -> Vec<SessionLease> {
    (1..=players)
        .map(|id| runtime.admit(ReconnectToken([id as u8; 16])).unwrap())
        .collect()
}

fn timed<T>(total: &mut f64, operation: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let value = operation();
    *total += started.elapsed().as_nanos() as f64;
    value
}

fn median(mut samples: Vec<f64>) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[samples.len() / 2]
}

fn report(benchmark: &str, case: &str, phases: BTreeMap<&str, Vec<f64>>) {
    for (phase, samples) in phases {
        println!(
            "{benchmark} {case} phase={phase} median_ns={:.1}",
            median(samples)
        );
    }
}

/// Mirrors `live_host::durable::Pipeline::start_commit` and `finish` for one
/// shared-scope match with serial commits: per batch the checkpoint image is
/// captured and encoded once to size it, the replay suffix is cloned, the
/// after-commit publication is encoded, and the committed prefix is rebased.
/// The consumer's journal/checkpoint encode is timed separately, as is the
/// FNV rehash inside every encode. All results are nanoseconds per tick.
fn persisted_tick_case(payload_bytes: usize, batch_ticks: usize) {
    let simulation = PayloadSimulation::new(payload_bytes, SnapshotScope::Shared, false);
    let mut plain = MatchRuntime::new(simulation.clone(), 10);
    let mut persisted = MatchRuntime::new_with_replay_capture(simulation, 10);
    let plain_leases = admitted(&mut plain, PLAYERS.into());
    let persisted_leases = admitted(&mut persisted, PLAYERS.into());
    let command = [7; COMMAND_BYTES];
    let publishable = payload_bytes <= MAX_SNAPSHOT_PAYLOAD_BYTES;
    let mut sequence = 0;
    let mut cursor = 0;
    let mut phases: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    for batch in 0..WARMUP_BATCHES + SAMPLES {
        let mut tick_off = 0.0;
        let mut tick_on = 0.0;
        let mut snapshot = None;
        for _ in 0..batch_ticks {
            sequence += 1;
            for (runtime, leases) in [
                (&mut plain, &plain_leases),
                (&mut persisted, &persisted_leases),
            ] {
                for lease in leases {
                    runtime
                        .submit_command(lease.player_id, lease.connection_epoch, sequence, &command)
                        .unwrap();
                }
            }
            let off = timed(&mut tick_off, || plain.advance_tick().unwrap());
            let on = timed(&mut tick_on, || persisted.advance_tick().unwrap());
            assert_eq!(off, on, "replay capture changed a ticked snapshot");
            snapshot = Some(on);
        }
        let snapshot = snapshot.unwrap();
        let mut checkpoint = 0.0;
        let mut suffix = 0.0;
        let mut publication = 0.0;
        let mut rebase = 0.0;
        let (image, _) = timed(&mut checkpoint, || {
            persisted.checkpoint_image(snapshot.clone()).unwrap()
        });
        let (journal, _) = timed(&mut suffix, || {
            persisted.replay_suffix(cursor, usize::MAX).unwrap()
        });
        if publishable {
            let players = image.sessions.sessions.iter().map(|one| one.player_id);
            black_box(timed(&mut publication, || {
                committed_snapshot_publication(&persisted, snapshot.clone(), players, usize::MAX)
                    .unwrap()
            }));
        }
        let through = persisted.replay_len();
        cursor = timed(&mut rebase, || {
            persisted.rebase_committed_checkpoint(&image, through)
        });

        // Components, timed again outside the pipeline path.
        let mut snapshot_clone = 0.0;
        let mut checkpoint_encode = 0.0;
        let mut journal_encode = 0.0;
        let mut fnv_rehash = 0.0;
        black_box(timed(&mut snapshot_clone, || snapshot.clone()));
        black_box(timed(&mut checkpoint_encode, || image.encode().unwrap()));
        black_box(timed(&mut journal_encode, || journal.encode().unwrap()));
        black_box(timed(&mut fnv_rehash, || {
            snapshot_hash(snapshot.tick, &snapshot.payload)
        }));
        if batch < WARMUP_BATCHES {
            continue;
        }
        let ticks = batch_ticks as f64;
        let commit = checkpoint + suffix + publication + rebase;
        for (phase, value) in [
            ("1_tick_no_replay", tick_off),
            ("2_tick_replay_capture", tick_on),
            ("3_checkpoint_capture", checkpoint),
            ("3a_snapshot_clone", snapshot_clone),
            ("3b_checkpoint_encode", checkpoint_encode),
            ("3c_fnv_rehash", fnv_rehash),
            ("4_journal_suffix_clone", suffix),
            ("4a_consumer_journal_encode", journal_encode),
            ("5_after_commit_publication", publication),
            ("6_rebase", rebase),
            ("7_persisted_total", tick_on + commit),
            ("8_overhead_vs_no_replay", tick_on + commit - tick_off),
        ] {
            phases.entry(phase).or_default().push(value / ticks);
        }
    }
    // Correctness: the rebased replay still restores the exact live state.
    persisted.freeze_for_recovery();
    let image = persisted.recovery_image().unwrap();
    let restored = MatchRuntime::restore_from_recovery(
        PayloadSimulation::new(payload_bytes, SnapshotScope::Shared, false),
        image,
    )
    .unwrap();
    assert_eq!(restored.snapshot().unwrap(), persisted.snapshot().unwrap());
    report(
        "persisted_tick",
        &format!(
            "payload={payload_bytes} batch_ticks={batch_ticks} players={PLAYERS} publication={}",
            if publishable { "after_commit" } else { "none" }
        ),
        phases,
    );
}

#[test]
#[ignore = "opt-in benchmark: cargo test --locked --release --lib benchmark_persisted_tick_attribution -- --ignored --nocapture"]
#[allow(
    clippy::assertions_on_constants,
    reason = "This benchmark requires an optimized build"
)]
fn benchmark_persisted_tick_attribution() {
    assert!(!cfg!(debug_assertions), "benchmarks require --release");
    for payload_bytes in PERSISTED_PAYLOADS {
        for batch_ticks in BATCH_TICKS {
            persisted_tick_case(payload_bytes, batch_ticks);
        }
    }
}

/// Per tick: shared delivery (one canonical encode, then a borrowed frame per
/// player) against player-scoped delivery (a projection and an encode per
/// player, as `snapshot_for_connection` does). The projection's own hash and
/// copy are game work; the encode adds a verification rehash and a frame copy.
fn player_scoped_case(payload_bytes: usize, players: usize) {
    let simulation = PayloadSimulation::new(payload_bytes, SnapshotScope::PlayerScoped, true);
    let mut runtime = MatchRuntime::new(simulation, 10);
    let leases = admitted(&mut runtime, players);
    let mut phases: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    for batch in 0..WARMUP_BATCHES + SAMPLES {
        let mut shared = 0.0;
        let mut scoped = 0.0;
        let mut projection = 0.0;
        let mut encode = 0.0;
        let mut rehash = 0.0;
        let mut copy = 0.0;
        for _ in 0..SCOPED_TICKS_PER_SAMPLE {
            runtime.advance_tick().unwrap();
            timed(&mut shared, || {
                let canonical = runtime.snapshot().unwrap();
                let publication =
                    snapshot_publication(SnapshotScope::Shared, canonical, None).unwrap();
                for lease in &leases {
                    black_box(snapshot_for_connection(&runtime, *lease, &publication).unwrap());
                }
            });
            timed(&mut scoped, || {
                for lease in &leases {
                    black_box(
                        snapshot_for_connection(
                            &runtime,
                            *lease,
                            &SnapshotPublication::PlayerScoped,
                        )
                        .unwrap(),
                    );
                }
            });
            for lease in &leases {
                let view = timed(&mut projection, || {
                    runtime.snapshot_for(lease.player_id).unwrap()
                });
                black_box(timed(&mut rehash, || {
                    snapshot_hash(view.tick, &view.payload)
                }));
                black_box(timed(&mut copy, || view.payload.to_vec()));
                black_box(timed(&mut encode, || {
                    encode_snapshot(&SnapshotFrame {
                        tick: view.tick,
                        state_hash: view.state_hash,
                        payload: view.payload,
                    })
                    .unwrap()
                }));
            }
        }
        if batch < WARMUP_BATCHES {
            continue;
        }
        let ticks = SCOPED_TICKS_PER_SAMPLE as f64;
        let per_player = ticks * players as f64;
        for (phase, value) in [
            ("1_shared_tick_total", shared / ticks),
            ("2_player_scoped_tick_total", scoped / ticks),
            ("2a_per_player_projection", projection / per_player),
            ("2b_per_player_encode", encode / per_player),
            ("2c_per_player_verify_rehash", rehash / per_player),
            ("2d_per_player_frame_copy", copy / per_player),
        ] {
            phases.entry(phase).or_default().push(value);
        }
    }
    report(
        "player_scoped_snapshot",
        &format!("payload={payload_bytes} players={players}"),
        phases,
    );
}

#[test]
#[ignore = "opt-in benchmark: cargo test --locked --release --lib benchmark_player_scoped_snapshot_scaling -- --ignored --nocapture"]
#[allow(
    clippy::assertions_on_constants,
    reason = "This benchmark requires an optimized build"
)]
fn benchmark_player_scoped_snapshot_scaling() {
    assert!(!cfg!(debug_assertions), "benchmarks require --release");
    for payload_bytes in SCOPED_PAYLOADS {
        for players in SCOPED_PLAYERS {
            player_scoped_case(payload_bytes, players);
        }
    }
}

/// A shared/memoized player-scoped encoding is only sound where projections
/// equal the canonical snapshot. This pins that equivalence today: identical
/// projections encode to exactly the shared frame, and distinct projections
/// decode to their own payloads.
#[test]
fn identical_player_projections_encode_to_the_shared_frame() {
    for distinct in [false, true] {
        let simulation = PayloadSimulation::new(1024, SnapshotScope::PlayerScoped, distinct);
        let mut runtime = MatchRuntime::new(simulation, 10);
        let leases = admitted(&mut runtime, 4);
        runtime.advance_tick().unwrap();
        let shared =
            snapshot_publication(SnapshotScope::Shared, runtime.snapshot().unwrap(), None).unwrap();
        for lease in leases {
            let scoped =
                snapshot_for_connection(&runtime, lease, &SnapshotPublication::PlayerScoped)
                    .unwrap();
            let borrowed = snapshot_for_connection(&runtime, lease, &shared).unwrap();
            let frame = decode_snapshot(&scoped).unwrap();
            let projection = runtime.snapshot_for(lease.player_id).unwrap();
            assert_eq!(frame.tick, projection.tick);
            assert_eq!(frame.state_hash, projection.state_hash);
            assert_eq!(frame.payload, projection.payload);
            assert_eq!(scoped == borrowed, !distinct);
        }
    }
}
