use crate::PlayerId;
use crate::protocol::{CommandLane, MAX_COMMAND_PAYLOAD_BYTES};
use crate::recovery::{RecoveryError, RecoveryImage};
use crate::replay::{LaneSequences, ReplayLog, ReplayRecord};
use crate::runtime_measurements::{RuntimeMeasurements, RuntimeTiming};
use crate::session::{ReconnectToken, SessionError, SessionLease, SessionRegistry};
use crate::simulation::{GameSimulation, SimulationError, SimulationSnapshot, SnapshotScope};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandOutcome {
    Applied,
    IgnoredStale,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeError {
    Session(SessionError),
    Simulation(SimulationError),
    StaleConnection,
    InvalidSequence,
    CommandPayloadTooLarge { maximum: usize, actual: usize },
    Draining,
    Frozen,
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Session(error) => write!(formatter, "session error: {error}"),
            Self::Simulation(error) => write!(formatter, "simulation error: {error}"),
            Self::StaleConnection => write!(formatter, "connection no longer owns the player slot"),
            Self::InvalidSequence => write!(formatter, "command sequence must be non-zero"),
            Self::CommandPayloadTooLarge { maximum, actual } => write!(
                formatter,
                "command payload size {actual} exceeds maximum {maximum}"
            ),
            Self::Draining => write!(formatter, "match is draining and rejects new admissions"),
            Self::Frozen => write!(formatter, "match is frozen for recovery"),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<SessionError> for RuntimeError {
    fn from(error: SessionError) -> Self {
        Self::Session(error)
    }
}

impl From<SimulationError> for RuntimeError {
    fn from(error: SimulationError) -> Self {
        Self::Simulation(error)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeRecoveryError {
    ReplayCaptureDisabled,
    RuntimeNotFrozen,
    PersistenceFailed,
    Recovery(RecoveryError),
}

impl fmt::Display for RuntimeRecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReplayCaptureDisabled => {
                write!(formatter, "runtime recovery requires replay capture")
            }
            Self::PersistenceFailed => {
                write!(formatter, "runtime has an unresolved persistence failure")
            }
            Self::RuntimeNotFrozen => write!(formatter, "runtime must be frozen before recovery"),
            Self::Recovery(error) => write!(formatter, "recovery error: {error}"),
        }
    }
}

impl std::error::Error for RuntimeRecoveryError {}

impl From<RecoveryError> for RuntimeRecoveryError {
    fn from(error: RecoveryError) -> Self {
        Self::Recovery(error)
    }
}

#[derive(Clone, Debug)]
pub struct MatchRuntime<S> {
    simulation: S,
    sessions: SessionRegistry,
    last_sequences: BTreeMap<PlayerId, LaneSequences>,
    replay: Option<ReplayLog>,
    measurements: Option<RuntimeMeasurements>,
    reconnect_grace_ticks: u64,
    draining: bool,
    frozen: bool,
    /// Connections that ended while frozen; their slots enter grace on resume.
    frozen_disconnects: Vec<(PlayerId, u32)>,
    persistence_unresolved: bool,
}

impl<S: GameSimulation> MatchRuntime<S> {
    pub fn new(simulation: S, reconnect_grace_ticks: u64) -> Self {
        Self::build(simulation, reconnect_grace_ticks, false)
    }

    pub fn new_with_replay_capture(simulation: S, reconnect_grace_ticks: u64) -> Self {
        Self::build(simulation, reconnect_grace_ticks, true)
    }

    pub fn restore_from_recovery(
        simulation: S,
        image: RecoveryImage,
    ) -> Result<Self, RuntimeRecoveryError> {
        image.encoded_len()?;
        let max_players = simulation.max_players();
        let simulation = image.restore_simulation(simulation)?;
        let sessions = SessionRegistry::restore(
            max_players,
            image.reconnect_grace_ticks,
            image.current_tick,
            &image.sessions,
        )
        .map_err(RecoveryError::from)?;
        let last_sequences = image.lane_watermarks();
        Ok(Self {
            simulation,
            sessions,
            last_sequences,
            replay: Some(image.replay),
            measurements: None,
            reconnect_grace_ticks: image.reconnect_grace_ticks,
            draining: false,
            frozen: false,
            frozen_disconnects: Vec::new(),
            persistence_unresolved: false,
        })
    }

    fn build(simulation: S, reconnect_grace_ticks: u64, capture_replay: bool) -> Self {
        let max_players = simulation.max_players();
        Self {
            simulation,
            sessions: SessionRegistry::new(max_players, reconnect_grace_ticks),
            last_sequences: BTreeMap::new(),
            replay: capture_replay.then(ReplayLog::default),
            measurements: None,
            reconnect_grace_ticks,
            draining: false,
            frozen: false,
            frozen_disconnects: Vec::new(),
            persistence_unresolved: false,
        }
    }

    /// Collects elapsed measurements for this runtime in a caller-owned scope.
    #[must_use]
    pub fn with_measurements(mut self, measurements: RuntimeMeasurements) -> Self {
        self.measurements = Some(measurements);
        self
    }

    pub(crate) fn measurements(&self) -> Option<&RuntimeMeasurements> {
        self.measurements.as_ref()
    }

    /// Read-only view of the hosted simulation for trusted, game-specific
    /// queries under the runtime lock (for example capturing durable records
    /// between ticks without a canonical snapshot round trip). Mutation still
    /// goes only through admission, commands, host input and ticks.
    pub fn simulation(&self) -> &S {
        &self.simulation
    }

    pub fn tick_hz(&self) -> u16 {
        self.simulation.tick_hz()
    }

    pub fn max_players(&self) -> usize {
        self.simulation.max_players()
    }

    pub fn current_tick(&self) -> u64 {
        self.simulation.current_tick()
    }

    pub fn snapshot_scope(&self) -> SnapshotScope {
        self.simulation.snapshot_scope()
    }

    pub fn slot_count(&self) -> usize {
        self.sessions.slot_count()
    }

    pub fn active_count(&self) -> usize {
        self.sessions.active_count()
    }

    pub fn is_draining(&self) -> bool {
        self.draining
    }

    pub fn is_frozen(&self) -> bool {
        self.frozen
    }

    pub fn replay_log(&self) -> Option<&ReplayLog> {
        self.replay.as_ref()
    }

    pub fn begin_drain(&mut self) {
        self.draining = true;
    }

    pub fn freeze_for_recovery(&mut self) {
        self.draining = true;
        self.frozen = true;
    }

    pub fn resume_after_failed_recovery(&mut self) {
        if self.persistence_unresolved {
            return;
        }
        self.frozen = false;
        self.draining = false;
        for (player_id, connection_epoch) in std::mem::take(&mut self.frozen_disconnects) {
            self.disconnect(player_id, connection_epoch);
        }
    }

    /// Captures an immutable canonical baseline and starts a new replay suffix.
    /// The simulation must implement `restore_checkpoint` for cold recovery.
    /// No I/O is performed. Keep the previous durable checkpoint/journal until this
    /// returned image is safely stored; capture alone is not a durability commit.
    pub fn checkpoint_replay(&mut self) -> Result<RecoveryImage, RuntimeRecoveryError> {
        let snapshot = self.simulation.snapshot().map_err(RecoveryError::from)?;
        let (image, _) = self.checkpoint_image(snapshot)?;
        self.install_checkpoint(&image);
        Ok(image)
    }

    /// Captures and validates a canonical checkpoint image and returns its
    /// encoded size alongside, without encoding it: this runs under the runtime
    /// lock, and the consumer encodes the image where it stores it.
    pub(crate) fn checkpoint_image(
        &self,
        snapshot: SimulationSnapshot,
    ) -> Result<(RecoveryImage, usize), RuntimeRecoveryError> {
        if self.persistence_unresolved {
            return Err(RuntimeRecoveryError::PersistenceFailed);
        }
        if self.replay.is_none() {
            return Err(RuntimeRecoveryError::ReplayCaptureDisabled);
        }
        let sessions = self.sessions.recovery_snapshot(snapshot.tick);
        let players = sessions
            .sessions
            .iter()
            .map(|session| {
                let watermarks = self
                    .last_sequences
                    .get(&session.player_id)
                    .copied()
                    .unwrap_or_default();
                crate::ReplayPlayerWatermarks {
                    player_id: session.player_id,
                    datagram_sequence: watermarks.get(CommandLane::Datagram),
                    reliable_sequence: watermarks.get(CommandLane::Reliable),
                }
            })
            .collect();
        let current_tick = snapshot.tick;
        let mut replay = ReplayLog::default();
        replay.append(ReplayRecord::Baseline {
            baseline: crate::ReplayBaseline {
                snapshot,
                highest_player_id: sessions.next_player_id - 1,
                players,
            },
        });
        let image = RecoveryImage {
            current_tick,
            reconnect_grace_ticks: self.reconnect_grace_ticks,
            replay,
            sessions,
        };
        let encoded_bytes = image.encoded_len()?;
        Ok((image, encoded_bytes))
    }

    pub(crate) fn install_checkpoint(&mut self, image: &RecoveryImage) {
        self.replay = Some(image.replay.clone());
    }
    /// Compacts the in-memory replay onto a newly committed checkpoint while
    /// keeping every record captured after it (`through` is the replay length
    /// when that checkpoint was captured), so ticks simulated during the commit
    /// stay journaled for the next one. Returns the rebased cursor.
    pub(crate) fn rebase_committed_checkpoint(
        &mut self,
        image: &RecoveryImage,
        through: usize,
    ) -> usize {
        let base = image.replay.records().len();
        if let Some(replay) = &mut self.replay {
            replay.rebase(&image.replay, through);
        }
        base
    }
    pub(crate) fn replay_len(&self) -> usize {
        self.replay
            .as_ref()
            .map_or(0, |replay| replay.records().len())
    }
    pub(crate) fn fail_persistence(&mut self) {
        self.persistence_unresolved = true;
        self.freeze_for_recovery();
    }

    pub(crate) fn replay_suffix(
        &self,
        from: usize,
        maximum: usize,
    ) -> Result<(ReplayLog, usize), RuntimeRecoveryError> {
        self.replay
            .as_ref()
            .ok_or(RuntimeRecoveryError::ReplayCaptureDisabled)?
            .suffix(from, maximum)
            .map_err(RecoveryError::from)
            .map_err(RuntimeRecoveryError::from)
    }

    /// Encoded size of the journal segment `replay_suffix(from, _)` would
    /// produce, without copying it.
    pub(crate) fn replay_suffix_bytes(&self, from: usize) -> Result<usize, RuntimeRecoveryError> {
        self.replay
            .as_ref()
            .ok_or(RuntimeRecoveryError::ReplayCaptureDisabled)?
            .suffix_bytes(from)
            .map_err(RecoveryError::from)
            .map_err(RuntimeRecoveryError::from)
    }

    pub fn recovery_image(&self) -> Result<RecoveryImage, RuntimeRecoveryError> {
        if self.persistence_unresolved {
            return Err(RuntimeRecoveryError::PersistenceFailed);
        }
        if !self.frozen {
            return Err(RuntimeRecoveryError::RuntimeNotFrozen);
        }
        let mut replay = self
            .replay
            .clone()
            .ok_or(RuntimeRecoveryError::ReplayCaptureDisabled)?;
        let snapshot = self.simulation.snapshot().map_err(RecoveryError::from)?;
        let checkpoint_matches = matches!(
            replay.records().last(),
            Some(ReplayRecord::Checkpoint { snapshot: previous }) if previous == &snapshot
        );
        if !checkpoint_matches {
            replay.append(ReplayRecord::Checkpoint {
                snapshot: snapshot.clone(),
            });
        }
        let image = RecoveryImage {
            current_tick: snapshot.tick,
            reconnect_grace_ticks: self.reconnect_grace_ticks,
            replay,
            sessions: self.sessions.recovery_snapshot(snapshot.tick),
        };
        image.encoded_len()?;
        Ok(image)
    }

    pub fn admit(&mut self, token: ReconnectToken) -> Result<SessionLease, RuntimeError> {
        let measurements = self.measurements.clone();
        RuntimeMeasurements::time_cpu(measurements.as_ref(), RuntimeTiming::Admission, || {
            self.admit_inner(token)
        })
    }

    fn admit_inner(&mut self, token: ReconnectToken) -> Result<SessionLease, RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        if self.draining {
            return Err(RuntimeError::Draining);
        }
        let lease = self.sessions.admit(token)?;
        if let Err(error) = self.simulation.add_player(lease.player_id) {
            self.sessions.remove_slot(lease.player_id);
            return Err(error.into());
        }
        self.last_sequences
            .insert(lease.player_id, LaneSequences::default());
        self.record(ReplayRecord::PlayerAdmitted {
            tick: self.current_tick(),
            player_id: lease.player_id,
        });
        Ok(lease)
    }

    pub fn reconnect(
        &mut self,
        previous_token: ReconnectToken,
        replacement_token: ReconnectToken,
    ) -> Result<SessionLease, RuntimeError> {
        let measurements = self.measurements.clone();
        RuntimeMeasurements::time_cpu(measurements.as_ref(), RuntimeTiming::Reconnect, || {
            self.reconnect_inner(previous_token, replacement_token)
        })
    }

    fn reconnect_inner(
        &mut self,
        previous_token: ReconnectToken,
        replacement_token: ReconnectToken,
    ) -> Result<SessionLease, RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        let current_tick = self.current_tick();
        let lease = self
            .sessions
            .reconnect(previous_token, replacement_token, current_tick)?;
        self.simulation.connection_changed(lease.player_id);
        Ok(lease)
    }

    /// Ends the connection and starts its reconnect grace. A frozen runtime
    /// stays unchanged and returns `false`; the disconnect then takes effect if
    /// [`MatchRuntime::resume_after_failed_recovery`] resumes the match.
    pub fn disconnect(&mut self, player_id: PlayerId, connection_epoch: u32) -> bool {
        if self.frozen {
            if self.sessions.owns_connection(player_id, connection_epoch) {
                self.frozen_disconnects.push((player_id, connection_epoch));
            }
            return false;
        }
        let current_tick = self.current_tick();
        let disconnected = self
            .sessions
            .disconnect(player_id, connection_epoch, current_tick);
        if disconnected {
            self.simulation.connection_changed(player_id);
        }
        disconnected
    }

    pub(crate) fn abort_admission(
        &mut self,
        player_id: PlayerId,
        connection_epoch: u32,
    ) -> Result<bool, RuntimeError> {
        if self.frozen || !self.sessions.owns_connection(player_id, connection_epoch) {
            return Ok(false);
        }
        let removed = match self.simulation.try_remove_player(player_id) {
            Ok(removed) => removed,
            Err(error) => {
                self.disconnect(player_id, connection_epoch);
                return Err(error.into());
            }
        };
        if !removed {
            return Ok(false);
        }
        if !self.sessions.remove_slot(player_id) {
            return Ok(false);
        }
        self.last_sequences.remove(&player_id);
        self.record(ReplayRecord::PlayerRemoved {
            tick: self.current_tick(),
            player_id,
        });
        Ok(true)
    }

    pub(crate) fn validate_connection(
        &self,
        player_id: PlayerId,
        connection_epoch: u32,
    ) -> Result<(), RuntimeError> {
        if self.sessions.owns_connection(player_id, connection_epoch) {
            Ok(())
        } else {
            Err(RuntimeError::StaleConnection)
        }
    }

    /// Applies trusted server data in order with commands, before the next tick.
    /// No client wire route calls this API. Rejected inputs are not recorded.
    pub fn submit_host_input(
        &mut self,
        player_id: PlayerId,
        payload: &[u8],
    ) -> Result<(), RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        if self.draining {
            return Err(RuntimeError::Draining);
        }
        if !self.last_sequences.contains_key(&player_id) {
            return Err(RuntimeError::StaleConnection);
        }
        if payload.len() > MAX_COMMAND_PAYLOAD_BYTES {
            return Err(RuntimeError::CommandPayloadTooLarge {
                maximum: MAX_COMMAND_PAYLOAD_BYTES,
                actual: payload.len(),
            });
        }
        self.simulation.apply_host_input(player_id, payload)?;
        if let Some(replay) = &mut self.replay {
            replay.append(ReplayRecord::HostInputApplied {
                tick: self.simulation.current_tick(),
                player_id,
                payload: payload.to_vec(),
            });
        }
        Ok(())
    }

    /// Applies trusted match-level server data in order with commands, before the
    /// next tick. Unlike [`MatchRuntime::submit_host_input`] it names no player,
    /// so it works with nobody admitted. No client wire route calls this API.
    /// Rejected inputs are not recorded.
    pub fn submit_match_input(&mut self, payload: &[u8]) -> Result<(), RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        if self.draining {
            return Err(RuntimeError::Draining);
        }
        if payload.len() > MAX_COMMAND_PAYLOAD_BYTES {
            return Err(RuntimeError::CommandPayloadTooLarge {
                maximum: MAX_COMMAND_PAYLOAD_BYTES,
                actual: payload.len(),
            });
        }
        self.simulation.apply_match_input(payload)?;
        if let Some(replay) = &mut self.replay {
            replay.append(ReplayRecord::MatchInputApplied {
                tick: self.simulation.current_tick(),
                payload: payload.to_vec(),
            });
        }
        Ok(())
    }

    /// Submits a command on the datagram lane.
    pub fn submit_command(
        &mut self,
        player_id: PlayerId,
        connection_epoch: u32,
        sequence: u32,
        payload: &[u8],
    ) -> Result<CommandOutcome, RuntimeError> {
        self.submit_lane_command(
            player_id,
            connection_epoch,
            CommandLane::Datagram,
            sequence,
            payload,
        )
    }

    /// Submits a command on `lane`.
    ///
    /// Each lane has its own per-player watermark: a sequence at or below it returns
    /// [`CommandOutcome::IgnoredStale`] and is not applied again. Both watermarks
    /// survive reconnects and are dropped only when the player is removed. Errors,
    /// including recoverable simulation rejections, consume neither the sequence nor
    /// replay admission.
    pub fn submit_lane_command(
        &mut self,
        player_id: PlayerId,
        connection_epoch: u32,
        lane: CommandLane,
        sequence: u32,
        payload: &[u8],
    ) -> Result<CommandOutcome, RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        if sequence == 0 {
            return Err(RuntimeError::InvalidSequence);
        }
        self.validate_connection(player_id, connection_epoch)?;
        let last_sequence = self
            .last_sequences
            .get(&player_id)
            .map(|sequences| sequences.get(lane))
            .ok_or(RuntimeError::StaleConnection)?;
        if sequence <= last_sequence {
            return Ok(CommandOutcome::IgnoredStale);
        }
        if payload.len() > MAX_COMMAND_PAYLOAD_BYTES {
            return Err(RuntimeError::CommandPayloadTooLarge {
                maximum: MAX_COMMAND_PAYLOAD_BYTES,
                actual: payload.len(),
            });
        }
        RuntimeMeasurements::time_cpu(self.measurements.as_ref(), RuntimeTiming::Command, || {
            self.simulation
                .apply_lane_command(player_id, lane, sequence, payload)
        })?;
        if let Some(sequences) = self.last_sequences.get_mut(&player_id) {
            sequences.set(lane, sequence);
        }
        if let Some(replay) = &mut self.replay {
            replay.append(ReplayRecord::CommandApplied {
                tick: self.simulation.current_tick(),
                player_id,
                lane,
                sequence,
                payload: payload.to_vec(),
            });
        }
        Ok(CommandOutcome::Applied)
    }

    pub fn advance_tick(&mut self) -> Result<SimulationSnapshot, RuntimeError> {
        if self.frozen {
            return Err(RuntimeError::Frozen);
        }
        let current_tick = self.current_tick();
        let mut expired = self.sessions.expired_player_ids(current_tick);
        for player_id in self.simulation.expired_admissions() {
            if self.last_sequences.contains_key(&player_id) && !expired.contains(&player_id) {
                expired.push(player_id);
            }
        }
        for player_id in expired {
            if !self.simulation.try_remove_player(player_id)? {
                return Err(SimulationError::new(format!(
                    "simulation did not contain expired player {player_id}"
                ))
                .into());
            }
            self.sessions.remove_slot(player_id);
            self.last_sequences.remove(&player_id);
            self.record(ReplayRecord::PlayerRemoved {
                tick: current_tick,
                player_id,
            });
        }
        RuntimeMeasurements::time_cpu(
            self.measurements.as_ref(),
            RuntimeTiming::SimulationTick,
            || self.simulation.advance_tick(),
        )?;
        let snapshot = self.snapshot()?;
        if let Some(replay) = &mut self.replay {
            if snapshot.payload.len() > crate::replay::FULL_CHECKPOINT_PAYLOAD_THRESHOLD {
                replay.append(ReplayRecord::DigestCheckpoint {
                    tick: snapshot.tick,
                    digest: crate::replay::canonical_digest(&snapshot),
                });
            } else {
                replay.append(ReplayRecord::Checkpoint {
                    snapshot: snapshot.clone(),
                });
            }
        }
        Ok(snapshot)
    }

    pub fn snapshot(&self) -> Result<SimulationSnapshot, RuntimeError> {
        Ok(RuntimeMeasurements::time_cpu(
            self.measurements.as_ref(),
            RuntimeTiming::CanonicalSnapshot,
            || self.simulation.snapshot(),
        )?)
    }

    pub fn snapshot_for(&self, player_id: PlayerId) -> Result<SimulationSnapshot, RuntimeError> {
        Ok(RuntimeMeasurements::time_cpu(
            self.measurements.as_ref(),
            RuntimeTiming::PlayerProjection,
            || {
                self.simulation.snapshot_for_with_context(
                    player_id,
                    crate::PlayerSnapshotContext {
                        sessions: &self.sessions,
                    },
                )
            },
        )?)
    }

    fn record(&mut self, record: ReplayRecord) {
        if let Some(replay) = &mut self.replay {
            replay.append(record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::{ReplayRecord, verify_replay};
    use crate::simulation::SimulationSnapshot;

    #[test]
    fn runtime_measurements_do_not_change_ticked_snapshots() {
        let mut plain = MatchRuntime::new(FakeSimulation::default(), 0);
        let measurements = RuntimeMeasurements::default();
        let mut observed = plain.clone().with_measurements(measurements.clone());
        assert_eq!(
            plain.advance_tick().unwrap(),
            observed.advance_tick().unwrap()
        );
        let windows = measurements.snapshot();
        for timing in [
            RuntimeTiming::SimulationTick,
            RuntimeTiming::CanonicalSnapshot,
        ] {
            assert_eq!(
                windows
                    .iter()
                    .map(|window| window.timing(timing).count)
                    .sum::<u64>(),
                1
            );
        }
    }

    #[test]
    fn connection_lost_while_frozen_is_reconnectable_after_failed_recovery() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 2);
        let first = runtime.admit(ReconnectToken([1; 16])).unwrap();
        let second = runtime.admit(ReconnectToken([2; 16])).unwrap();
        runtime.freeze_for_recovery();
        let frozen = runtime.recovery_image().unwrap();
        for lease in [first, second] {
            assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch));
        }
        assert_eq!(runtime.recovery_image().unwrap(), frozen);

        runtime.resume_after_failed_recovery();

        assert_eq!(runtime.active_count(), 0);
        let resumed = runtime
            .reconnect(first.reconnect_token, ReconnectToken([3; 16]))
            .unwrap();
        assert_eq!(resumed.player_id, first.player_id);
        for _ in 0..4 {
            runtime.advance_tick().unwrap();
        }
        assert_eq!(runtime.slot_count(), 1, "the abandoned slot must expire");
        assert_eq!(runtime.active_count(), 1);
    }

    #[derive(Clone, Debug, Default)]
    struct FakeSimulation {
        tick: u64,
        players: Vec<PlayerId>,
        commands: Vec<(PlayerId, u32, Vec<u8>)>,
        connection_changes: Vec<PlayerId>,
        expired_admissions: Vec<PlayerId>,
    }

    impl GameSimulation for FakeSimulation {
        fn connection_changed(&mut self, player_id: PlayerId) {
            self.connection_changes.push(player_id);
        }
        fn expired_admissions(&self) -> Vec<PlayerId> {
            self.expired_admissions.clone()
        }
        fn tick_hz(&self) -> u16 {
            20
        }

        fn max_players(&self) -> usize {
            2
        }

        fn current_tick(&self) -> u64 {
            self.tick
        }

        fn add_player(&mut self, player_id: PlayerId) -> Result<(), SimulationError> {
            self.players.push(player_id);
            Ok(())
        }

        fn remove_player(&mut self, player_id: PlayerId) -> bool {
            let before = self.players.len();
            self.players.retain(|candidate| *candidate != player_id);
            self.players.len() != before
        }

        fn apply_command(
            &mut self,
            player_id: PlayerId,
            sequence: u32,
            payload: &[u8],
        ) -> Result<(), SimulationError> {
            self.commands.push((player_id, sequence, payload.to_vec()));
            Ok(())
        }

        fn advance_tick(&mut self) -> Result<(), SimulationError> {
            self.tick += 1;
            Ok(())
        }

        fn snapshot_for_with_context(
            &self,
            player_id: PlayerId,
            context: crate::PlayerSnapshotContext<'_>,
        ) -> Result<SimulationSnapshot, SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                vec![u8::from(context.is_connected(player_id))],
            ))
        }

        fn snapshot(&self) -> Result<SimulationSnapshot, SimulationError> {
            let mut payload = vec![self.players.len() as u8];
            for (player_id, sequence, command) in &self.commands {
                payload.extend_from_slice(&player_id.to_be_bytes());
                payload.extend_from_slice(&sequence.to_be_bytes());
                payload.extend_from_slice(command);
            }
            Ok(SimulationSnapshot::new(self.tick, payload))
        }
    }

    #[test]
    fn large_canonical_state_uses_digest_ticks_and_full_recovery_checkpoint() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        runtime
            .submit_command(lease.player_id, lease.connection_epoch, 1, &[7; 1024])
            .unwrap();
        for _ in 0..100 {
            runtime.advance_tick().unwrap();
        }
        runtime
            .submit_command(lease.player_id, lease.connection_epoch, 2, &[9; 1024])
            .unwrap();
        let expected = runtime.advance_tick().unwrap();
        runtime.freeze_for_recovery();
        let image = runtime.recovery_image().unwrap();
        assert_eq!(
            image
                .replay
                .records()
                .iter()
                .filter(|record| matches!(record, ReplayRecord::DigestCheckpoint { .. }))
                .count(),
            101
        );
        assert!(
            matches!(image.replay.records().last(), Some(ReplayRecord::Checkpoint { snapshot }) if snapshot == &expected)
        );
        let bytes = image.encode().unwrap();
        assert!(
            bytes.len() < 10_000,
            "full canonical state retained at every tick"
        );
        let restored = MatchRuntime::restore_from_recovery(
            FakeSimulation::default(),
            RecoveryImage::decode(&bytes).unwrap(),
        )
        .unwrap();
        assert_eq!(restored.snapshot().unwrap(), expected);
    }

    #[test]
    fn connection_notifications_are_fenced_and_presentation_only() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        let canonical = runtime.snapshot().unwrap();
        assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch + 1));
        assert!(runtime.simulation.connection_changes.is_empty());
        assert!(runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert!(runtime.reconnect(token(9), token(2)).is_err());
        assert_eq!(runtime.simulation.connection_changes, [lease.player_id]);
        let resumed = runtime.reconnect(token(1), token(2)).unwrap();
        assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert_eq!(
            runtime.simulation.connection_changes,
            [lease.player_id, lease.player_id]
        );
        assert_eq!(runtime.snapshot().unwrap(), canonical);
        assert_eq!(resumed.connection_epoch, lease.connection_epoch + 1);
        runtime.freeze_for_recovery();
        let mut restored = MatchRuntime::restore_from_recovery(
            FakeSimulation::default(),
            runtime.recovery_image().unwrap(),
        )
        .unwrap();
        assert!(restored.simulation.connection_changes.is_empty());
        restored.reconnect(token(2), token(3)).unwrap();
        assert_eq!(restored.simulation.connection_changes, [lease.player_id]);
        assert_eq!(restored.snapshot().unwrap(), canonical);
    }

    #[test]
    fn player_projection_presence_tracks_fenced_sessions_and_recovery() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        assert_eq!(runtime.snapshot_for(lease.player_id).unwrap().payload, [1]);
        let canonical = runtime.snapshot().unwrap();
        assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch + 1));
        assert_eq!(runtime.snapshot_for(lease.player_id).unwrap().payload, [1]);
        assert!(runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert_eq!(runtime.snapshot_for(lease.player_id).unwrap().payload, [0]);
        assert_eq!(runtime.snapshot().unwrap(), canonical);
        let next = runtime.reconnect(token(1), token(2)).unwrap();
        assert!(!runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert_eq!(runtime.snapshot_for(next.player_id).unwrap().payload, [1]);
        runtime.freeze_for_recovery();
        let mut restored = MatchRuntime::restore_from_recovery(
            FakeSimulation::default(),
            runtime.recovery_image().unwrap(),
        )
        .unwrap();
        assert_eq!(restored.snapshot_for(next.player_id).unwrap().payload, [0]);
        let resumed = restored.reconnect(token(2), token(3)).unwrap();
        assert_eq!(
            restored.snapshot_for(resumed.player_id).unwrap().payload,
            [1]
        );
        assert_eq!(restored.snapshot().unwrap(), canonical);
        assert!(restored.disconnect(resumed.player_id, resumed.connection_epoch));
        for _ in 0..12 {
            restored.advance_tick().unwrap();
        }
        assert_eq!(
            restored.snapshot_for(resumed.player_id).unwrap().payload,
            [0]
        );
    }

    fn token(value: u8) -> ReconnectToken {
        ReconnectToken([value; crate::RECONNECT_TOKEN_BYTES])
    }

    #[derive(Clone, Debug, Default)]
    struct PrivateSimulation {
        tick: u64,
        secrets: BTreeMap<PlayerId, u8>,
    }

    impl GameSimulation for PrivateSimulation {
        fn tick_hz(&self) -> u16 {
            20
        }

        fn max_players(&self) -> usize {
            2
        }

        fn current_tick(&self) -> u64 {
            self.tick
        }

        fn add_player(&mut self, player_id: PlayerId) -> Result<(), SimulationError> {
            self.secrets.insert(player_id, 0);
            Ok(())
        }

        fn remove_player(&mut self, player_id: PlayerId) -> bool {
            self.secrets.remove(&player_id).is_some()
        }

        fn apply_command(
            &mut self,
            player_id: PlayerId,
            _sequence: u32,
            payload: &[u8],
        ) -> Result<(), SimulationError> {
            let secret = payload
                .first()
                .copied()
                .ok_or_else(|| SimulationError::new("private command must carry one byte"))?;
            let slot = self
                .secrets
                .get_mut(&player_id)
                .ok_or_else(|| SimulationError::new("unknown private player"))?;
            *slot = secret;
            Ok(())
        }

        fn advance_tick(&mut self) -> Result<(), SimulationError> {
            self.tick += 1;
            Ok(())
        }

        fn snapshot_scope(&self) -> SnapshotScope {
            SnapshotScope::PlayerScoped
        }

        fn snapshot(&self) -> Result<SimulationSnapshot, SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                self.secrets.values().copied().collect(),
            ))
        }

        fn snapshot_for(&self, player_id: PlayerId) -> Result<SimulationSnapshot, SimulationError> {
            let secret = self
                .secrets
                .get(&player_id)
                .copied()
                .ok_or_else(|| SimulationError::new("unknown private player"))?;
            Ok(SimulationSnapshot::new(self.tick, vec![secret]))
        }
    }

    #[test]
    fn player_scoped_snapshots_keep_canonical_state_off_the_client_projection() {
        let mut runtime = MatchRuntime::new(PrivateSimulation::default(), 10);
        let first = runtime.admit(token(1)).unwrap();
        let second = runtime.admit(token(2)).unwrap();

        runtime
            .submit_command(first.player_id, first.connection_epoch, 1, &[11])
            .unwrap();
        runtime
            .submit_command(second.player_id, second.connection_epoch, 1, &[22])
            .unwrap();

        assert_eq!(runtime.snapshot_scope(), SnapshotScope::PlayerScoped);
        assert_eq!(runtime.snapshot().unwrap().payload, vec![11, 22]);
        assert_eq!(
            runtime.snapshot_for(first.player_id).unwrap().payload,
            vec![11]
        );
        assert_eq!(
            runtime.snapshot_for(second.player_id).unwrap().payload,
            vec![22]
        );
    }

    #[test]
    fn runtime_owns_command_sequencing() {
        let mut runtime = MatchRuntime::new(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        assert_eq!(
            runtime
                .submit_command(lease.player_id, lease.connection_epoch, 1, b"a")
                .unwrap(),
            CommandOutcome::Applied
        );
        let oversized_stale = vec![0_u8; MAX_COMMAND_PAYLOAD_BYTES + 1];
        assert_eq!(
            runtime
                .submit_command(lease.player_id, lease.connection_epoch, 1, &oversized_stale,)
                .unwrap(),
            CommandOutcome::IgnoredStale
        );
    }

    #[test]
    fn oversized_new_command_is_rejected_before_simulation_or_replay_mutation() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        let oversized = vec![0_u8; MAX_COMMAND_PAYLOAD_BYTES + 1];

        assert_eq!(
            runtime.submit_command(lease.player_id, lease.connection_epoch, 1, &oversized,),
            Err(RuntimeError::CommandPayloadTooLarge {
                maximum: MAX_COMMAND_PAYLOAD_BYTES,
                actual: MAX_COMMAND_PAYLOAD_BYTES + 1,
            })
        );
        assert!(runtime.simulation.commands.is_empty());
        let replay = runtime.replay_log().unwrap();
        assert_eq!(replay.records().len(), 1);
        assert!(replay.encode().is_ok());
    }

    #[test]
    fn stale_connection_cannot_submit_after_reconnect() {
        let mut runtime = MatchRuntime::new(FakeSimulation::default(), 10);
        let first = runtime.admit(token(1)).unwrap();
        assert!(runtime.disconnect(first.player_id, first.connection_epoch));
        let second = runtime.reconnect(token(1), token(2)).unwrap();
        assert_eq!(
            runtime.submit_command(first.player_id, first.connection_epoch, 1, b"stale"),
            Err(RuntimeError::StaleConnection)
        );
        assert_eq!(
            runtime
                .submit_command(second.player_id, second.connection_epoch, 1, b"fresh")
                .unwrap(),
            CommandOutcome::Applied
        );
    }

    #[test]
    fn replay_capture_records_only_applied_commands_and_checkpoints() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        assert_eq!(
            runtime
                .submit_command(lease.player_id, lease.connection_epoch, 1, b"accepted")
                .unwrap(),
            CommandOutcome::Applied
        );
        assert_eq!(
            runtime
                .submit_command(lease.player_id, lease.connection_epoch, 1, b"stale")
                .unwrap(),
            CommandOutcome::IgnoredStale
        );
        let expected = runtime.advance_tick().unwrap();

        let replay = runtime.replay_log().unwrap();
        assert_eq!(replay.records().len(), 3);
        assert!(matches!(
            replay.records()[0],
            ReplayRecord::PlayerAdmitted { player_id: 1, .. }
        ));
        assert!(matches!(
            replay.records()[1],
            ReplayRecord::CommandApplied {
                player_id: 1,
                sequence: 1,
                ..
            }
        ));
        assert_eq!(
            replay.records()[2],
            ReplayRecord::Checkpoint {
                snapshot: expected.clone()
            }
        );

        let verification = verify_replay(FakeSimulation::default(), replay).unwrap();
        assert_eq!(verification.checkpoints_verified, 1);
        assert_eq!(verification.final_snapshot, expected);
    }

    #[test]
    fn replay_capture_records_expired_player_before_next_tick() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 1);
        let lease = runtime.admit(token(1)).unwrap();
        assert!(runtime.disconnect(lease.player_id, lease.connection_epoch));
        runtime.advance_tick().unwrap();
        runtime.advance_tick().unwrap();
        runtime.advance_tick().unwrap();

        assert!(
            runtime
                .replay_log()
                .unwrap()
                .records()
                .iter()
                .any(|record| {
                    matches!(
                        record,
                        ReplayRecord::PlayerRemoved {
                            tick: 2,
                            player_id: 1
                        }
                    )
                })
        );
        verify_replay(FakeSimulation::default(), runtime.replay_log().unwrap()).unwrap();
    }

    #[test]
    fn expired_admissions_free_their_slot_and_replay() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let waiting = runtime.admit(token(1)).unwrap();
        let admitted = runtime.admit(token(2)).unwrap();
        assert!(matches!(
            runtime.admit(token(3)),
            Err(RuntimeError::Session(_))
        ));
        runtime.advance_tick().unwrap();
        // Unknown players are ignored; a known one loses its slot before the tick.
        runtime.simulation.expired_admissions = vec![waiting.player_id, 99];
        runtime.advance_tick().unwrap();
        runtime.simulation.expired_admissions.clear();
        assert_eq!(runtime.slot_count(), 1);
        assert_eq!(runtime.simulation().players, vec![admitted.player_id]);
        assert!(
            runtime
                .validate_connection(waiting.player_id, waiting.connection_epoch)
                .is_err()
        );
        assert!(runtime.submit_host_input(waiting.player_id, &[1]).is_err());
        runtime.admit(token(3)).unwrap();
        runtime.advance_tick().unwrap();
        assert!(runtime.replay_log().unwrap().records().iter().any(|record| {
            matches!(
                record,
                ReplayRecord::PlayerRemoved { tick: 1, player_id } if *player_id == waiting.player_id
            )
        }));
        verify_replay(FakeSimulation::default(), runtime.replay_log().unwrap()).unwrap();
    }

    #[test]
    fn draining_blocks_new_admission_but_still_allows_reconnect() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let first = runtime.admit(token(1)).unwrap();
        assert!(runtime.disconnect(first.player_id, first.connection_epoch));
        runtime.begin_drain();
        assert_eq!(runtime.admit(token(2)), Err(RuntimeError::Draining));
        assert_eq!(
            runtime.reconnect(token(1), token(3)).unwrap().player_id,
            first.player_id
        );
    }

    #[test]
    fn aborted_admission_releases_capacity_and_keeps_replay_valid() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();

        assert!(
            runtime
                .abort_admission(lease.player_id, lease.connection_epoch)
                .unwrap()
        );
        assert_eq!(runtime.slot_count(), 0);
        assert_eq!(runtime.active_count(), 0);
        assert!(runtime.simulation.players.is_empty());

        runtime.advance_tick().unwrap();
        verify_replay(FakeSimulation::default(), runtime.replay_log().unwrap()).unwrap();
    }

    #[test]
    fn failed_recovery_can_resume_runtime_without_state_loss() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        runtime.freeze_for_recovery();
        runtime.resume_after_failed_recovery();
        assert!(!runtime.is_draining());
        assert!(!runtime.is_frozen());
        assert_eq!(
            runtime
                .submit_command(lease.player_id, lease.connection_epoch, 1, b"resume")
                .unwrap(),
            CommandOutcome::Applied
        );
    }

    #[test]
    fn frozen_runtime_round_trips_through_recovery() {
        let mut runtime = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 10);
        let lease = runtime.admit(token(1)).unwrap();
        runtime
            .submit_command(lease.player_id, lease.connection_epoch, 1, b"move")
            .unwrap();
        let expected = runtime.advance_tick().unwrap();
        runtime.freeze_for_recovery();
        assert_eq!(
            runtime.submit_command(lease.player_id, lease.connection_epoch, 2, b"late"),
            Err(RuntimeError::Frozen)
        );
        assert_eq!(runtime.advance_tick(), Err(RuntimeError::Frozen));

        let image = runtime.recovery_image().unwrap();
        let mut restored =
            MatchRuntime::restore_from_recovery(FakeSimulation::default(), image).unwrap();
        assert_eq!(restored.snapshot().unwrap(), expected);
        assert_eq!(restored.active_count(), 0);
        let reconnected = restored.reconnect(token(1), token(2)).unwrap();
        assert_eq!(reconnected.player_id, lease.player_id);
        assert_eq!(reconnected.connection_epoch, lease.connection_epoch + 1);
        assert_eq!(
            restored
                .submit_command(
                    reconnected.player_id,
                    reconnected.connection_epoch,
                    1,
                    b"stale"
                )
                .unwrap(),
            CommandOutcome::IgnoredStale
        );
        assert_eq!(
            restored
                .submit_command(
                    reconnected.player_id,
                    reconnected.connection_epoch,
                    2,
                    b"new"
                )
                .unwrap(),
            CommandOutcome::Applied
        );
    }
    #[test]
    fn replay_capture_does_not_change_live_command_or_tick_results() {
        let mut captured = MatchRuntime::new_with_replay_capture(FakeSimulation::default(), 2);
        let mut uncaptured = MatchRuntime::new(FakeSimulation::default(), 2);
        let first = captured.admit(token(1)).unwrap();
        let second = uncaptured.admit(token(1)).unwrap();
        for sequence in [1, 1, 3, 2, 4] {
            let payload = vec![sequence as u8; MAX_COMMAND_PAYLOAD_BYTES];
            assert_eq!(
                captured.submit_command(
                    first.player_id,
                    first.connection_epoch,
                    sequence,
                    &payload
                ),
                uncaptured.submit_command(
                    second.player_id,
                    second.connection_epoch,
                    sequence,
                    &payload
                )
            );
            assert_eq!(
                captured.advance_tick().unwrap(),
                uncaptured.advance_tick().unwrap()
            );
        }
        assert!(uncaptured.replay_log().is_none());
        assert_eq!(
            verify_replay(FakeSimulation::default(), captured.replay_log().unwrap())
                .unwrap()
                .final_snapshot,
            uncaptured.snapshot().unwrap()
        );
    }
}
