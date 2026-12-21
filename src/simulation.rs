use crate::PlayerId;
use crate::protocol::{
    CommandLane, MAX_COMMAND_REJECTION_PAYLOAD_BYTES, ProtocolError, snapshot_hash,
};
use std::fmt;

#[derive(Clone, Eq, PartialEq)]
pub struct SimulationError {
    message: String,
    rejection: Option<Vec<u8>>,
}

impl SimulationError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            rejection: None,
        }
    }
}

impl SimulationError {
    /// A recoverable private rejection. The simulation must leave canonical state unchanged.
    /// Diagnostics deliberately omit the payload; runtime sequence/replay admission still fails.
    pub fn command_rejected(payload: Vec<u8>) -> Result<Self, ProtocolError> {
        if payload.len() > MAX_COMMAND_REJECTION_PAYLOAD_BYTES {
            return Err(ProtocolError::PayloadTooLarge {
                maximum: MAX_COMMAND_REJECTION_PAYLOAD_BYTES,
                actual: payload.len(),
            });
        }
        Ok(Self {
            message: "command rejected".into(),
            rejection: Some(payload),
        })
    }
    pub fn command_rejection(&self) -> Option<&[u8]> {
        self.rejection.as_deref()
    }
}
impl fmt::Debug for SimulationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SimulationError")
            .field("message", &self.message)
            .field("recoverable", &self.rejection.is_some())
            .finish()
    }
}

impl fmt::Display for SimulationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for SimulationError {}

#[derive(Clone, Eq, PartialEq)]
pub struct SimulationSnapshot {
    pub tick: u64,
    pub state_hash: u64,
    pub payload: Vec<u8>,
}

impl SimulationSnapshot {
    pub fn new(tick: u64, payload: Vec<u8>) -> Self {
        Self {
            tick,
            state_hash: snapshot_hash(tick, &payload),
            payload,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotScope {
    Shared,
    PlayerScoped,
}

/// Runtime-owned facts for a player-facing projection, borrowed under its lock.
/// No credentials, epochs, or mutable session access cross this boundary.
#[derive(Clone, Copy)]
pub struct PlayerSnapshotContext<'a> {
    pub(crate) sessions: &'a crate::session::SessionRegistry,
}

impl PlayerSnapshotContext<'_> {
    /// Missing and grace-disconnected identities are both offline.
    pub fn is_connected(&self, player_id: PlayerId) -> bool {
        self.sessions.is_connected(player_id)
    }
}

pub trait GameSimulation: Send + 'static {
    fn tick_hz(&self) -> u16;
    fn max_players(&self) -> usize;
    fn current_tick(&self) -> u64;
    fn add_player(&mut self, player_id: PlayerId) -> Result<(), SimulationError>;
    fn remove_player(&mut self, player_id: PlayerId) -> bool;

    /// Invalidate presentation-only state after an accepted disconnect or reconnect.
    /// This notification must not alter canonical snapshots or gameplay. It is
    /// intentionally infallible and is not included in the deterministic replay.
    fn connection_changed(&mut self, _player_id: PlayerId) {}

    fn try_remove_player(&mut self, player_id: PlayerId) -> Result<bool, SimulationError> {
        Ok(self.remove_player(player_id))
    }

    fn apply_command(
        &mut self,
        player_id: PlayerId,
        sequence: u32,
        payload: &[u8],
    ) -> Result<(), SimulationError>;

    /// Applies one command together with the lane that delivered it.
    ///
    /// The runtime and replay verification always call this method. Sequences are
    /// monotonic per (player, lane), so a game that implements it can tell held
    /// datagram input from reliable one-shot commands. The default ignores the lane
    /// and delegates to [`GameSimulation::apply_command`], so existing games compile
    /// and behave unchanged.
    fn apply_lane_command(
        &mut self,
        player_id: PlayerId,
        _lane: CommandLane,
        sequence: u32,
        payload: &[u8],
    ) -> Result<(), SimulationError> {
        self.apply_command(player_id, sequence, payload)
    }

    /// Applies trusted, replayable server data without consuming a client sequence.
    /// Must be deterministic and leave state unchanged on rejection, like commands.
    /// External I/O belongs before submission, never in this callback.
    fn apply_host_input(
        &mut self,
        _player_id: PlayerId,
        _payload: &[u8],
    ) -> Result<(), SimulationError> {
        Err(SimulationError::new("host inputs are unsupported"))
    }

    /// Applies trusted, replayable server data that belongs to the match rather
    /// than to a player, such as the server's calendar day. It names no player
    /// and no connection, so it also reaches a match nobody is connected to.
    /// The rules of [`GameSimulation::apply_host_input`] apply: deterministic,
    /// unchanged state on rejection, no external I/O inside the callback.
    fn apply_match_input(&mut self, _payload: &[u8]) -> Result<(), SimulationError> {
        Err(SimulationError::new("match inputs are unsupported"))
    }

    fn advance_tick(&mut self) -> Result<(), SimulationError>;

    /// Players whose game-level admission (for example a character claim) did not
    /// complete within the game's own bound. Before each tick the runtime removes
    /// them like an expired reconnect slot: the simulation's `try_remove_player`
    /// runs, the session slot is freed, the removal is recorded for replay and the
    /// connection closes. Players without a session are ignored. The default
    /// expires nobody.
    fn expired_admissions(&self) -> Vec<PlayerId> {
        Vec::new()
    }

    fn snapshot_scope(&self) -> SnapshotScope {
        SnapshotScope::Shared
    }

    fn snapshot(&self) -> Result<SimulationSnapshot, SimulationError>;

    /// Opt-in canonical cold restore, called only on a fresh, unserved simulation.
    /// Validate the game's schema/content and restore the exact supplied state;
    /// replay verifies the resulting canonical snapshot before applying its suffix.
    /// External storage I/O remains the caller's responsibility.
    fn restore_checkpoint(
        &mut self,
        _snapshot: &SimulationSnapshot,
    ) -> Result<(), SimulationError> {
        Err(SimulationError::new("checkpoint restore is unsupported"))
    }

    fn snapshot_for(&self, _player_id: PlayerId) -> Result<SimulationSnapshot, SimulationError> {
        Err(SimulationError::new(
            "player-scoped snapshots require an explicit per-player projection",
        ))
    }
    /// Presentation-only context; canonical replay snapshots remain independent.
    /// Implementations retain responsibility for recipient validation and private-state scoping.
    fn snapshot_for_with_context(
        &self,
        player_id: PlayerId,
        _context: PlayerSnapshotContext<'_>,
    ) -> Result<SimulationSnapshot, SimulationError> {
        self.snapshot_for(player_id)
    }
}

impl fmt::Debug for SimulationSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimulationSnapshot")
            .field("tick", &self.tick)
            .field("state_hash", &self.state_hash)
            .field("payload_bytes", &self.payload.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recoverable_command_errors_bound_private_payloads_and_omit_them_from_diagnostics() {
        let error = SimulationError::command_rejected(b"private-reason".to_vec()).unwrap();
        assert_eq!(
            error.command_rejection(),
            Some(b"private-reason".as_slice())
        );
        assert!(!format!("{error:?} {error}").contains("private-reason"));
        assert!(SimulationError::new("fatal").command_rejection().is_none());
        assert!(
            SimulationError::command_rejected(vec![0; MAX_COMMAND_REJECTION_PAYLOAD_BYTES + 1])
                .is_err()
        );
    }

    #[derive(Default)]
    struct PlayerScopedWithoutProjection {
        tick: u64,
    }

    impl GameSimulation for PlayerScopedWithoutProjection {
        fn tick_hz(&self) -> u16 {
            20
        }

        fn max_players(&self) -> usize {
            1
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
            _payload: &[u8],
        ) -> Result<(), SimulationError> {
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
                b"canonical-private-state".to_vec(),
            ))
        }
    }

    #[test]
    fn player_scoped_default_projection_fails_closed() {
        let simulation = PlayerScopedWithoutProjection::default();

        let error = simulation.snapshot_for(1).unwrap_err();

        assert_eq!(
            error.to_string(),
            "player-scoped snapshots require an explicit per-player projection"
        );
    }
}
