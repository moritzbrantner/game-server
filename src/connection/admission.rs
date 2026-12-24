//! How a new or returning player gets a lease, and what an undelivered welcome undoes.

use crate::protocol::{RECONNECT_TOKEN_BYTES, Welcome};
use crate::runtime::{MatchRuntime, RuntimeError};
use crate::session::{ReconnectToken, SessionLease};
use crate::simulation::GameSimulation;
use ring::rand::{SecureRandom, SystemRandom};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionRequest {
    New,
    Reconnect(ReconnectToken),
}

impl AdmissionRequest {
    /// Asks the runtime for the lease. `replacement` becomes the player's reconnect token.
    pub(crate) fn lease<S: GameSimulation>(
        self,
        runtime: &mut MatchRuntime<S>,
        replacement: ReconnectToken,
    ) -> Result<SessionLease, RuntimeError> {
        match self {
            Self::New => runtime.admit(replacement),
            Self::Reconnect(previous) => runtime.reconnect(previous, replacement),
        }
    }
}

/// The first frame of an admitted connection.
pub(crate) fn welcome<S: GameSimulation>(
    runtime: &MatchRuntime<S>,
    lease: SessionLease,
) -> Result<Welcome, String> {
    Ok(Welcome {
        player_id: lease.player_id,
        tick_hz: runtime.tick_hz(),
        max_players: u16::try_from(runtime.max_players())
            .map_err(|_| "player capacity exceeds wire limit")?,
        current_tick: runtime.current_tick(),
        connection_epoch: lease.connection_epoch,
        reconnect_token: lease.reconnect_token.0,
        reconnect_grace_ticks: lease.reconnect_grace_ticks,
    })
}

pub(crate) fn generate_reconnect_token() -> Result<ReconnectToken, String> {
    let mut bytes = [0_u8; RECONNECT_TOKEN_BYTES];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| "secure reconnect-token generation failed".to_owned())?;
    Ok(ReconnectToken(bytes))
}

pub(crate) fn rollback_failed_welcome<S: GameSimulation>(
    runtime: &mut MatchRuntime<S>,
    admission: AdmissionRequest,
    lease: SessionLease,
) -> Result<(), String> {
    if runtime.is_frozen() {
        // The slot enters grace if the frozen runtime resumes.
        runtime.disconnect(lease.player_id, lease.connection_epoch);
        return Err("runtime froze before welcome rollback".to_owned());
    }

    match admission {
        AdmissionRequest::New => runtime
            .abort_admission(lease.player_id, lease.connection_epoch)
            .map_err(|error| error.to_string())?
            .then_some(())
            .ok_or_else(|| "failed to release incomplete new admission".to_owned()),
        AdmissionRequest::Reconnect(previous_token) => {
            if !runtime.disconnect(lease.player_id, lease.connection_epoch) {
                return Err("welcome rollback no longer owns the connection epoch".to_owned());
            }
            let restored = runtime
                .reconnect(lease.reconnect_token, previous_token)
                .map_err(|error| format!("failed to restore previous reconnect token: {error}"))?;
            if !runtime.disconnect(restored.player_id, restored.connection_epoch) {
                return Err("failed to return restored reconnect token to grace state".to_owned());
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::DemoSimulation;

    #[test]
    fn failed_new_welcome_releases_unusable_slot() {
        let mut runtime = MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 10);
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();

        rollback_failed_welcome(&mut runtime, AdmissionRequest::New, lease).unwrap();

        assert_eq!(runtime.slot_count(), 0);
        assert_eq!(runtime.active_count(), 0);
    }

    #[test]
    fn failed_reconnect_welcome_restores_the_client_known_token() {
        let previous_token = ReconnectToken([1; RECONNECT_TOKEN_BYTES]);
        let replacement_token = ReconnectToken([2; RECONNECT_TOKEN_BYTES]);
        let next_token = ReconnectToken([3; RECONNECT_TOKEN_BYTES]);
        let mut runtime = MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 10);
        let original = runtime.admit(previous_token).unwrap();
        assert!(runtime.disconnect(original.player_id, original.connection_epoch));
        let failed = runtime
            .reconnect(previous_token, replacement_token)
            .unwrap();

        rollback_failed_welcome(
            &mut runtime,
            AdmissionRequest::Reconnect(previous_token),
            failed,
        )
        .unwrap();

        let recovered = runtime.reconnect(previous_token, next_token).unwrap();
        assert_eq!(recovered.player_id, original.player_id);
        assert!(
            runtime
                .reconnect(replacement_token, previous_token)
                .is_err()
        );
    }
}
