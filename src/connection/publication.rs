//! What a tick publishes to connections, and the frame one connection may see of it.

use crate::protocol::{PlayerId, SnapshotFrame, encode_snapshot};
use crate::runtime::MatchRuntime;
use crate::runtime_measurements::{
    RuntimeCounter, RuntimeMeasurements, RuntimeQueue, RuntimeTiming,
};
use crate::session::SessionLease;
use crate::simulation::{GameSimulation, SimulationSnapshot, SnapshotScope};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SnapshotPublication {
    Shared(Arc<[u8]>),
    PlayerScoped,
    CommittedPlayers(BTreeMap<PlayerId, Arc<[u8]>>),
}

impl SnapshotPublication {
    /// Whether `player` has a frame here. A committed publication carries none for a player
    /// admitted after its batch was captured; that connection waits for the next one.
    pub(crate) fn includes(&self, player: PlayerId) -> bool {
        match self {
            Self::Shared(_) | Self::PlayerScoped => true,
            Self::CommittedPlayers(frames) => frames.contains_key(&player),
        }
    }

    /// The encoded frames this publication keeps in memory.
    pub(crate) fn frame_bytes(&self) -> usize {
        match self {
            Self::Shared(frame) => frame.len(),
            Self::PlayerScoped => 0,
            Self::CommittedPlayers(frames) => frames.values().map(|frame| frame.len()).sum(),
        }
    }
}

/// Waits for the next publication, `None` once their source is gone. Publications a slow
/// connection missed are counted and skipped.
pub(crate) async fn next_publication(
    publications: &mut broadcast::Receiver<SnapshotPublication>,
    measurements: Option<&RuntimeMeasurements>,
) -> Option<SnapshotPublication> {
    loop {
        let received = publications.recv().await;
        if let Some(measurements) = measurements {
            measurements.record_depth(
                RuntimeQueue::SnapshotPublications,
                publications.len() as u64,
            );
        }
        match received {
            Ok(publication) => return Some(publication),
            Err(broadcast::error::RecvError::Lagged(count)) => {
                if let Some(measurements) = measurements {
                    measurements.increment(RuntimeCounter::LaggedPublications, count);
                }
            }
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

pub(crate) fn snapshot_publication(
    scope: SnapshotScope,
    snapshot: SimulationSnapshot,
    measurements: Option<&RuntimeMeasurements>,
) -> Result<SnapshotPublication, String> {
    match scope {
        SnapshotScope::Shared => measured_encoding(measurements, snapshot)
            .map(|bytes| SnapshotPublication::Shared(bytes.into())),
        SnapshotScope::PlayerScoped => Ok(SnapshotPublication::PlayerScoped),
    }
}

pub(crate) fn committed_snapshot_publication<S: GameSimulation>(
    runtime: &MatchRuntime<S>,
    snapshot: SimulationSnapshot,
    players: impl Iterator<Item = PlayerId>,
    mut remaining_bytes: usize,
) -> Result<SnapshotPublication, String> {
    if runtime.snapshot_scope() == SnapshotScope::Shared {
        let frame = measured_encoding(runtime.measurements(), snapshot)?;
        if frame.len() > remaining_bytes {
            return Err("committed publication exceeds configured byte limit".to_owned());
        }
        return Ok(SnapshotPublication::Shared(frame.into()));
    }
    let mut frames = BTreeMap::new();
    for player in players {
        let projection = runtime
            .snapshot_for(player)
            .map_err(|error| error.to_string())?;
        let frame = measured_encoding(runtime.measurements(), projection)?;
        remaining_bytes = remaining_bytes
            .checked_sub(frame.len())
            .ok_or("committed publication exceeds configured byte limit")?;
        frames.insert(player, frame.into());
    }
    Ok(SnapshotPublication::CommittedPlayers(frames))
}

pub(crate) fn snapshot_for_connection<'a, S: GameSimulation>(
    runtime: &MatchRuntime<S>,
    lease: SessionLease,
    publication: &'a SnapshotPublication,
) -> Result<Cow<'a, [u8]>, String> {
    runtime
        .validate_connection(lease.player_id, lease.connection_epoch)
        .map_err(|error| error.to_string())?;
    match publication {
        SnapshotPublication::Shared(snapshot) => Ok(Cow::Borrowed(snapshot)),
        SnapshotPublication::CommittedPlayers(frames) => frames
            .get(&lease.player_id)
            .map(|bytes| Cow::Borrowed(bytes.as_ref()))
            .ok_or_else(|| "player was admitted after the committed publication".to_owned()),
        SnapshotPublication::PlayerScoped => measured_encoding(
            runtime.measurements(),
            runtime
                .snapshot_for(lease.player_id)
                .map_err(|error| error.to_string())?,
        )
        .map(Cow::Owned),
    }
}

pub(super) fn encode_simulation_snapshot(snapshot: SimulationSnapshot) -> Result<Vec<u8>, String> {
    encode_snapshot(&SnapshotFrame {
        tick: snapshot.tick,
        state_hash: snapshot.state_hash,
        payload: snapshot.payload,
    })
    .map_err(|error| error.to_string())
}

fn measured_encoding(
    measurements: Option<&RuntimeMeasurements>,
    snapshot: SimulationSnapshot,
) -> Result<Vec<u8>, String> {
    RuntimeMeasurements::time_cpu(measurements, RuntimeTiming::SnapshotEncoding, || {
        encode_simulation_snapshot(snapshot)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::RECONNECT_TOKEN_BYTES;
    use crate::session::ReconnectToken;
    use crate::world::DemoSimulation;

    #[test]
    fn player_scoped_publication_never_broadcasts_canonical_payload() {
        let snapshot = SimulationSnapshot::new(7, b"canonical-private-state".to_vec());

        assert_eq!(
            snapshot_publication(SnapshotScope::PlayerScoped, snapshot, None).unwrap(),
            SnapshotPublication::PlayerScoped
        );
    }

    #[test]
    fn shared_publication_keeps_the_single_encode_fast_path() {
        let snapshot = SimulationSnapshot::new(7, b"shared-state".to_vec());

        assert!(matches!(
            snapshot_publication(SnapshotScope::Shared, snapshot, None).unwrap(),
            SnapshotPublication::Shared(_)
        ));
    }

    #[test]
    fn disconnected_and_replaced_leases_cannot_receive_shared_snapshots() {
        let mut runtime = MatchRuntime::new(DemoSimulation::new(), 10);
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let snapshot = runtime.advance_tick().unwrap();
        let publication = snapshot_publication(runtime.snapshot_scope(), snapshot, None).unwrap();
        let expected = snapshot_for_connection(&runtime, lease, &publication).unwrap();
        assert!(runtime.disconnect(lease.player_id, lease.connection_epoch));
        assert!(snapshot_for_connection(&runtime, lease, &publication).is_err());
        let replacement = runtime
            .reconnect(
                lease.reconnect_token,
                ReconnectToken([2; RECONNECT_TOKEN_BYTES]),
            )
            .unwrap();
        assert!(snapshot_for_connection(&runtime, lease, &publication).is_err());
        assert_eq!(
            snapshot_for_connection(&runtime, replacement, &publication).unwrap(),
            expected
        );
    }

    struct PrivateSimulation {
        tick: u64,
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
        fn add_player(
            &mut self,
            _player_id: crate::PlayerId,
        ) -> Result<(), crate::SimulationError> {
            Ok(())
        }
        fn remove_player(&mut self, _player_id: crate::PlayerId) -> bool {
            true
        }
        fn apply_command(
            &mut self,
            _player_id: crate::PlayerId,
            _sequence: u32,
            _payload: &[u8],
        ) -> Result<(), crate::SimulationError> {
            Ok(())
        }
        fn advance_tick(&mut self) -> Result<(), crate::SimulationError> {
            self.tick += 1;
            Ok(())
        }
        fn snapshot_scope(&self) -> SnapshotScope {
            SnapshotScope::PlayerScoped
        }
        fn snapshot(&self) -> Result<SimulationSnapshot, crate::SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                b"canonical-private-state".to_vec(),
            ))
        }
        fn snapshot_for(
            &self,
            player_id: crate::PlayerId,
        ) -> Result<SimulationSnapshot, crate::SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                player_id.to_be_bytes().to_vec(),
            ))
        }
    }

    #[test]
    fn private_publication_projects_only_for_current_connections() {
        let mut runtime = MatchRuntime::new(PrivateSimulation { tick: 0 }, 10);
        let first = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let second = runtime
            .admit(ReconnectToken([2; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let canonical = runtime.advance_tick().unwrap();
        let publication = snapshot_publication(runtime.snapshot_scope(), canonical, None).unwrap();
        assert_eq!(publication, SnapshotPublication::PlayerScoped);
        for lease in [first, second] {
            let frame = snapshot_for_connection(&runtime, lease, &publication).unwrap();
            let visible = crate::decode_snapshot(&frame).unwrap();
            assert_eq!(visible.tick, 1);
            assert_eq!(visible.payload, lease.player_id.to_be_bytes());
        }
        assert!(runtime.disconnect(first.player_id, first.connection_epoch));
        assert!(snapshot_for_connection(&runtime, first, &publication).is_err());
        let replacement = runtime
            .reconnect(
                first.reconnect_token,
                ReconnectToken([3; RECONNECT_TOKEN_BYTES]),
            )
            .unwrap();
        assert!(snapshot_for_connection(&runtime, first, &publication).is_err());
        assert!(snapshot_for_connection(&runtime, replacement, &publication).is_ok());
    }

    #[test]
    fn shared_snapshot_fanout_reuses_payload_storage() {
        let payload = vec![42; 1024];
        let publication = snapshot_publication(
            SnapshotScope::Shared,
            SimulationSnapshot::new(7, payload.clone()),
            None,
        )
        .unwrap();
        let (sender, _) = broadcast::channel(1);
        let mut first = sender.subscribe();
        let mut second = sender.subscribe();
        sender.send(publication).unwrap();
        let SnapshotPublication::Shared(first) = first.try_recv().unwrap() else {
            panic!("expected shared snapshot")
        };
        let SnapshotPublication::Shared(second) = second.try_recv().unwrap() else {
            panic!("expected shared snapshot")
        };
        assert!(
            Arc::ptr_eq(&first, &second),
            "fan-out copied the encoded payload"
        );
        drop(sender);
        let decoded = crate::decode_snapshot(&second).unwrap();
        assert_eq!(decoded.tick, 7);
        assert_eq!(decoded.payload, payload);
    }

    #[test]
    fn committed_private_frame_does_not_project_later_uncommitted_mutations() {
        let mut runtime = MatchRuntime::new_with_replay_capture(
            crate::tests::checkpoint_tests::CounterSimulation::default(),
            30,
        );
        let lease = runtime.admit(ReconnectToken([1; 16])).unwrap();
        let snapshot = runtime.advance_tick().unwrap();
        let publication = committed_snapshot_publication(
            &runtime,
            snapshot,
            [lease.player_id].into_iter(),
            10000,
        )
        .unwrap();
        let committed = snapshot_for_connection(&runtime, lease, &publication)
            .unwrap()
            .into_owned();
        runtime.submit_host_input(lease.player_id, &[9]).unwrap();
        assert_eq!(
            snapshot_for_connection(&runtime, lease, &publication).unwrap(),
            committed
        );
        runtime.disconnect(lease.player_id, lease.connection_epoch);
        let resumed = runtime
            .reconnect(lease.reconnect_token, ReconnectToken([2; 16]))
            .unwrap();
        assert!(snapshot_for_connection(&runtime, lease, &publication).is_err());
        assert_eq!(
            snapshot_for_connection(&runtime, resumed, &publication).unwrap(),
            committed
        );
    }
}
