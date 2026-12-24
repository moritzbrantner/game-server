//! Sends one connection its snapshots as datagrams, fragmented to the current budget (ADR 0004).

use crate::protocol::{ProtocolError, encode_snapshot_fragments, snapshot_frame_tick};
use crate::runtime_measurements::{RuntimeMeasurements, RuntimeTiming};
use wtransport::Connection;
use wtransport::error::SendDatagramError;

/// The datagram operations snapshot delivery uses, so tests can model a path
/// without a live connection.
pub(super) trait DatagramPath {
    /// Current datagram budget, or `None` when the peer does not accept
    /// datagrams. It follows the path MTU estimate, so it can shrink during a
    /// connection, for example after black-hole detection or migration.
    fn max_datagram_size(&self) -> Option<usize>;
    fn send_datagram(&self, datagram: &[u8]) -> Result<(), SendDatagramError>;
}

impl DatagramPath for Connection {
    fn max_datagram_size(&self) -> Option<usize> {
        Connection::max_datagram_size(self)
    }

    fn send_datagram(&self, datagram: &[u8]) -> Result<(), SendDatagramError> {
        Connection::send_datagram(self, datagram)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SnapshotDelivery {
    /// The frame fit the budget and was enqueued as one snapshot datagram.
    Whole,
    /// The frame was split and every fragment was enqueued.
    Fragmented,
    /// The path refused a datagram, for example because its budget shrank
    /// after it was read. The rest of the snapshot was not sent; the next
    /// snapshot reads the budget again.
    Abandoned,
    /// Nothing was sent: this connection already sent a frame for this tick or a newer one.
    NotNewer,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum SnapshotSendError {
    /// The peer no longer accepts datagrams.
    DatagramsUnavailable,
    /// The frame cannot be carried within the fragment bound at the current budget.
    Unsendable(ProtocolError),
}

/// Ticks one connection was already sent. A connection sends at most one frame per tick and
/// never an older tick after a newer one.
///
/// A player-scoped projection is built when the connection handles a
/// publication, not when the tick is published. A connection that falls
/// one publication behind therefore builds the current tick twice, with
/// different bytes when a command was applied in between. Fragments are
/// identified by tick, so sending both frames would mix their fragments
/// on the client. Clients drop a frame that is not newer anyway.
#[derive(Debug, Default)]
pub(crate) struct SentTicks {
    newest: Option<u64>,
}

impl SentTicks {
    /// The tick of `frame` if it is newer than everything sent so far.
    pub(crate) fn newer(&self, frame: &[u8]) -> Result<Option<u64>, ProtocolError> {
        let tick = snapshot_frame_tick(frame)?;
        Ok((self.newest.is_none_or(|newest| tick > newest)).then_some(tick))
    }

    /// Call once the frame of a [`newer`](Self::newer) tick started to be sent.
    pub(crate) fn record(&mut self, tick: u64) {
        self.newest = Some(tick);
    }
}

/// Snapshot delivery state of one WebTransport connection.
#[derive(Debug, Default)]
pub(super) struct SnapshotSender {
    sent: SentTicks,
}

impl SnapshotSender {
    /// Sends `frame` unless [`SentTicks`] rules it out.
    pub(super) fn send(
        &mut self,
        path: &impl DatagramPath,
        frame: &[u8],
        measurements: Option<&RuntimeMeasurements>,
    ) -> Result<SnapshotDelivery, SnapshotSendError> {
        let Some(tick) = self
            .sent
            .newer(frame)
            .map_err(SnapshotSendError::Unsendable)?
        else {
            return Ok(SnapshotDelivery::NotNewer);
        };
        let delivery = send_snapshot(path, frame, measurements)?;
        self.sent.record(tick);
        Ok(delivery)
    }
}

/// Enqueues one encoded snapshot frame, fragmenting it when it exceeds the
/// path's current datagram budget. Fails without sending anything when the
/// frame would need more than the maximum number of fragments.
fn send_snapshot(
    path: &impl DatagramPath,
    frame: &[u8],
    measurements: Option<&RuntimeMeasurements>,
) -> Result<SnapshotDelivery, SnapshotSendError> {
    let max_datagram_size = path
        .max_datagram_size()
        .ok_or(SnapshotSendError::DatagramsUnavailable)?;
    if frame.len() <= max_datagram_size {
        return Ok(RuntimeMeasurements::time(
            measurements,
            RuntimeTiming::TransportEnqueue,
            || match path.send_datagram(frame) {
                Ok(()) => SnapshotDelivery::Whole,
                Err(_) => SnapshotDelivery::Abandoned,
            },
        ));
    }
    let fragments =
        RuntimeMeasurements::time_cpu(measurements, RuntimeTiming::SnapshotEncoding, || {
            encode_snapshot_fragments(frame, max_datagram_size)
        })
        .map_err(SnapshotSendError::Unsendable)?;
    Ok(RuntimeMeasurements::time(
        measurements,
        RuntimeTiming::TransportEnqueue,
        || {
            for fragment in &fragments {
                if path.send_datagram(fragment).is_err() {
                    // A snapshot missing any fragment cannot complete.
                    return SnapshotDelivery::Abandoned;
                }
            }
            SnapshotDelivery::Fragmented
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::publication::{
        SnapshotPublication, encode_simulation_snapshot, snapshot_for_connection,
    };
    use crate::protocol::{RECONNECT_TOKEN_BYTES, SnapshotFrame};
    use crate::runtime::MatchRuntime;
    use crate::session::ReconnectToken;
    use crate::simulation::{GameSimulation, SimulationSnapshot, SnapshotScope};

    /// A datagram path that records what it enqueues and, like quinn, refuses
    /// datagrams above its current budget.
    struct RecordingPath {
        /// Budget returned by `max_datagram_size`.
        reported: std::cell::Cell<Option<usize>>,
        /// Budget enforced by `send_datagram`; differs from `reported` only to
        /// model a budget that shrinks between reading it and sending.
        enforced: std::cell::Cell<Option<usize>>,
        sent: std::cell::RefCell<Vec<Vec<u8>>>,
    }

    impl RecordingPath {
        fn new(budget: usize) -> Self {
            Self {
                reported: std::cell::Cell::new(Some(budget)),
                enforced: std::cell::Cell::new(Some(budget)),
                sent: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn set_budget(&self, budget: Option<usize>) {
            self.reported.set(budget);
            self.enforced.set(budget);
        }

        fn take_sent(&self) -> Vec<Vec<u8>> {
            self.sent.take()
        }
    }

    impl DatagramPath for RecordingPath {
        fn max_datagram_size(&self) -> Option<usize> {
            self.reported.get()
        }

        fn send_datagram(&self, datagram: &[u8]) -> Result<(), SendDatagramError> {
            match self.enforced.get() {
                None => Err(SendDatagramError::UnsupportedByPeer),
                Some(budget) if datagram.len() > budget => Err(SendDatagramError::TooLarge),
                Some(_) => {
                    self.sent.borrow_mut().push(datagram.to_vec());
                    Ok(())
                }
            }
        }
    }

    fn encoded_frame(tick: u64, payload_len: usize) -> Vec<u8> {
        encode_simulation_snapshot(SimulationSnapshot::new(
            tick,
            (0..payload_len).map(|index| index as u8).collect(),
        ))
        .unwrap()
    }

    #[test]
    fn a_frame_at_the_datagram_budget_is_sent_as_one_unchanged_snapshot_datagram() {
        let frame = encoded_frame(3, 1_000);
        let path = RecordingPath::new(frame.len());

        assert_eq!(
            send_snapshot(&path, &frame, None),
            Ok(SnapshotDelivery::Whole)
        );

        // Version-3 clients without fragment support decode this datagram as before.
        let sent = path.take_sent();
        assert_eq!(sent, std::slice::from_ref(&frame));
        assert_eq!(
            crate::decode_snapshot(&sent[0]).unwrap(),
            crate::decode_snapshot(&frame).unwrap()
        );
        let mut reassembler = crate::SnapshotReassembler::new();
        assert!(reassembler.accept(&sent[0]).unwrap().is_some());
        assert_eq!(reassembler.stats().whole_snapshots, 1);
        assert_eq!(reassembler.stats().reassembled_snapshots, 0);
    }

    #[test]
    fn a_frame_one_byte_over_the_datagram_budget_is_fragmented() {
        let frame = encoded_frame(3, 1_000);
        let budget = frame.len() - 1;
        let path = RecordingPath::new(budget);

        assert_eq!(
            send_snapshot(&path, &frame, None),
            Ok(SnapshotDelivery::Fragmented)
        );

        let sent = path.take_sent();
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|datagram| datagram.len() <= budget));
        assert!(crate::decode_snapshot(&sent[0]).is_err());
        let mut reassembler = crate::SnapshotReassembler::new();
        assert_eq!(reassembler.accept(&sent[0]).unwrap(), None);
        assert_eq!(
            reassembler.accept(&sent[1]).unwrap().unwrap(),
            crate::decode_snapshot(&frame).unwrap()
        );
        assert_eq!(reassembler.stats().whole_snapshots, 0);
        assert_eq!(reassembler.stats().reassembled_snapshots, 1);
    }

    fn reassemble(datagrams: &[Vec<u8>]) -> Vec<SnapshotFrame> {
        let mut reassembler = crate::SnapshotReassembler::new();
        datagrams
            .iter()
            .filter_map(|datagram| reassembler.accept(datagram).unwrap())
            .collect()
    }

    #[test]
    fn snapshot_fragments_follow_a_datagram_budget_that_shrinks_between_ticks() {
        let path = RecordingPath::new(1_400);
        let first = encoded_frame(1, 6_000);
        assert_eq!(
            send_snapshot(&path, &first, None),
            Ok(SnapshotDelivery::Fragmented)
        );
        let sent = path.take_sent();
        assert!(sent.iter().any(|datagram| datagram.len() > 1_150));
        assert_eq!(reassemble(&sent), [crate::decode_snapshot(&first).unwrap()]);

        // Black-hole detection or migration drops the path MTU after admission.
        path.set_budget(Some(1_150));
        let second = encoded_frame(2, 6_000);
        assert_eq!(
            send_snapshot(&path, &second, None),
            Ok(SnapshotDelivery::Fragmented)
        );
        let sent = path.take_sent();
        assert!(sent.iter().all(|datagram| datagram.len() <= 1_150));
        assert_eq!(
            reassemble(&sent),
            [crate::decode_snapshot(&second).unwrap()]
        );
    }

    #[test]
    fn a_budget_that_shrinks_while_sending_abandons_the_rest_of_the_snapshot() {
        let path = RecordingPath::new(1_400);
        path.enforced.set(Some(1_150));

        assert_eq!(
            send_snapshot(&path, &encoded_frame(1, 6_000), None),
            Ok(SnapshotDelivery::Abandoned)
        );
        assert!(path.take_sent().is_empty());

        // The next snapshot reads the smaller budget and arrives whole.
        path.reported.set(Some(1_150));
        let next = encoded_frame(2, 6_000);
        assert_eq!(
            send_snapshot(&path, &next, None),
            Ok(SnapshotDelivery::Fragmented)
        );
        assert_eq!(
            reassemble(&path.take_sent()),
            [crate::decode_snapshot(&next).unwrap()]
        );
    }

    #[test]
    fn snapshots_fail_closed_without_datagrams_or_within_the_fragment_bound() {
        let path = RecordingPath::new(1_200);
        path.set_budget(None);
        assert_eq!(
            send_snapshot(&path, &encoded_frame(1, 10), None),
            Err(SnapshotSendError::DatagramsUnavailable)
        );

        let budget = crate::MIN_FRAGMENTED_DATAGRAM_BYTES - 1;
        path.set_budget(Some(budget));
        assert!(matches!(
            send_snapshot(
                &path,
                &encoded_frame(2, crate::MAX_SNAPSHOT_PAYLOAD_BYTES),
                None
            ),
            Err(SnapshotSendError::Unsendable(
                ProtocolError::TooManyFragments { .. }
            ))
        ));
        assert!(path.take_sent().is_empty());
    }

    /// Player-scoped simulation whose projection changes with every applied
    /// command, without advancing the tick.
    struct CommandEchoSimulation {
        tick: u64,
        applied_commands: u8,
    }

    impl GameSimulation for CommandEchoSimulation {
        fn tick_hz(&self) -> u16 {
            20
        }
        fn max_players(&self) -> usize {
            1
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
            self.applied_commands += 1;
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
            Ok(SimulationSnapshot::new(self.tick, b"canonical".to_vec()))
        }
        fn snapshot_for(
            &self,
            _player_id: crate::PlayerId,
        ) -> Result<SimulationSnapshot, crate::SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                vec![self.applied_commands; 3_000],
            ))
        }
    }

    #[test]
    fn a_connection_sends_at_most_one_frame_per_tick() {
        let mut runtime = MatchRuntime::new(
            CommandEchoSimulation {
                tick: 0,
                applied_commands: 0,
            },
            10,
        );
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let path = RecordingPath::new(1_100);
        let mut sender = SnapshotSender::default();

        // The connection is one publication behind: the runtime already
        // advanced to tick 1 and published twice when the task catches up.
        runtime.advance_tick().unwrap();
        let publication = SnapshotPublication::PlayerScoped;
        let first = snapshot_for_connection(&runtime, lease, &publication)
            .unwrap()
            .into_owned();
        assert_eq!(
            sender.send(&path, &first, None),
            Ok(SnapshotDelivery::Fragmented)
        );
        // A command applied before the queued publication changes the projection
        // without advancing the tick.
        runtime
            .submit_command(lease.player_id, lease.connection_epoch, 1, b"move")
            .unwrap();
        let changed = snapshot_for_connection(&runtime, lease, &publication)
            .unwrap()
            .into_owned();
        assert_ne!(changed, first);
        assert_eq!(
            crate::decode_snapshot(&changed).unwrap().tick,
            crate::decode_snapshot(&first).unwrap().tick
        );
        assert_eq!(
            sender.send(&path, &changed, None),
            Ok(SnapshotDelivery::NotNewer)
        );

        // Every fragment of tick 1 comes from one frame, so losing one fragment
        // loses only that snapshot instead of corrupting a mixed reassembly.
        let mut sent = path.take_sent();
        assert_eq!(sent.len(), 3);
        sent.remove(1);
        assert!(reassemble(&sent).is_empty());

        runtime.advance_tick().unwrap();
        let next = snapshot_for_connection(&runtime, lease, &publication)
            .unwrap()
            .into_owned();
        assert_eq!(
            sender.send(&path, &next, None),
            Ok(SnapshotDelivery::Fragmented)
        );
        assert_eq!(
            reassemble(&path.take_sent()),
            [crate::decode_snapshot(&next).unwrap()]
        );
        // An older frame is never sent after a newer one.
        assert_eq!(
            sender.send(&path, &first, None),
            Ok(SnapshotDelivery::NotNewer)
        );
        assert!(path.take_sent().is_empty());
    }
}
