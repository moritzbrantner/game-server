//! Commands from a client: what a datagram command's outcome means for its connection, and
//! the reliable command lane (ADR 0008), ordered commands in and one ack each out.

use super::{CLOSE_RUNTIME, Close, STREAM_CLASS_BYTES};
use crate::protocol::{
    COMMAND_HEADER_BYTES, COMMAND_LANE_HEADER_BYTES, COMMAND_LANE_MAGIC, CommandLane,
    ReliableCommandAck, ReliableCommandOutcome, command_frame_payload_len, decode_command,
    decode_command_lane_header, encode_reliable_command_ack,
};
use crate::runtime::{CommandOutcome, MatchRuntime, RuntimeError};
use crate::runtime_measurements::{self, RuntimeMeasurements};
use crate::session::SessionLease;
use crate::simulation::GameSimulation;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio::time::Instant;

/// The private rejection (ADR 0005) a datagram command's outcome owes its sender, if any.
///
/// Only an error ends the connection. A frozen runtime drops datagram commands: they are
/// best-effort, and the client keeps sending its latest input.
pub(crate) fn datagram_rejection(
    outcome: Result<CommandOutcome, RuntimeError>,
) -> Result<Option<Vec<u8>>, RuntimeError> {
    match outcome {
        Ok(_) | Err(RuntimeError::Frozen) => Ok(None),
        Err(RuntimeError::Simulation(error)) => match error.command_rejection() {
            Some(payload) => Ok(Some(payload.to_vec())),
            None => Err(error.into()),
        },
        Err(error) => Err(error),
    }
}

/// Serves the connection's reliable command lane after its `GSCL` magic was read.
///
/// Each complete command frame is submitted on [`CommandLane::Reliable`] and answered,
/// in order, by one ack frame. The runtime lock is held only for the synchronous
/// submission, never across I/O. Acks are written with stream flow control: a client
/// that does not read them stalls only this lane, never the connection loop. A FIN
/// at a frame boundary ends the lane cleanly; any other lane fault fails closed.
pub(crate) async fn run_command_lane<S, R, W>(
    recv: R,
    send: W,
    runtime: Arc<Mutex<MatchRuntime<S>>>,
    lease: SessionLease,
    frame_timeout: Duration,
    measurements: Option<RuntimeMeasurements>,
) -> Result<(), Close>
where
    S: GameSimulation,
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    run_command_lane_with_authorization(
        recv,
        send,
        runtime,
        lease,
        frame_timeout,
        measurements,
        || true,
    )
    .await
}

pub(crate) async fn run_command_lane_with_authorization<S, R, W, A>(
    mut recv: R,
    mut send: W,
    runtime: Arc<Mutex<MatchRuntime<S>>>,
    lease: SessionLease,
    frame_timeout: Duration,
    measurements: Option<RuntimeMeasurements>,
    authorize: A,
) -> Result<(), Close>
where
    S: GameSimulation,
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    A: Fn() -> bool,
{
    let mut header = [0_u8; COMMAND_LANE_HEADER_BYTES];
    header[..STREAM_CLASS_BYTES].copy_from_slice(COMMAND_LANE_MAGIC);
    read_lane_bytes(
        &mut recv,
        &mut header[STREAM_CLASS_BYTES..],
        Instant::now() + frame_timeout,
    )
    .await?;
    decode_command_lane_header(&header)
        .map_err(|error| Close::protocol(format!("reliable command lane header: {error}")))?;

    let mut frame = Vec::with_capacity(COMMAND_HEADER_BYTES);
    loop {
        frame.clear();
        frame.resize(COMMAND_HEADER_BYTES, 0);
        // Waiting for the next frame has no deadline; a quiet lane is normal.
        let first = recv
            .read(&mut frame[..1])
            .await
            .map_err(|error| Close::protocol(format!("reliable command lane read: {error}")))?;
        if first == 0 {
            // For a WebTransport stream this is quinn's `poll_shutdown`, a local FIN
            // that does not wait for the peer's ACK (ADR-0009); acks already written
            // stay deliverable.
            send.shutdown().await.map_err(|error| {
                Close::protocol(format!("reliable command lane finish: {error}"))
            })?;
            return Ok(());
        }
        let deadline = Instant::now() + frame_timeout;
        read_lane_bytes(&mut recv, &mut frame[1..], deadline).await?;
        let header: [u8; COMMAND_HEADER_BYTES] = frame[..COMMAND_HEADER_BYTES]
            .try_into()
            .map_err(|_| Close::protocol("reliable command header size"))?;
        // Reject a bad header before waiting for, or buffering, its payload.
        let payload_len = command_frame_payload_len(&header)
            .map_err(|error| Close::protocol(format!("reliable command frame: {error}")))?;
        frame.resize(COMMAND_HEADER_BYTES + payload_len, 0);
        read_lane_bytes(&mut recv, &mut frame[COMMAND_HEADER_BYTES..], deadline).await?;
        let command = decode_command(&frame)
            .map_err(|error| Close::protocol(format!("reliable command frame: {error}")))?;

        let mut guard = runtime_measurements::lock(&runtime, measurements.as_ref()).await;
        if !authorize() {
            return Err(Close::protocol("game admission revoked"));
        }
        let submitted = guard.submit_lane_command(
            lease.player_id,
            lease.connection_epoch,
            CommandLane::Reliable,
            command.sequence,
            &command.payload,
        );
        drop(guard);
        let outcome = match submitted {
            Ok(CommandOutcome::Applied) => ReliableCommandOutcome::Applied,
            Ok(CommandOutcome::IgnoredStale) => ReliableCommandOutcome::Duplicate,
            // The ack is the final outcome. The private ADR-0005 payload is not sent:
            // kind-5 frames carry no lane, so their sequence would be ambiguous.
            Err(RuntimeError::Simulation(error)) if error.command_rejection().is_some() => {
                ReliableCommandOutcome::Rejected
            }
            // Never acknowledge a command the frozen runtime did not decide. Closing
            // makes the client re-send it after reconnecting to the recovered match.
            Err(RuntimeError::Frozen) => {
                return Err(Close {
                    code: CLOSE_RUNTIME,
                    reason: RuntimeError::Frozen.to_string(),
                });
            }
            Err(error) => return Err(Close::protocol(error.to_string())),
        };
        let ack = encode_reliable_command_ack(ReliableCommandAck {
            sequence: command.sequence,
            outcome,
        })
        .map_err(|error| Close::protocol(error.to_string()))?;
        send.write_all(&ack)
            .await
            .map_err(|error| Close::protocol(format!("reliable command ack: {error}")))?;
    }
}

async fn read_lane_bytes<R: AsyncRead + Unpin>(
    recv: &mut R,
    buffer: &mut [u8],
    deadline: Instant,
) -> Result<(), Close> {
    if buffer.is_empty() {
        return Ok(());
    }
    tokio::time::timeout_at(deadline, recv.read_exact(buffer))
        .await
        .map_err(|_| Close::protocol("reliable command frame timed out"))?
        .map(|_| ())
        .map_err(|error| Close::protocol(format!("reliable command lane read: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::CLOSE_PROTOCOL;
    use crate::protocol::RECONNECT_TOKEN_BYTES;
    use crate::session::ReconnectToken;
    use crate::world::DemoSimulation;

    fn lane_runtime() -> (Arc<Mutex<MatchRuntime<DemoSimulation>>>, SessionLease) {
        let mut runtime = MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 10);
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        (Arc::new(Mutex::new(runtime)), lease)
    }

    fn lane_command(sequence: u32) -> Vec<u8> {
        crate::encode_command(sequence, &crate::encode_demo_command(1, 0).unwrap()).unwrap()
    }

    /// Spawns the lane on in-memory pipes. Returns the client's write half, the
    /// client's ack reader and the lane task.
    fn spawn_lane(
        runtime: &Arc<Mutex<MatchRuntime<DemoSimulation>>>,
        lease: SessionLease,
        ack_buffer: usize,
        frame_timeout: Duration,
    ) -> (
        tokio::io::DuplexStream,
        tokio::io::DuplexStream,
        tokio::task::JoinHandle<Result<(), Close>>,
    ) {
        let (client_send, server_recv) = tokio::io::duplex(4096);
        let (server_send, client_recv) = tokio::io::duplex(ack_buffer);
        let lane = tokio::spawn(run_command_lane(
            server_recv,
            server_send,
            Arc::clone(runtime),
            lease,
            frame_timeout,
            None,
        ));
        (client_send, client_recv, lane)
    }

    async fn write_lane_header(client: &mut tokio::io::DuplexStream) {
        // The connection consumed the magic while classifying the stream.
        client
            .write_all(&crate::encode_command_lane_header()[STREAM_CLASS_BYTES..])
            .await
            .unwrap();
    }

    async fn read_lane_ack(client: &mut tokio::io::DuplexStream) -> ReliableCommandAck {
        let mut ack = [0_u8; crate::RELIABLE_COMMAND_ACK_BYTES];
        client.read_exact(&mut ack).await.unwrap();
        crate::decode_reliable_command_ack(&ack).unwrap()
    }

    #[tokio::test]
    async fn stalled_partial_lane_frame_times_out_but_an_idle_lane_does_not() {
        let (runtime, lease) = lane_runtime();
        let timeout = Duration::from_millis(200);
        let (mut client, mut acks, lane) = spawn_lane(&runtime, lease, 64, timeout);
        write_lane_header(&mut client).await;
        client.write_all(&lane_command(1)).await.unwrap();
        assert_eq!(
            read_lane_ack(&mut acks).await,
            ReliableCommandAck {
                sequence: 1,
                outcome: ReliableCommandOutcome::Applied
            }
        );
        // Quiet between frames for longer than the frame timeout: still open.
        tokio::time::sleep(timeout * 3).await;
        assert!(!lane.is_finished(), "an idle lane must not time out");

        let frame = lane_command(2);
        client.write_all(&frame[..3]).await.unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(5), lane)
            .await
            .expect("a stalled partial frame must time out")
            .unwrap()
            .unwrap_err();
        assert_eq!(failure.code, CLOSE_PROTOCOL);
        assert!(failure.reason.contains("timed out"), "{failure:?}");
        // The partial frame was never submitted.
        assert_eq!(
            runtime
                .lock()
                .await
                .submit_lane_command(
                    lease.player_id,
                    lease.connection_epoch,
                    CommandLane::Reliable,
                    2,
                    &crate::encode_demo_command(1, 0).unwrap(),
                )
                .unwrap(),
            CommandOutcome::Applied
        );
    }

    #[tokio::test]
    async fn unread_acks_stall_only_the_lane_and_never_hold_the_runtime_lock() {
        let (runtime, lease) = lane_runtime();
        // Room for one ack only: the second ack write blocks on backpressure.
        let (mut client, mut acks, lane) = spawn_lane(
            &runtime,
            lease,
            crate::RELIABLE_COMMAND_ACK_BYTES,
            Duration::from_secs(10),
        );
        write_lane_header(&mut client).await;
        for sequence in 1..=3 {
            client.write_all(&lane_command(sequence)).await.unwrap();
        }
        // Wait until the lane is blocked writing the second ack.
        loop {
            let applied = runtime
                .lock()
                .await
                .replay_log()
                .unwrap()
                .records()
                .iter()
                .filter(|record| matches!(record, crate::ReplayRecord::CommandApplied { .. }))
                .count();
            if applied == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!lane.is_finished());
        {
            let mut guard = runtime
                .try_lock()
                .expect("a lane blocked on acks must not hold the runtime lock");
            guard.advance_tick().unwrap();
        }
        for sequence in 1..=3 {
            assert_eq!(read_lane_ack(&mut acks).await.sequence, sequence);
        }
        drop(client);
        tokio::time::timeout(Duration::from_secs(5), lane)
            .await
            .unwrap()
            .unwrap()
            .expect("FIN at a frame boundary ends the lane cleanly");
    }

    #[tokio::test]
    async fn frozen_runtime_closes_the_lane_without_acknowledging() {
        let (runtime, lease) = lane_runtime();
        let (mut client, mut acks, lane) = spawn_lane(&runtime, lease, 64, Duration::from_secs(10));
        write_lane_header(&mut client).await;
        runtime.lock().await.freeze_for_recovery();
        client.write_all(&lane_command(1)).await.unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(5), lane)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(failure.code, CLOSE_RUNTIME);
        let mut rest = Vec::new();
        acks.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty(), "a frozen command must not be acknowledged");
        let mut runtime = runtime.lock().await;
        runtime.resume_after_failed_recovery();
        assert_eq!(
            runtime
                .submit_lane_command(
                    lease.player_id,
                    lease.connection_epoch,
                    CommandLane::Reliable,
                    1,
                    &crate::encode_demo_command(1, 0).unwrap(),
                )
                .unwrap(),
            CommandOutcome::Applied,
            "the unacknowledged sequence stays available for the re-send"
        );
    }

    #[tokio::test]
    async fn lane_header_must_match_exactly_before_any_frame() {
        for remainder in [
            vec![
                crate::COMMAND_LANE_FORMAT_VERSION + 1,
                crate::PROTOCOL_VERSION,
            ],
            vec![crate::COMMAND_LANE_FORMAT_VERSION],
        ] {
            let (runtime, lease) = lane_runtime();
            let (mut client, _acks, lane) =
                spawn_lane(&runtime, lease, 64, Duration::from_millis(200));
            client.write_all(&remainder).await.unwrap();
            client.shutdown().await.unwrap();
            let failure = tokio::time::timeout(Duration::from_secs(5), lane)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(failure.code, CLOSE_PROTOCOL);
        }
    }
}
