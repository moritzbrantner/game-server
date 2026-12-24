//! One WebTransport session from accepted request to close.

use super::admission::{AdmissionRequest, generate_reconnect_token, rollback_failed_welcome};
use super::command_lane::run_command_lane;
use super::control_dispatch::dispatch_control;
use super::publication::{SnapshotPublication, snapshot_for_connection};
use super::snapshot_sender::{SnapshotDelivery, SnapshotSendError, SnapshotSender};
use super::{
    CLOSE_DATAGRAM, CLOSE_PROTOCOL, CLOSE_RUNTIME, CLOSE_SERVER, COMMAND_LANE_FRAME_TIMEOUT,
    CONTROL_STREAM_TIMEOUT, ConnectionState, STREAM_CLASS_BYTES,
};
use crate::control::{
    CONTROL_HEADER_BYTES, ControlContext, ControlService, MAX_CONTROL_PAYLOAD_BYTES,
    decode_control_request, encode_control_response,
};
use crate::protocol::{
    COMMAND_LANE_MAGIC, MAX_COMMAND_LANES_PER_CONNECTION, Welcome, decode_command,
    encode_command_rejection, encode_welcome,
};
use crate::runtime::{MatchRuntime, RuntimeError};
use crate::runtime_measurements::{RuntimeCounter, RuntimeMeasurements, RuntimeQueue};
use crate::session::SessionLease;
use crate::simulation::GameSimulation;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore, broadcast};
use tokio::task::JoinSet;
use tokio::time::Instant;
use wtransport::{Connection, RecvStream, SendStream, VarInt};

const WELCOME_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_CONTROL_STREAMS: usize = 4;
/// Client-opened bidirectional streams waiting for their first four bytes.
const MAX_PENDING_STREAM_CLASSIFICATIONS: usize = 4;

pub(crate) async fn handle_connection<S: GameSimulation>(
    connection: Connection,
    state: ConnectionState<S>,
    admission: AdmissionRequest,
) -> Result<(), String> {
    if connection.max_datagram_size().is_none() {
        close(
            &connection,
            CLOSE_DATAGRAM,
            "WebTransport datagrams are required",
        );
        return Ok(());
    }

    // Subscribe before admission: retirement can occur while the welcome stream is opening.
    let mut shutdown = state.shutdown.subscribe();
    let replacement_token = generate_reconnect_token()?;
    // Keep hosted process drain atomic with new admission, without holding the
    // gate during the welcome handshake or established connection.
    let admission_guard = match (&state.admission_gate, admission) {
        (Some(gate), AdmissionRequest::New) => Some(gate.read().await),
        _ => None,
    };
    if admission_guard.as_deref().copied().unwrap_or(false) {
        close(
            &connection,
            CLOSE_RUNTIME,
            &RuntimeError::Draining.to_string(),
        );
        return Ok(());
    }
    let lease = {
        let mut runtime = state.lock_runtime().await;
        match admission {
            AdmissionRequest::New => runtime.admit(replacement_token),
            AdmissionRequest::Reconnect(previous_token) => {
                runtime.reconnect(previous_token, replacement_token)
            }
        }
    };
    drop(admission_guard);
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => {
            close(&connection, CLOSE_RUNTIME, &error.to_string());
            return Ok(());
        }
    };

    if let Err(error) = send_welcome(&connection, lease, &state, &mut shutdown).await {
        let cleanup = {
            let mut runtime = state.lock_runtime().await;
            rollback_failed_welcome(&mut runtime, admission, lease)
        };
        if let Err(cleanup_error) = cleanup {
            eprintln!("failed to roll back incomplete welcome: {cleanup_error}");
        }
        close(&connection, CLOSE_RUNTIME, &error);
        return Ok(());
    }

    let result = run_established_connection(&connection, lease, &state, &mut shutdown).await;
    state
        .lock_runtime()
        .await
        .disconnect(lease.player_id, lease.connection_epoch);
    result
}

async fn send_welcome<S: GameSimulation>(
    connection: &Connection,
    lease: SessionLease,
    state: &ConnectionState<S>,
    shutdown: &mut broadcast::Receiver<()>,
) -> Result<(), String> {
    let (tick_hz, max_players, current_tick) = {
        let runtime = state.lock_runtime().await;
        (
            runtime.tick_hz(),
            u16::try_from(runtime.max_players())
                .map_err(|_| "player capacity exceeds wire limit")?,
            runtime.current_tick(),
        )
    };
    let welcome = encode_welcome(Welcome {
        player_id: lease.player_id,
        tick_hz,
        max_players,
        current_tick,
        connection_epoch: lease.connection_epoch,
        reconnect_token: lease.reconnect_token.0,
        reconnect_grace_ticks: lease.reconnect_grace_ticks,
    });
    let handshake = async {
        let opening = connection
            .open_uni()
            .await
            .map_err(|error| error.to_string())?;
        let mut welcome_stream = opening.await.map_err(|error| error.to_string())?;
        welcome_stream
            .write_all(&welcome)
            .await
            .map_err(|error| error.to_string())?;
        // The welcome is delivered once written and finished locally. Waiting for the
        // peer's ACK would tie admission to the path and to the client's stream state.
        finish_locally(&mut welcome_stream)
    };

    // Biased: a welcome that is completely written counts as delivered, even if
    // shutdown or a connection close becomes ready in the same poll. Rolling it back
    // could invalidate a token the client already holds (ADR-0001, ADR-0009).
    tokio::select! {
        biased;
        result = tokio::time::timeout(WELCOME_HANDSHAKE_TIMEOUT, handshake) => {
            match result {
                Ok(result) => result,
                Err(_) => Err("welcome handshake timed out".to_owned()),
            }
        }
        _ = shutdown.recv() => Err("server stopped before welcome completed".to_owned()),
        _ = connection.closed() => Err("connection closed before welcome completed".to_owned()),
    }
}

/// Queues the FIN of a server-written frame without waiting for the peer.
///
/// wtransport's `SendStream::finish()` queues the FIN and then awaits `stopped()`,
/// which resolves only once the peer has acknowledged every byte or has sent
/// STOP_SENDING. Server frames (welcome, command rejection, control response) count
/// as delivered once they are written and finished locally (ADR-0009): the outcome
/// is already fixed, and a path outage or a client that drops the stream after
/// reading the frame must not turn a delivered frame into a failure. QUIC keeps
/// retransmitting the finished stream until the peer acknowledges it or the
/// connection ends, also after the handle is dropped; quinn's drop finishes an
/// unfinished stream and never resets a finished one.
fn finish_locally(stream: &mut SendStream) -> Result<(), String> {
    stream
        .quic_stream_mut()
        .finish()
        .map_err(|_| "stream was already finished or reset".to_owned())
}

async fn run_established_connection<S: GameSimulation>(
    connection: &Connection,
    lease: SessionLease,
    state: &ConnectionState<S>,
    shutdown: &mut broadcast::Receiver<()>,
) -> Result<(), String> {
    let mut snapshots = state.snapshots.subscribe();
    let mut snapshot_sender = SnapshotSender::default();
    let control_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_CONTROL_STREAMS));
    let classification_permits = Arc::new(Semaphore::new(MAX_PENDING_STREAM_CLASSIFICATIONS));
    // Dropping these sets when the connection ends aborts every stream task,
    // including a lane stalled on a read or on an ack the client never reads.
    let mut stream_tasks = JoinSet::new();
    let mut lane_tasks = JoinSet::new();
    let mut lanes_opened = 0_usize;
    loop {
        tokio::select! {
            datagram = connection.receive_datagram() => {
                match datagram {
                    Ok(datagram) => match decode_command(datagram.as_ref()) {
                        Ok(command) => {
                            let outcome = {
                                let mut runtime = state.lock_runtime().await;
                                runtime.submit_command(lease.player_id, lease.connection_epoch, command.sequence, &command.payload)
                            };
                            match outcome {
                                Ok(_) | Err(RuntimeError::Frozen) => {}
                                Err(RuntimeError::Simulation(error)) if error.command_rejection().is_some() => {
                                    if let Some(payload) = error.command_rejection()
                                        && send_command_rejection(connection, command.sequence, payload, shutdown).await.is_err()
                                    {
                                        close(connection, CLOSE_PROTOCOL, "command rejection delivery failed");
                                        return Ok(());
                                    }
                                }
                                Err(error) => {
                                    close(connection, CLOSE_PROTOCOL, &error.to_string());
                                    return Ok(());
                                }
                            }
                        }
                        Err(error) => {
                            close(connection, CLOSE_PROTOCOL, &error.to_string());
                            return Ok(());
                        }
                    },
                    Err(_) => return Ok(()),
                }
            }
            stream = connection.accept_bi() => {
                let (send_stream, recv_stream) = match stream {
                    Ok(streams) => streams,
                    Err(_) => return Ok(()),
                };
                // Classification takes neither a control permit nor the runtime lock.
                let classification = match Arc::clone(&classification_permits).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        // Until classified, a stream is a control stream as far as clients can tell.
                        eprintln!("reliable control stream rejected: concurrency limit reached before classification");
                        continue;
                    }
                };
                // The control deadline starts at accept, exactly as before classification existed.
                let deadline = Instant::now() + CONTROL_STREAM_TIMEOUT;
                let control_permits = Arc::clone(&control_permits);
                let runtime = Arc::clone(&state.runtime);
                let control = Arc::clone(&state.control);
                let control_handlers = Arc::clone(&state.control_handlers);
                let measurements = state.measurements.clone();
                let context = ControlContext {
                    player_id: lease.player_id,
                    connection_epoch: lease.connection_epoch,
                };
                stream_tasks.spawn(async move {
                    let mut recv_stream = recv_stream;
                    let prefix = classify_stream(&mut recv_stream, deadline).await;
                    drop(classification);
                    let prefix = match prefix {
                        Ok(prefix) => prefix,
                        Err(error) => return ClientStream::Control(Err(error)),
                    };
                    if &prefix == COMMAND_LANE_MAGIC {
                        return ClientStream::CommandLane(send_stream, recv_stream);
                    }
                    let Ok(_permit) = control_permits.try_acquire_owned() else {
                        return ClientStream::Control(Err(
                            "reliable control stream rejected: concurrency limit reached".to_owned(),
                        ));
                    };
                    ClientStream::Control(
                        run_control_stream(
                            send_stream,
                            recv_stream,
                            prefix,
                            deadline,
                            context,
                            runtime,
                            control,
                            control_handlers,
                            measurements,
                        )
                        .await,
                    )
                });
            }
            completed = stream_tasks.join_next(), if !stream_tasks.is_empty() => {
                match completed {
                    Some(Ok(ClientStream::CommandLane(send_stream, recv_stream))) => {
                        if lanes_opened >= MAX_COMMAND_LANES_PER_CONNECTION {
                            close(connection, CLOSE_PROTOCOL, "only one reliable command lane is allowed per connection");
                            return Ok(());
                        }
                        lanes_opened += 1;
                        lane_tasks.spawn(run_command_lane(
                            recv_stream,
                            send_stream,
                            Arc::clone(&state.runtime),
                            lease,
                            COMMAND_LANE_FRAME_TIMEOUT,
                            state.measurements.clone(),
                        ));
                    }
                    Some(Ok(ClientStream::Control(Ok(())))) | None => {}
                    Some(Ok(ClientStream::Control(Err(error)))) => eprintln!("reliable control stream failed: {error}"),
                    Some(Err(error)) => eprintln!("reliable control task failed: {error}"),
                }
            }
            lane = lane_tasks.join_next(), if !lane_tasks.is_empty() => {
                match lane {
                    // A FIN at a frame boundary ends the lane, not the connection.
                    Some(Ok(Ok(()))) | None => {}
                    Some(Ok(Err(failure))) => {
                        close(connection, failure.code, &failure.reason);
                        return Ok(());
                    }
                    Some(Err(error)) => {
                        close(connection, CLOSE_RUNTIME, &format!("reliable command lane task failed: {error}"));
                        return Ok(());
                    }
                }
            }
            snapshot = snapshots.recv() => {
                if let Some(measurements) = &state.measurements {
                    measurements.record_depth(RuntimeQueue::SnapshotPublications, snapshots.len() as u64);
                }
                match snapshot {
                    Ok(publication) => {
                        let runtime = state.lock_runtime().await;
                        if let SnapshotPublication::CommittedPlayers(frames) = &publication
                            && !frames.contains_key(&lease.player_id)
                        {
                            if let Err(error) = runtime.validate_connection(lease.player_id, lease.connection_epoch) {
                                close(connection, CLOSE_RUNTIME, &error.to_string());
                                return Ok(());
                            }
                            continue;
                        }
                        let snapshot = match snapshot_for_connection(&runtime, lease, &publication) {
                            Ok(snapshot) => snapshot,
                            Err(error) => {
                                close(connection, CLOSE_RUNTIME, &error);
                                return Ok(());
                            }
                        };
                        let delivery = snapshot_sender.send(connection, &snapshot, state.measurements.as_ref());
                        if let Some(measurements) = &state.measurements
                            && matches!(delivery, Ok(SnapshotDelivery::Abandoned) | Err(_))
                        {
                            measurements.increment(RuntimeCounter::DroppedSnapshotEnqueues, 1);
                        }
                        match delivery {
                            Ok(_) => {}
                            Err(SnapshotSendError::DatagramsUnavailable) => {
                                close(connection, CLOSE_DATAGRAM, "WebTransport datagrams are required");
                                return Ok(());
                            }
                            Err(SnapshotSendError::Unsendable(error)) => {
                                close(
                                    connection,
                                    CLOSE_DATAGRAM,
                                    &format!("snapshot exceeds datagram budget: {error}"),
                                );
                                return Ok(());
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        if let Some(measurements) = &state.measurements {
                            measurements.increment(RuntimeCounter::LaggedPublications, count);
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        close(connection, CLOSE_SERVER, "snapshot source closed");
                        return Ok(());
                    }
                }
            }
            _ = shutdown.recv() => {
                close(connection, CLOSE_SERVER, "server shutting down");
                return Ok(());
            }
            _ = connection.closed() => return Ok(()),
        }
    }
}

async fn send_command_rejection(
    connection: &Connection,
    sequence: u32,
    payload: &[u8],
    shutdown: &mut broadcast::Receiver<()>,
) -> Result<(), String> {
    let frame = encode_command_rejection(sequence, payload).map_err(|error| error.to_string())?;
    let delivery = async {
        let opening = connection
            .open_uni()
            .await
            .map_err(|error| error.to_string())?;
        let mut stream = opening.await.map_err(|error| error.to_string())?;
        stream
            .write_all(&frame)
            .await
            .map_err(|error| error.to_string())?;
        finish_locally(&mut stream)
    };
    // One rejection is in flight per connection; a non-reading client cannot retain work indefinitely.
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(2), delivery) => result.map_err(|_| "command rejection delivery timed out".to_owned())?,
        _ = shutdown.recv() => Err("server stopped during command rejection".to_owned()),
        _ = connection.closed() => Err("connection ended during command rejection".to_owned()),
    }
}

/// A classified client-opened bidirectional stream.
enum ClientStream {
    /// A finished control exchange.
    Control(Result<(), String>),
    /// A command lane whose magic was consumed; the main loop enforces the lane limit.
    CommandLane(SendStream, RecvStream),
}

/// Reads the first bytes that tell control and command lane streams apart.
async fn classify_stream(
    recv_stream: &mut RecvStream,
    deadline: Instant,
) -> Result<[u8; STREAM_CLASS_BYTES], String> {
    let mut prefix = [0_u8; STREAM_CLASS_BYTES];
    tokio::time::timeout_at(deadline, recv_stream.read_exact(&mut prefix))
        .await
        .map_err(|_| "reliable control stream timed out before classification".to_owned())?
        .map_err(|error| error.to_string())?;
    Ok(prefix)
}

#[allow(clippy::too_many_arguments)]
async fn run_control_stream<S: GameSimulation>(
    mut send_stream: SendStream,
    mut recv_stream: RecvStream,
    prefix: [u8; STREAM_CLASS_BYTES],
    deadline: Instant,
    context: ControlContext,
    runtime: Arc<Mutex<MatchRuntime<S>>>,
    control: Arc<dyn ControlService>,
    control_handlers: Arc<Semaphore>,
    measurements: Option<RuntimeMeasurements>,
) -> Result<(), String> {
    let exchange = async {
        let mut header = [0_u8; CONTROL_HEADER_BYTES];
        header[..STREAM_CLASS_BYTES].copy_from_slice(&prefix);
        recv_stream
            .read_exact(&mut header[STREAM_CLASS_BYTES..])
            .await
            .map_err(|error| error.to_string())?;
        let payload_len = usize::from(u16::from_be_bytes([header[6], header[7]]));
        if payload_len > MAX_CONTROL_PAYLOAD_BYTES {
            return Err(format!(
                "declared reliable-control payload {payload_len} exceeds maximum {MAX_CONTROL_PAYLOAD_BYTES}"
            ));
        }

        let mut frame = Vec::with_capacity(CONTROL_HEADER_BYTES + payload_len);
        frame.extend_from_slice(&header);
        frame.resize(CONTROL_HEADER_BYTES + payload_len, 0);
        if payload_len > 0 {
            recv_stream
                .read_exact(&mut frame[CONTROL_HEADER_BYTES..])
                .await
                .map_err(|error| error.to_string())?;
        }
        let request = decode_control_request(&frame).map_err(|error| error.to_string())?;
        let mut trailing = [0_u8; 1];
        match recv_stream
            .read(&mut trailing)
            .await
            .map_err(|error| error.to_string())?
        {
            None => {}
            Some(count) => {
                return Err(format!(
                    "reliable-control request has {count} trailing byte(s)"
                ));
            }
        }

        let handled = dispatch_control(
            runtime,
            context,
            control,
            control_handlers,
            request.payload,
            measurements.as_ref(),
        )
        .await?;
        let response = match handled {
            Ok(payload) => match encode_control_response(true, &payload) {
                Ok(response) => response,
                Err(error) => {
                    eprintln!("reliable-control response rejected: {error}");
                    encode_control_response(false, b"").map_err(|error| error.to_string())?
                }
            },
            Err(error) => {
                eprintln!("reliable-control request rejected: {error}");
                encode_control_response(false, b"").map_err(|error| error.to_string())?
            }
        };

        send_stream
            .write_all(&response)
            .await
            .map_err(|error| error.to_string())?;
        finish_locally(&mut send_stream)
    };

    tokio::time::timeout_at(deadline, exchange)
        .await
        .map_err(|_| "reliable control stream timed out".to_owned())?
}

fn close(connection: &Connection, code: u32, reason: &str) {
    connection.close(VarInt::from_u32(code), reason.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{SNAPSHOT_CHANNEL_DEPTH, snapshot_publication};
    use crate::simulation::{SimulationSnapshot, SnapshotScope};
    use crate::world::DemoSimulation;

    const LARGE_PROJECTION_BYTES: usize = 12_000;
    fn large_projection(player_id: crate::PlayerId, tick: u64) -> Vec<u8> {
        (0..LARGE_PROJECTION_BYTES)
            .map(|index| (index as u64 ^ tick ^ u64::from(player_id)).to_le_bytes()[0])
            .collect()
    }

    struct LargeProjectionSimulation {
        tick: u64,
    }

    impl GameSimulation for LargeProjectionSimulation {
        fn tick_hz(&self) -> u16 {
            50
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
            player_id: crate::PlayerId,
        ) -> Result<SimulationSnapshot, crate::SimulationError> {
            Ok(SimulationSnapshot::new(
                self.tick,
                large_projection(player_id, self.tick),
            ))
        }
    }

    struct RejectingSimulation(DemoSimulation);

    impl GameSimulation for RejectingSimulation {
        fn tick_hz(&self) -> u16 {
            self.0.tick_hz()
        }
        fn max_players(&self) -> usize {
            self.0.max_players()
        }
        fn current_tick(&self) -> u64 {
            self.0.current_tick()
        }
        fn add_player(&mut self, player: crate::PlayerId) -> Result<(), crate::SimulationError> {
            self.0.add_player(player)
        }
        fn remove_player(&mut self, player: crate::PlayerId) -> bool {
            self.0.remove_player(player)
        }
        fn advance_tick(&mut self) -> Result<(), crate::SimulationError> {
            self.0.advance_tick()
        }
        fn snapshot(&self) -> Result<SimulationSnapshot, crate::SimulationError> {
            self.0.snapshot()
        }
        fn apply_command(
            &mut self,
            player: crate::PlayerId,
            sequence: u32,
            payload: &[u8],
        ) -> Result<(), crate::SimulationError> {
            if payload == b"invalid" {
                Err(crate::SimulationError::command_rejected(b"private-reason".to_vec()).unwrap())
            } else if payload == b"fatal" {
                Err(crate::SimulationError::new("fatal command"))
            } else {
                self.0.apply_command(player, sequence, payload)
            }
        }
    }

    #[tokio::test]
    async fn rejected_commands_reply_only_to_the_requesting_connection_without_consuming_sequence_or_replay()
     {
        use crate::{
            WELCOME_BYTES, decode_command_rejection, decode_welcome, encode_command,
            encode_demo_command, verify_replay,
        };
        use std::net::{Ipv4Addr, SocketAddr};
        use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};
        tokio::time::timeout(Duration::from_secs(20), async {
            let identity = Identity::self_signed(["localhost", "127.0.0.1"]).unwrap();
            let hash = identity.certificate_chain().as_slice()[0].hash();
            let endpoint = Endpoint::server(
                ServerConfig::builder()
                    .with_bind_address(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                    .with_identity(identity)
                    .build(),
            )
            .unwrap();
            let port = endpoint.local_addr().unwrap().port();
            let (snapshots, _) = broadcast::channel(1);
            let (shutdown, _) = broadcast::channel(1);
            let state = ConnectionState {
                measurements: None,
                runtime: Arc::new(Mutex::new(MatchRuntime::new_with_replay_capture(
                    RejectingSimulation(DemoSimulation::new()),
                    10,
                ))),
                control: Arc::new(crate::RejectControlService),
                control_handlers: Arc::new(Semaphore::new(1)),
                snapshots,
                shutdown,
                admission_gate: None,
            };
            let mut tasks = JoinSet::new();
            let accepting = state.clone();
            tasks.spawn(async move {
                let mut handlers = JoinSet::new();
                loop {
                    let request = endpoint.accept().await.await.unwrap();
                    let connection = request.accept().await.unwrap();
                    let state = accepting.clone();
                    handlers.spawn(async move {
                        handle_connection(connection, state, AdmissionRequest::New)
                            .await
                            .unwrap();
                    });
                }
            });
            let client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_server_certificate_hashes([hash])
                    .build(),
            )
            .unwrap();
            let first = client
                .connect(format!("https://127.0.0.1:{port}/game"))
                .await
                .unwrap();
            let mut welcome = [0; WELCOME_BYTES];
            first
                .accept_uni()
                .await
                .unwrap()
                .read_exact(&mut welcome)
                .await
                .unwrap();
            let first_lease = decode_welcome(&welcome).unwrap();
            let second = client
                .connect(format!("https://127.0.0.1:{port}/game"))
                .await
                .unwrap();
            second
                .accept_uni()
                .await
                .unwrap()
                .read_exact(&mut welcome)
                .await
                .unwrap();
            let before = state.runtime.lock().await.snapshot().unwrap();
            let before_records = state
                .runtime
                .lock()
                .await
                .replay_log()
                .unwrap()
                .records()
                .len();
            first
                .send_datagram(encode_command(1, b"invalid").unwrap())
                .unwrap();
            let mut stream = first.accept_uni().await.unwrap();
            let mut frame = [0; 22];
            stream.read_exact(&mut frame).await.unwrap();
            assert_eq!(
                decode_command_rejection(&frame).unwrap(),
                crate::CommandRejectionFrame {
                    sequence: 1,
                    payload: b"private-reason".to_vec()
                }
            );
            assert_eq!(stream.read(&mut [0]).await.unwrap(), None);
            assert_eq!(state.runtime.lock().await.snapshot().unwrap(), before);
            assert_eq!(
                state
                    .runtime
                    .lock()
                    .await
                    .replay_log()
                    .unwrap()
                    .records()
                    .len(),
                before_records
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(100), second.accept_uni())
                    .await
                    .is_err()
            );
            first
                .send_datagram(encode_command(1, &encode_demo_command(1, 0).unwrap()).unwrap())
                .unwrap();
            loop {
                if state
                    .runtime
                    .lock()
                    .await
                    .replay_log()
                    .unwrap()
                    .records()
                    .len()
                    > before_records
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            {
                let mut runtime = state.runtime.lock().await;
                runtime.advance_tick().unwrap();
                assert_eq!(
                    verify_replay(
                        RejectingSimulation(DemoSimulation::new()),
                        runtime.replay_log().unwrap()
                    )
                    .unwrap()
                    .final_snapshot,
                    runtime.snapshot().unwrap()
                );
                assert!(
                    runtime
                        .validate_connection(first_lease.player_id, first_lease.connection_epoch)
                        .is_ok()
                );
            }
            first
                .send_datagram(encode_command(2, b"fatal").unwrap())
                .unwrap();
            first.closed().await;
            second.close(VarInt::from_u32(0), b"done");
            tasks.shutdown().await;
        })
        .await
        .expect("private rejection must complete without disconnecting a valid sender");
    }

    #[tokio::test]
    async fn snapshot_larger_than_the_datagram_budget_reaches_a_webtransport_client() {
        use crate::control::RejectControlService;
        use crate::protocol::{WELCOME_BYTES, decode_welcome};
        use crate::reassembly::SnapshotReassembler;
        use std::net::{Ipv4Addr, SocketAddr};
        use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};

        let identity = Identity::self_signed(["localhost", "127.0.0.1"]).unwrap();
        let certificate_hash = identity.certificate_chain().as_slice()[0].hash();
        let server = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .with_identity(identity)
                .build(),
        )
        .unwrap();
        let port = server.local_addr().unwrap().port();
        let (snapshots, _) = broadcast::channel(SNAPSHOT_CHANNEL_DEPTH);
        let (shutdown, _) = broadcast::channel(1);
        let state = ConnectionState {
            measurements: None,
            runtime: Arc::new(Mutex::new(MatchRuntime::new(
                LargeProjectionSimulation { tick: 0 },
                10,
            ))),
            control: Arc::new(RejectControlService),
            control_handlers: Arc::new(Semaphore::new(1)),
            snapshots,
            admission_gate: None,
            shutdown,
        };
        let mut server_tasks = JoinSet::new();
        let connection_state = state.clone();
        server_tasks.spawn(async move {
            let request = server.accept().await.await.unwrap();
            let connection = request.accept().await.unwrap();
            handle_connection(connection, connection_state, AdmissionRequest::New)
                .await
                .unwrap();
        });
        server_tasks.spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(20));
            loop {
                ticker.tick().await;
                let snapshot = state.runtime.lock().await.advance_tick().unwrap();
                let publication =
                    snapshot_publication(SnapshotScope::PlayerScoped, snapshot, None).unwrap();
                let _ = state.snapshots.send(publication);
            }
        });

        let client = Endpoint::client(
            ClientConfig::builder()
                .with_bind_default()
                .with_server_certificate_hashes([certificate_hash])
                .build(),
        )
        .unwrap();
        let (welcome, snapshot, budget, stats) =
            tokio::time::timeout(Duration::from_secs(20), async {
                let connection = client
                    .connect(format!("https://127.0.0.1:{port}/game"))
                    .await
                    .unwrap();
                let mut welcome_stream = connection.accept_uni().await.unwrap();
                let mut welcome = [0_u8; WELCOME_BYTES];
                welcome_stream.read_exact(&mut welcome).await.unwrap();
                let welcome = decode_welcome(&welcome).unwrap();

                let mut reassembler = SnapshotReassembler::new();
                let snapshot = loop {
                    let datagram = connection.receive_datagram().await.unwrap();
                    if let Some(snapshot) = reassembler.accept(&datagram).unwrap() {
                        break snapshot;
                    }
                };
                let budget = connection.max_datagram_size().unwrap();
                connection.close(VarInt::from_u32(0), b"done");
                (welcome, snapshot, budget, reassembler.stats())
            })
            .await
            .expect("a fragmented snapshot must reach the client");
        server_tasks.shutdown().await;

        assert!(
            LARGE_PROJECTION_BYTES > 4 * budget,
            "projection must exceed the datagram budget ({budget} bytes)"
        );
        assert_eq!(
            snapshot.payload,
            large_projection(welcome.player_id, snapshot.tick)
        );
        assert_eq!(stats.whole_snapshots, 0);
        assert_eq!(stats.reassembled_snapshots, 1);
        assert!(stats.buffered_fragments >= 5);
    }
}
