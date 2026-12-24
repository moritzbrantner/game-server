//! One WebRTC peer from its opened channels to its close.
//!
//! The rules of a session (admission, welcome rollback, command lanes, control dispatch,
//! snapshot fencing) are the ones in [`crate::connection`]. This module maps them onto data
//! channels and rechecks the game's authorization at every step.

use super::content::ContentBinding;
use super::peer::{self, Channels, NEGOTIATE_TIMEOUT, Peer};
use super::{Result, TICKET_BYTES, WebRtcError};
use crate::connection::{
    self, AdmissionRequest, COMMAND_LANE_FRAME_TIMEOUT, CONTROL_EXCHANGE_TIMEOUT, ConnectionState,
    STREAM_CLASS_BYTES, SentTicks, SnapshotPublication,
};
use crate::protocol::{
    COMMAND_HEADER_BYTES, MAX_COMMAND_PAYLOAD_BYTES, RECONNECT_TOKEN_BYTES,
    RELIABLE_COMMAND_ACK_BYTES,
};
use crate::runtime_measurements::{RuntimeCounter, RuntimeMeasurements, RuntimeTiming};
use crate::{
    ControlContext, ControlService, ControlServiceError, GameSimulation, ReconnectToken,
    SessionLease,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tokio::time::timeout;

/// Reliable commands one peer may have in the lane interpreter before their acks
/// are taken out. All their acks fit the interpreter's pipe, so it never blocks
/// on an ack while the peer loop blocks on handing it a command.
const MAX_UNACKNOWLEDGED_LANE_COMMANDS: usize = 64;
const LANE_PIPE_BYTES: usize = 8 * 1024;
/// How soon an idle peer notices that the game revoked its authorization.
const AUTHORIZATION_POLL: Duration = Duration::from_millis(100);

const REVOKED: WebRtcError = WebRtcError("game admission revoked");

/// Whether the game still authorizes the peer's participant.
pub(super) type Authorize = Arc<dyn Fn() -> bool + Send + Sync>;

struct AuthorizedControl {
    inner: Arc<dyn ControlService>,
    authorize: Authorize,
}
impl ControlService for AuthorizedControl {
    fn handle(
        &self,
        context: ControlContext,
        payload: &[u8],
    ) -> std::result::Result<Vec<u8>, ControlServiceError> {
        if !(self.authorize)() {
            return Err(ControlServiceError::new("game admission revoked"));
        }
        self.inner.handle(context, payload)
    }
}

pub(super) async fn serve_peer<S: GameSimulation>(
    mut peer: Peer,
    channels: Channels,
    ticket: [u8; TICKET_BYTES],
    mut state: ConnectionState<S>,
    content: Option<ContentBinding>,
    authorize: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<()> {
    let authorize: Authorize = Arc::new(authorize);
    state.control = Arc::new(AuthorizedControl {
        inner: Arc::clone(&state.control),
        authorize: Arc::clone(&authorize),
    });
    let mut shutdown = state.shutdown.subscribe();
    let admission = timeout(NEGOTIATE_TIMEOUT, receive_admission(&channels, &ticket))
        .await
        .map_err(|_| WebRtcError("admission timed out"))??;
    // Authorization may have changed while ICE and the ticket exchange ran.
    if !authorize() {
        return Err(REVOKED);
    }
    let token = connection::generate_reconnect_token()
        .map_err(|_| WebRtcError("reconnect randomness unavailable"))?;
    let (lease, welcome) = {
        let gate = match &state.admission_gate {
            Some(gate) => Some(gate.read().await),
            None => None,
        };
        if gate.as_ref().is_some_and(|gate| **gate) || !authorize() {
            return Err(REVOKED);
        }
        let mut runtime = state.lock_runtime().await;
        if !authorize() {
            return Err(REVOKED);
        }
        let lease = admission
            .lease(&mut runtime, token)
            .map_err(|_| WebRtcError("authoritative admission refused"))?;
        let welcome = connection::welcome(&runtime, lease)
            .map_err(|_| WebRtcError("capacity exceeds wire limit"))?;
        (lease, crate::encode_welcome(welcome))
    };
    let result = match peer::send(&channels.session, &welcome).await {
        Err(error) => {
            connection::rollback_failed_welcome(&mut *state.lock_runtime().await, admission, lease)
                .map_err(|_| WebRtcError("welcome rollback failed"))?;
            Err(error)
        }
        Ok(()) => {
            EstablishedPeer::new(&channels, lease, &state, &authorize, content)
                .run(&mut peer, &mut shutdown)
                .await
        }
    };
    state
        .lock_runtime()
        .await
        .disconnect(lease.player_id, lease.connection_epoch);
    peer.pc.close().await?;
    result
}

/// Tells the guest that the session channel is ready, then takes its ticket and, for a
/// returning player, the reconnect token behind it.
async fn receive_admission(
    channels: &Channels,
    ticket: &[u8; TICKET_BYTES],
) -> Result<AdmissionRequest> {
    peer::opened(&channels.session).await?;
    peer::send(&channels.session, &super::ADMISSION_READY).await?;
    let admission = peer::receive(&channels.session, TICKET_BYTES + RECONNECT_TOKEN_BYTES).await?;
    let token = admission
        .strip_prefix(ticket)
        .ok_or(WebRtcError("invalid admission ticket"))?;
    if token.is_empty() {
        return Ok(AdmissionRequest::New);
    }
    let token = token
        .try_into()
        .map_err(|_| WebRtcError("invalid admission ticket"))?;
    Ok(AdmissionRequest::Reconnect(ReconnectToken(token)))
}

struct EstablishedPeer<'a, S> {
    channels: &'a Channels,
    lease: SessionLease,
    state: &'a ConnectionState<S>,
    authorize: &'a Authorize,
    sent: SentTicks,
    // Dropping these sets when the peer ends aborts the lane, control and content work.
    lane_task: JoinSet<()>,
    lane: LanePipe,
    controls: JoinSet<Result<std::result::Result<Vec<u8>, ControlServiceError>>>,
    content: Option<Arc<ContentBinding>>,
    content_tasks: JoinSet<Result<Vec<u8>>>,
}

/// The peer's end of the pipe to the reliable command lane interpreter.
struct LanePipe {
    acks: ReadHalf<DuplexStream>,
    commands: WriteHalf<DuplexStream>,
    header_sent: bool,
    unacknowledged: usize,
}

impl<'a, S: GameSimulation> EstablishedPeer<'a, S> {
    fn new(
        channels: &'a Channels,
        lease: SessionLease,
        state: &'a ConnectionState<S>,
        authorize: &'a Authorize,
        content: Option<ContentBinding>,
    ) -> Self {
        // Translate ordered message boundaries to the existing reliable byte-stream
        // interpreter, preserving its header/ack/watermark/rejection rules.
        let (local, remote) = tokio::io::duplex(LANE_PIPE_BYTES);
        let (lane_read, lane_write) = tokio::io::split(remote);
        let lane_authorize = Arc::clone(authorize);
        let interpreter = connection::run_command_lane_with_authorization(
            lane_read,
            lane_write,
            Arc::clone(&state.runtime),
            lease,
            COMMAND_LANE_FRAME_TIMEOUT,
            state.measurements.clone(),
            move || lane_authorize(),
        );
        let mut lane_task = JoinSet::new();
        lane_task.spawn(async move {
            let _ = interpreter.await;
        });
        let (acks, commands) = tokio::io::split(local);
        Self {
            channels,
            lease,
            state,
            authorize,
            sent: SentTicks::default(),
            lane_task,
            lane: LanePipe {
                acks,
                commands,
                header_sent: false,
                unacknowledged: 0,
            },
            controls: JoinSet::new(),
            content: content.map(Arc::new),
            content_tasks: JoinSet::new(),
        }
    }

    async fn run(&mut self, peer: &mut Peer, shutdown: &mut broadcast::Receiver<()>) -> Result<()> {
        let channels = self.channels;
        let mut snapshots = self.state.snapshots.subscribe();
        let mut ack = [0_u8; RELIABLE_COMMAND_ACK_BYTES];
        let mut authorization_poll = tokio::time::interval(AUTHORIZATION_POLL);
        loop {
            self.require_authorization()?;
            tokio::select! {
                frame = peer::receive(&channels.realtime, peer::DATAGRAM_BUDGET) => {
                    self.submit_datagram(&frame?).await?;
                }
                frame = peer::receive(
                    &channels.commands,
                    MAX_COMMAND_PAYLOAD_BYTES + COMMAND_HEADER_BYTES,
                ), if self.lane.unacknowledged < MAX_UNACKNOWLEDGED_LANE_COMMANDS => {
                    let frame = frame?;
                    self.require_authorization()?;
                    self.lane.forward(&frame).await?;
                }
                read = self.lane.acks.read_exact(&mut ack) => {
                    read.map_err(|_| WebRtcError("command lane closed"))?;
                    self.lane.unacknowledged -= 1;
                    peer::send(&channels.commands, &ack).await?;
                }
                frame = peer::receive(&channels.session, peer::RELIABLE_LIMIT) => {
                    self.require_authorization()?;
                    self.start_control(&frame?)?;
                }
                handled = self.controls.join_next(), if !self.controls.is_empty() => {
                    let handled = handled
                        .ok_or(WebRtcError("control missing"))?
                        .map_err(|_| WebRtcError("control task failed"))??;
                    let response = match handled {
                        Ok(payload) => crate::encode_control_response(true, &payload),
                        Err(_) => crate::encode_control_response(false, &[]),
                    }
                    .map_err(|_| WebRtcError("invalid control response"))?;
                    peer::send(&channels.session, &response).await?;
                }
                publication = connection::next_publication(
                    &mut snapshots,
                    self.state.measurements.as_ref(),
                ) => {
                    let publication = publication.ok_or(WebRtcError("snapshot source stopped"))?;
                    self.send_snapshot(&publication).await?;
                }
                _ = authorization_poll.tick() => {}
                _ = shutdown.recv() => return Ok(()),
                _ = peer.closed.changed() => return Ok(()),
                _ = peer.channels.recv() => {
                    return Err(WebRtcError("extra data channel refused"));
                }
                _ = self.lane_task.join_next() => {
                    return Err(WebRtcError("command lane stopped"));
                }
                response = self.content_tasks.join_next(), if !self.content_tasks.is_empty() => {
                    let response = response
                        .ok_or(WebRtcError("content task missing"))?
                        .map_err(|_| WebRtcError("content task failed"))??;
                    self.send_content(&response).await?;
                }
                request = receive_content(channels) => self.start_content(request?)?,
            }
        }
    }

    fn require_authorization(&self) -> Result<()> {
        if (self.authorize)() {
            Ok(())
        } else {
            Err(REVOKED)
        }
    }

    async fn submit_datagram(&self, frame: &[u8]) -> Result<()> {
        let command = crate::decode_command(frame).map_err(|_| WebRtcError("invalid command"))?;
        let mut runtime = self.state.lock_runtime().await;
        self.require_authorization()?;
        let outcome = runtime.submit_command(
            self.lease.player_id,
            self.lease.connection_epoch,
            command.sequence,
            &command.payload,
        );
        drop(runtime);
        let Some(payload) = connection::datagram_rejection(outcome)
            .map_err(|_| WebRtcError("authoritative command refused"))?
        else {
            return Ok(());
        };
        let rejection = crate::encode_command_rejection(command.sequence, &payload)
            .map_err(|_| WebRtcError("invalid rejection"))?;
        peer::send(&self.channels.session, &rejection).await
    }

    fn start_control(&mut self, frame: &[u8]) -> Result<()> {
        let request = crate::decode_control_request(frame)
            .map_err(|_| WebRtcError("invalid reliable control"))?;
        // GSCT has no request id: this ordered channel carries one exchange at a time.
        if !self.controls.is_empty() {
            return Err(WebRtcError("control concurrency exceeded"));
        }
        let dispatch = self.state.control_dispatch(self.lease);
        self.controls.spawn(async move {
            timeout(CONTROL_EXCHANGE_TIMEOUT, dispatch.handle(request.payload))
                .await
                .map_err(|_| WebRtcError("control timed out"))?
                .map_err(|_| WebRtcError("control dispatch failed"))
        });
        Ok(())
    }

    async fn send_snapshot(&mut self, publication: &SnapshotPublication) -> Result<()> {
        const FENCED: WebRtcError = WebRtcError("snapshot fencing refused");
        let measurements = self.state.measurements.as_ref();
        let runtime = self.state.lock_runtime().await;
        self.require_authorization()?;
        if !publication.includes(self.lease.player_id) {
            return runtime
                .validate_connection(self.lease.player_id, self.lease.connection_epoch)
                .map_err(|_| FENCED);
        }
        let frame = connection::snapshot_for_connection(&runtime, self.lease, publication)
            .map_err(|_| FENCED)?;
        let Some(tick) = self
            .sent
            .newer(&frame)
            .map_err(|_| WebRtcError("invalid snapshot"))?
        else {
            return Ok(());
        };
        let datagrams =
            RuntimeMeasurements::time_cpu(measurements, RuntimeTiming::SnapshotEncoding, || {
                if frame.len() <= peer::DATAGRAM_BUDGET {
                    Ok(vec![frame.into_owned()])
                } else {
                    crate::encode_snapshot_fragments(&frame, peer::DATAGRAM_BUDGET)
                        .map_err(|_| WebRtcError("snapshot exceeds fragment bound"))
                }
            })?;
        // The nonblocking SCTP enqueue and epoch validation share the lock,
        // so a replacement cannot race a stale projection into publication.
        let _enqueue = measurements.map(|one| one.span(RuntimeTiming::TransportEnqueue));
        for datagram in datagrams {
            if peer::try_send(&self.channels.realtime, &datagram)
                .await
                .is_err()
            {
                if let Some(measurements) = measurements {
                    measurements.increment(RuntimeCounter::DroppedSnapshotEnqueues, 1);
                }
                break;
            }
        }
        self.sent.record(tick);
        Ok(())
    }

    fn start_content(&mut self, request: Vec<u8>) -> Result<()> {
        if !self.content_tasks.is_empty() {
            return Err(WebRtcError("content concurrency exceeded"));
        }
        let binding = self
            .content
            .as_ref()
            .ok_or(WebRtcError("content unavailable"))?;
        self.content_tasks.spawn(Arc::clone(binding).answer(
            Arc::clone(&self.state.runtime),
            self.lease,
            Arc::clone(self.authorize),
            request,
        ));
        Ok(())
    }

    async fn send_content(&self, response: &[u8]) -> Result<()> {
        let runtime = self.state.lock_runtime().await;
        super::content::require_access(&runtime, self.lease, self.authorize)?;
        // Only nonblocking provider enqueue shares this lock, never content I/O.
        let channel = self
            .channels
            .content
            .as_ref()
            .ok_or(WebRtcError("content unavailable"))?;
        peer::try_send(channel, response).await
    }
}

/// The next content request; waits forever on a peer without the content channel.
async fn receive_content(channels: &Channels) -> Result<Vec<u8>> {
    match &channels.content {
        Some(channel) => peer::receive(channel, super::MAX_CONTENT_BYTES).await,
        None => std::future::pending().await,
    }
}

impl LanePipe {
    /// Hands one lane message to the interpreter: the header first, then commands.
    async fn forward(&mut self, frame: &[u8]) -> Result<()> {
        let bytes = if self.header_sent {
            crate::decode_command(frame).map_err(|_| WebRtcError("invalid reliable command"))?;
            frame
        } else {
            crate::decode_command_lane_header(frame)
                .map_err(|_| WebRtcError("invalid command lane header"))?;
            // The interpreter starts after the bytes that classify a WebTransport stream.
            &frame[STREAM_CLASS_BYTES..]
        };
        self.commands
            .write_all(bytes)
            .await
            .map_err(|_| WebRtcError("command lane closed"))?;
        if self.header_sent {
            self.unacknowledged += 1;
        }
        self.header_sent = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MatchRuntime;
    use tokio::sync::{Mutex, Semaphore};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_reliable_commands_are_all_acknowledged_without_stalling_the_peer() {
        const COMMANDS: usize = 6_000;
        timeout(Duration::from_secs(30), async {
            let mut client = Peer::new(Vec::new(), false, "127.0.0.1").await.unwrap();
            let client_channels = client.create_channels().await.unwrap();
            let offer = client.local_description(true).await.unwrap();
            let mut server = Peer::new(Vec::new(), false, "127.0.0.1").await.unwrap();
            server.pc.set_remote_description(offer).await.unwrap();
            let server_channels = server.create_channels().await.unwrap();
            let answer = server.local_description(false).await.unwrap();
            client.pc.set_remote_description(answer).await.unwrap();

            let runtime = Arc::new(Mutex::new(MatchRuntime::new(
                crate::tests::checkpoint_tests::CounterSimulation::default(),
                400,
            )));
            let (snapshots, _) = broadcast::channel(1);
            let (shutdown, _) = broadcast::channel(1);
            let state = ConnectionState {
                runtime: Arc::clone(&runtime),
                measurements: None,
                control: Arc::new(crate::RejectControlService),
                control_handlers: Arc::new(Semaphore::new(1)),
                snapshots,
                shutdown: shutdown.clone(),
                admission_gate: None,
            };
            let mut tasks = JoinSet::new();
            tasks.spawn(serve_peer(
                server,
                server_channels,
                [42; 32],
                state,
                None,
                || true,
            ));
            peer::opened(&client_channels.session).await.unwrap();
            peer::opened(&client_channels.commands).await.unwrap();
            peer::receive(&client_channels.session, 5).await.unwrap();
            peer::send(&client_channels.session, &[42; 32])
                .await
                .unwrap();
            peer::receive(&client_channels.session, crate::WELCOME_BYTES)
                .await
                .unwrap();
            peer::send(
                &client_channels.commands,
                &crate::encode_command_lane_header(),
            )
            .await
            .unwrap();
            let command = crate::encode_command(1, &[3]).unwrap();
            peer::send(&client_channels.commands, &command)
                .await
                .unwrap();
            peer::receive(&client_channels.commands, crate::RELIABLE_COMMAND_ACK_BYTES)
                .await
                .unwrap();

            // A busy runtime lets commands queue up; the repeats are then duplicates.
            let busy = runtime.lock().await;
            let duplicate = crate::encode_command(1, &[]).unwrap();
            let commands = Arc::clone(&client_channels.commands);
            let mut sending = JoinSet::new();
            sending.spawn(async move {
                for _ in 0..COMMANDS {
                    peer::send(&commands, &duplicate).await.unwrap();
                }
            });
            tokio::time::sleep(Duration::from_millis(500)).await;
            drop(busy);
            for received in 0..COMMANDS {
                let ack = timeout(
                    Duration::from_secs(5),
                    peer::receive(&client_channels.commands, crate::RELIABLE_COMMAND_ACK_BYTES),
                )
                .await
                .unwrap_or_else(|_| panic!("the peer stalled after {received} acks"))
                .unwrap();
                assert_eq!(
                    crate::decode_reliable_command_ack(&ack).unwrap(),
                    crate::ReliableCommandAck {
                        sequence: 1,
                        outcome: crate::ReliableCommandOutcome::Duplicate,
                    }
                );
            }
            sending.join_next().await.unwrap().unwrap();
            shutdown.send(()).unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
            assert_eq!(runtime.lock().await.active_count(), 0);
            client.pc.close().await.unwrap();
        })
        .await
        .expect("bounded reliable command burst");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ready_channel_never_admits_a_wrong_ticket_or_revoked_participant() {
        timeout(Duration::from_secs(10), async {
            for (valid_ticket, authorized) in [(false, true), (true, false)] {
                let mut client = Peer::new(Vec::new(), false, "127.0.0.1").await.unwrap();
                let client_channels = client.create_channels().await.unwrap();
                let offer = client.local_description(true).await.unwrap();
                let mut server = Peer::new(Vec::new(), false, "127.0.0.1").await.unwrap();
                server.pc.set_remote_description(offer).await.unwrap();
                let server_channels = server.create_channels().await.unwrap();
                let answer = server.local_description(false).await.unwrap();
                client.pc.set_remote_description(answer).await.unwrap();

                let runtime = Arc::new(Mutex::new(MatchRuntime::new(
                    crate::DemoSimulation::default(),
                    400,
                )));
                let (snapshots, _) = broadcast::channel(1);
                let (shutdown, _) = broadcast::channel(1);
                let state = ConnectionState {
                    runtime: Arc::clone(&runtime),
                    measurements: None,
                    control: Arc::new(crate::RejectControlService),
                    control_handlers: Arc::new(Semaphore::new(
                        connection::MAX_CONCURRENT_CONTROL_HANDLERS,
                    )),
                    snapshots,
                    shutdown,
                    admission_gate: None,
                };
                let mut tasks = JoinSet::new();
                tasks.spawn(serve_peer(
                    server,
                    server_channels,
                    [42; 32],
                    state,
                    None,
                    move || authorized,
                ));
                peer::opened(&client_channels.session).await.unwrap();
                assert_eq!(
                    peer::receive(&client_channels.session, 5).await.unwrap(),
                    crate::webrtc_transport::ADMISSION_READY
                );
                assert_eq!(runtime.lock().await.slot_count(), 0);
                peer::send(
                    &client_channels.session,
                    &[if valid_ticket { 42 } else { 43 }; 32],
                )
                .await
                .unwrap();
                let failure = tasks.join_next().await.unwrap().unwrap().unwrap_err();
                assert_eq!(
                    failure,
                    WebRtcError(if valid_ticket {
                        "game admission revoked"
                    } else {
                        "invalid admission ticket"
                    })
                );
                let runtime = runtime.lock().await;
                assert_eq!(runtime.active_count(), 0);
                assert_eq!(runtime.slot_count(), 0);
                drop(runtime);
                client.pc.close().await.unwrap();
            }
        })
        .await
        .expect("bounded native admission probe");
    }
}
