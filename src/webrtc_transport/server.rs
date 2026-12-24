//! Hosts one match over WebRTC: guest approval and signaling through the setup lobby, one task
//! per admitted peer (see `session`).

use super::content::{ContentBinding, MAX_CONCURRENT_CONTENT_REQUESTS};
use super::peer::{Channels, NEGOTIATE_TIMEOUT, Peer};
use super::session::serve_peer;
use super::{Lobby, Result, SIGNAL_ADAPTER, TICKET_BYTES, WebRtcError};
use crate::connection::{self, ConnectionState};
use crate::{
    ControlContext, ControlService, ControlServiceError, GameSimulation, LiveMatchHost, MatchId,
    MatchRuntime,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore, broadcast};
use tokio::task::JoinSet;
use tokio::time::timeout;
use webrtc::peer_connection::{PeerConnection, RTCIceServer, RTCSessionDescription};

/// Guests waiting for the game's approval, one request per participant.
const MAX_PENDING_APPROVALS: usize = 32;
const APPROVAL_TIMEOUT: Duration = Duration::from_secs(60);
/// Guests connected at a time.
const MAX_CONNECTED_GUESTS: usize = 16;
/// Peer tasks, which include replaced connections that are still closing.
const MAX_PEER_TASKS: usize = 32;
const LOBBY_HEARTBEAT: Duration = Duration::from_secs(20);
/// How soon an attached host notices that its managed owner stopped serving or drains.
const MANAGED_HOST_POLL: Duration = Duration::from_millis(100);
/// How long each peer may take to release its lease and close when hosting ends.
const PEER_CLOSE_GRACE: Duration = Duration::from_secs(6);

/// Native bind address and diagnostic ICE policy. Normal hosts use direct-first ICE.
#[derive(Clone, Debug)]
pub struct WebRtcHostConfig {
    pub bind_ip: String,
    pub relay_only: bool,
}

/// Game-owned control receives the authenticated signaling participant, never a capability.
/// The ordinary dispatch path still validates the connection epoch before invocation.
pub trait WebRtcControlService: Send + Sync + 'static {
    fn handle(
        &self,
        participant_id: &str,
        match_id: &MatchId,
        context: ControlContext,
        payload: &[u8],
    ) -> std::result::Result<Vec<u8>, ControlServiceError>;
}

struct ParticipantControl {
    service: Arc<dyn WebRtcControlService>,
    participant_id: String,
    match_id: MatchId,
}
impl ControlService for ParticipantControl {
    fn handle(
        &self,
        context: ControlContext,
        payload: &[u8],
    ) -> std::result::Result<Vec<u8>, ControlServiceError> {
        self.service
            .handle(&self.participant_id, &self.match_id, context, payload)
    }
}

struct ManagedAttachment<S> {
    host: LiveMatchHost<S>,
    stopped: broadcast::Receiver<()>,
    control: Arc<dyn WebRtcControlService>,
}

/// One authoritative match and one setup lobby. Games retain their runtime/storage.
pub struct WebRtcHost<S> {
    lobby: Lobby,
    match_id: MatchId,
    state: ConnectionState<S>,
    config: WebRtcHostConfig,
    managed: Option<ManagedAttachment<S>>,
    content: Option<Arc<dyn super::WebRtcContentService>>,
    content_permits: Arc<Semaphore>,
}

impl<S: GameSimulation> WebRtcHost<S> {
    pub fn new(
        lobby: Lobby,
        match_id: MatchId,
        runtime: Arc<Mutex<MatchRuntime<S>>>,
        control: Arc<dyn ControlService>,
        config: WebRtcHostConfig,
    ) -> Result<Self> {
        if lobby.participant_id() != lobby.host_participant_id() {
            return Err(WebRtcError("native host must create its lobby"));
        }
        let (snapshots, _) = broadcast::channel(connection::SNAPSHOT_CHANNEL_DEPTH);
        let (shutdown, _) = broadcast::channel(1);
        let state = ConnectionState {
            runtime,
            measurements: None,
            control,
            control_handlers: Arc::new(Semaphore::new(connection::MAX_CONCURRENT_CONTROL_HANDLERS)),
            snapshots,
            shutdown,
            admission_gate: None,
        };
        Ok(Self {
            lobby,
            match_id,
            state,
            config,
            managed: None,
            content: None,
            content_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_CONTENT_REQUESTS)),
        })
    }

    /// Attaches to an already serving managed match. Its existing owner retains
    /// ticking, persistence, recovery and shutdown. Stopping this sidecar closes
    /// only its peers; it never drains or freezes the shared runtime.
    pub fn attach(
        lobby: Lobby,
        host: LiveMatchHost<S>,
        match_id: MatchId,
        control: Arc<dyn WebRtcControlService>,
        config: WebRtcHostConfig,
    ) -> Result<Self> {
        let (state, stopped) = managed_state(&host, &match_id)?;
        if lobby.participant_id() != lobby.host_participant_id() {
            return Err(WebRtcError("native host must create its lobby"));
        }
        Ok(Self {
            lobby,
            match_id,
            state,
            config,
            content: None,
            content_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_CONTENT_REQUESTS)),
            managed: Some(ManagedAttachment {
                host,
                stopped,
                control,
            }),
        })
    }

    /// Enables opaque bounded requests on an optional channel of the admitted peer.
    pub fn with_content_service(mut self, service: Arc<dyn super::WebRtcContentService>) -> Self {
        self.content = Some(service);
        self
    }

    pub fn lobby_id(&self) -> &str {
        self.lobby.lobby_id()
    }

    /// The game authorizes an authenticated lobby participant before any ticket or
    /// peer connection is created. An invite alone never admits a game session.
    /// Keep this future alive for the host lifetime; resolve `shutdown` to stop.
    pub async fn run(
        self,
        authorize: impl Fn(&str) -> bool + Send + Sync + 'static,
        shutdown: impl Future<Output = ()>,
    ) -> Result<()> {
        let authorize = Arc::new(authorize);
        let approval = Arc::clone(&authorize);
        self.run_with_authorization(
            move |participant, _authorization| {
                let approved = approval(&participant);
                async move { approved }
            },
            move |participant| authorize(participant),
            shutdown,
        )
        .await
    }

    /// Approval has a 60-second bound and runs without blocking signaling or
    /// heartbeat. Revalidation must be cheap and current; it runs before ticket
    /// creation and again under the runtime lock immediately before admission.
    pub async fn run_with_authorization<F, A>(
        mut self,
        authorize: impl Fn(String, Vec<u8>) -> F + Send + Sync + 'static,
        revalidate: A,
        shutdown: impl Future<Output = ()>,
    ) -> Result<()>
    where
        F: Future<Output = bool> + Send + 'static,
        A: Fn(&str) -> bool + Send + Sync + 'static,
    {
        let tick_hz = {
            let runtime = self.state.runtime.lock().await;
            self.state.measurements = runtime.measurements().cloned();
            runtime.tick_hz()
        };
        if tick_hz == 0 {
            return Err(WebRtcError("invalid tick frequency"));
        }
        let _ticks = self
            .managed
            .is_none()
            .then(|| crate::transport::spawn_tick_loop(self.state.clone(), tick_hz));
        let authorize = Arc::new(authorize);
        let revalidate = Arc::new(revalidate);
        let mut approvals: JoinSet<(String, Value, bool)> = JoinSet::new();
        let mut pending = BTreeSet::new();
        let mut managed_poll = tokio::time::interval(MANAGED_HOST_POLL);
        let mut peers = JoinSet::new();
        let mut participants: BTreeMap<String, Arc<dyn PeerConnection>> = BTreeMap::new();
        tokio::pin!(shutdown);
        let mut heartbeat = tokio::time::interval(LOBBY_HEARTBEAT);
        heartbeat.tick().await;
        let result = loop {
            let (event, approved) = tokio::select! {
                _ = &mut shutdown => break Ok(()),
                _ = managed_match_stopped(&mut self.managed) => break Ok(()),
                _ = managed_poll.tick(), if self.managed.is_some() => {
                    if let Some(managed) = &self.managed
                        && (!managed.host.is_serving() || managed.host.is_draining().await)
                    {
                        break Ok(());
                    }
                    continue;
                }
                _ = heartbeat.tick() => match self.lobby.heartbeat().await {
                    Ok(()) => continue,
                    Err(error) => break Err(error),
                },
                event = self.lobby.receive() => match event {
                    Ok(event) => (event, false),
                    Err(error) => break Err(error),
                },
                decided = approvals.join_next(), if !approvals.is_empty() => match decided {
                    Some(Ok((participant, event, approved))) => {
                        pending.remove(&participant);
                        if !approved {
                            continue;
                        }
                        (event, true)
                    }
                    _ => continue,
                },
                ended = peers.join_next(), if !peers.is_empty() => {
                    if let Some(Ok((participant, connection))) = ended
                        && participants
                            .get(&participant)
                            .is_some_and(|current| Arc::ptr_eq(current, &connection))
                    {
                        participants.remove(&participant);
                    }
                    continue;
                }
            };
            match event["type"].as_str() {
                Some("signal") => {
                    let Some(from) = event["from"].as_str() else {
                        continue;
                    };
                    let payload = &event["payload"];
                    if payload["adapter"] != SIGNAL_ADAPTER
                        || payload["matchId"] != self.match_id.as_str()
                        || payload["kind"] != "offer"
                    {
                        continue;
                    }
                    if !approved {
                        let Some(authorization) = offered_authorization(payload) else {
                            continue;
                        };
                        if approvals.len() >= MAX_PENDING_APPROVALS
                            || !pending.insert(from.to_owned())
                        {
                            continue;
                        }
                        let participant = from.to_owned();
                        let authorize = Arc::clone(&authorize);
                        approvals.spawn(async move {
                            let approval =
                                async { authorize(participant.clone(), authorization).await };
                            let approved =
                                timeout(APPROVAL_TIMEOUT, approval).await.unwrap_or(false);
                            (participant, event, approved)
                        });
                        continue;
                    }
                    if !revalidate(from) || peers.len() >= MAX_PEER_TASKS {
                        continue;
                    }
                    if let Some(previous) = participants.remove(from) {
                        previous.close().await?;
                    }
                    if participants.len() >= MAX_CONNECTED_GUESTS {
                        continue;
                    }
                    let Ok(offer) = serde_json::from_value(payload["description"].clone()) else {
                        continue;
                    };
                    let servers = match self.lobby.turn_servers().await {
                        Ok(servers) => servers,
                        Err(error) => break Err(error),
                    };
                    let content_enabled = self.content.is_some() && payload["contentVersion"] == 1;
                    let answer = self.answer_offer(from, offer, servers, content_enabled);
                    let (peer, channels, ticket) = match timeout(NEGOTIATE_TIMEOUT, answer).await {
                        Ok(Ok(negotiated)) => negotiated,
                        Ok(Err(error)) => {
                            eprintln!("WebRTC negotiation failed: {error}");
                            continue;
                        }
                        Err(_) => {
                            eprintln!("WebRTC host negotiation timed out");
                            continue;
                        }
                    };
                    let participant = from.to_owned();
                    let connection = Arc::clone(&peer.pc);
                    participants.insert(participant.clone(), Arc::clone(&connection));
                    let state = self.guest_state(&participant);
                    let content = content_enabled
                        .then(|| self.guest_content(&participant))
                        .flatten();
                    let revalidate = Arc::clone(&revalidate);
                    let managed_host = self.managed.as_ref().map(|managed| managed.host.clone());
                    peers.spawn(async move {
                        let guest = participant.clone();
                        let authorized = move || {
                            revalidate(&guest)
                                && managed_host.as_ref().is_none_or(LiveMatchHost::is_serving)
                        };
                        let served =
                            serve_peer(peer, channels, ticket, state, content, authorized).await;
                        if let Err(error) = served {
                            eprintln!("WebRTC peer ended: {error}");
                        }
                        (participant, connection)
                    });
                }
                Some("participant-disconnected") => {
                    if let Some(id) = event["participantId"].as_str()
                        && let Some(connection) = participants.remove(id)
                    {
                        connection.close().await?;
                    }
                }
                // A peer can leave while its answer is gathering. Refusing
                // that one targeted signal must not stop the whole match.
                Some("error") => eprintln!("setup service refused a signaling operation"),
                _ => {}
            }
        };
        if self.managed.is_none() {
            self.state.runtime.lock().await.begin_drain();
        }
        let _ = self.state.shutdown.send(());
        // Gracefully release leases and peer connections before dropping their owners.
        while !peers.is_empty() {
            if timeout(PEER_CLOSE_GRACE, peers.join_next()).await.is_err() {
                break;
            }
        }
        if self.managed.is_none() {
            self.state.runtime.lock().await.freeze_for_recovery();
        }
        result
    }

    /// Answers one approved offer. The answer carries a fresh ticket the guest must return
    /// before it is admitted.
    async fn answer_offer(
        &mut self,
        participant: &str,
        offer: RTCSessionDescription,
        servers: Vec<RTCIceServer>,
        content_enabled: bool,
    ) -> Result<(Peer, Channels, [u8; TICKET_BYTES])> {
        let mut peer = Peer::new(servers, self.config.relay_only, &self.config.bind_ip).await?;
        peer.pc.set_remote_description(offer).await?;
        let mut channels = peer.create_channels().await?;
        if content_enabled {
            channels.content = Some(peer.create_content_channel().await?);
        }
        let answer = peer.local_description(false).await?;
        let mut ticket = [0_u8; TICKET_BYTES];
        SystemRandom::new()
            .fill(&mut ticket)
            .map_err(|_| WebRtcError("ticket randomness unavailable"))?;
        // WSS targets the authenticated participant; this ticket is single-use,
        // match/lobby/DTLS-offer scoped and expires with the negotiation deadline.
        let payload = json!({
            "adapter": SIGNAL_ADAPTER,
            "kind": "answer",
            "matchId": self.match_id.as_str(),
            "description": answer,
            "ticket": ticket,
            "contentVersion": content_enabled.then_some(1),
        });
        self.lobby.signal(participant, payload).await?;
        Ok((peer, channels, ticket))
    }

    /// The match as one guest's connection sees it: a managed match's control service learns
    /// which participant asks.
    fn guest_state(&self, participant: &str) -> ConnectionState<S> {
        let mut state = self.state.clone();
        if let Some(managed) = &self.managed {
            state.control = Arc::new(ParticipantControl {
                service: Arc::clone(&managed.control),
                participant_id: participant.to_owned(),
                match_id: self.match_id.clone(),
            });
        }
        state
    }

    fn guest_content(&self, participant: &str) -> Option<ContentBinding> {
        let service = self.content.as_ref()?;
        Some(ContentBinding {
            service: Arc::clone(service),
            participant: participant.to_owned(),
            match_id: self.match_id.clone(),
            permits: Arc::clone(&self.content_permits),
        })
    }
}

/// Resolves when an attached match is retired or its host stops; never for a standalone host.
async fn managed_match_stopped<S>(managed: &mut Option<ManagedAttachment<S>>) {
    match managed {
        Some(managed) => {
            let _ = managed.stopped.recv().await;
        }
        None => std::future::pending().await,
    }
}

/// The game-owned proof in an offer, empty if it carries none; `None` refuses the offer.
fn offered_authorization(payload: &Value) -> Option<Vec<u8>> {
    let Some(proof) = payload.get("authorization") else {
        return Some(Vec::new());
    };
    serde_json::from_value::<Vec<u8>>(proof.clone())
        .ok()
        .filter(|proof| proof.len() <= super::MAX_AUTHORIZATION_BYTES)
}

fn managed_state<S: GameSimulation>(
    host: &LiveMatchHost<S>,
    id: &MatchId,
) -> Result<(ConnectionState<S>, broadcast::Receiver<()>)> {
    if !host.is_serving() {
        return Err(WebRtcError("managed host is not serving"));
    }
    let hosted = host.get(id).ok_or(WebRtcError("unknown managed match"))?;
    let stopped = hosted.shutdown.subscribe();
    let (shutdown, _) = broadcast::channel(1);
    Ok((
        ConnectionState {
            runtime: Arc::clone(&hosted.runtime),
            measurements: hosted.measurements.clone(),
            snapshots: hosted.snapshots.clone(),
            shutdown,
            control: Arc::new(crate::RejectControlService),
            control_handlers: Arc::new(Semaphore::new(connection::MAX_CONCURRENT_CONTROL_HANDLERS)),
            admission_gate: Some(host.admission_gate()),
        },
        stopped,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct EchoContent;

    impl crate::webrtc_transport::WebRtcContentService for EchoContent {
        fn handle<'a>(
            &'a self,
            _: &'a str,
            _: &'a MatchId,
            _: ControlContext,
            request: &'a [u8],
        ) -> crate::webrtc_transport::WebRtcContentFuture<'a> {
            Box::pin(async move { Ok(request.to_vec()) })
        }
    }

    impl WebRtcControlService for EchoContent {
        fn handle(
            &self,
            _: &str,
            _: &MatchId,
            _: ControlContext,
            payload: &[u8],
        ) -> std::result::Result<Vec<u8>, ControlServiceError> {
            Ok(payload.to_vec())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn saturated_content_refuses_without_disconnect_and_recovers() {
        timeout(Duration::from_secs(10), async {
            let id = MatchId::new("saturated").unwrap();
            let mut matches = crate::MatchHost::new(1).unwrap();
            matches
                .insert(
                    id.clone(),
                    MatchRuntime::new(crate::DemoSimulation::default(), 400),
                )
                .unwrap();
            let host = LiveMatchHost::new(matches);
            host.claim().unwrap();
            host.start().await;
            let (lobby, guest, _signaling) =
                crate::webrtc_transport::setup::test_support::lobbies().await;
            let adapter = WebRtcHost::attach(
                lobby,
                host.clone(),
                id.clone(),
                Arc::new(EchoContent),
                WebRtcHostConfig {
                    bind_ip: "127.0.0.1".to_owned(),
                    relay_only: false,
                },
            )
            .unwrap()
            .with_content_service(Arc::new(EchoContent));
            // Exhaust the actual shared handler pool without extra peers or jobs.
            let pool = Arc::clone(&adapter.content_permits);
            let saturated = pool.acquire_many(4).await.unwrap();
            let (stop, shutdown) = tokio::sync::oneshot::channel();
            let mut tasks = JoinSet::new();
            tasks.spawn(adapter.run(|_| true, async {
                let _ = shutdown.await;
            }));
            let mut client =
                crate::webrtc_transport::WebRtcClient::connect_with_content_authorization(
                    guest,
                    id,
                    "127.0.0.1",
                    false,
                    Vec::new(),
                )
                .await
                .unwrap();
            let content = client.content_client().unwrap();
            assert_eq!(
                content.request(b"full").await,
                Err(crate::webrtc_transport::WebRtcContentError::Refused)
            );
            assert_eq!(
                client.control(b"still connected").await.unwrap().payload,
                b"still connected"
            );
            assert!(client.snapshot().await.unwrap().tick > 0);
            drop(saturated);
            assert_eq!(
                content.request(b"capacity restored").await.unwrap(),
                b"capacity restored"
            );
            client.close().await.unwrap();
            stop.send(()).unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
            host.stop().await;
        })
        .await
        .expect("bounded content saturation probe");
    }
}
