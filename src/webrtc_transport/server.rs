//! Hosts one match over WebRTC: guest approval and signaling through the setup lobby, one task
//! per offer being answered and one per admitted peer (see `session`).

use super::content::{ContentBinding, MAX_CONCURRENT_CONTENT_REQUESTS};
use super::peer::{Channels, NEGOTIATE_TIMEOUT, Peer};
use super::session::serve_peer;
use super::setup::TurnSource;
use super::{Lobby, Result, SIGNAL_ADAPTER, TICKET_BYTES, WebRtcError};
use crate::connection::{self, ConnectionState};
use crate::{
    ControlContext, ControlService, ControlServiceError, GameSimulation, LiveMatchHost, MatchId,
    MatchRuntime,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore, broadcast};
use tokio::task::{self, AbortHandle, JoinError, JoinSet};
use tokio::time::timeout;
use webrtc::peer_connection::{PeerConnection, RTCSessionDescription};

/// Guests waiting for the game's approval, one request per participant.
const MAX_PENDING_APPROVALS: usize = 32;
const APPROVAL_TIMEOUT: Duration = Duration::from_secs(60);
/// Guests connected or being answered at a time.
const MAX_CONNECTED_GUESTS: usize = 16;
/// Peer tasks, which include replaced connections that are still closing, and the offers
/// being answered, which become peer tasks.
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

/// One connected guest and the task that serves it.
struct Guest {
    connection: Arc<dyn PeerConnection>,
    task: task::Id,
}
impl Guest {
    /// A connection that fails to close is already gone; the match goes on for everyone else.
    async fn close(self) {
        if let Err(error) = self.connection.close().await {
            eprintln!("WebRTC connection did not close cleanly: {error}");
        }
    }
}

/// An answered offer: the peer to serve once the host loop has sent `answer` to its guest.
struct Negotiated {
    peer: Peer,
    channels: Channels,
    ticket: [u8; TICKET_BYTES],
    answer: Value,
    content_enabled: bool,
}

/// A finished negotiation task: its participant and what came of the offer.
type Answered = (String, Result<Negotiated>);

/// Offers being answered, at most one per participant. They run off the host loop, so a slow
/// one holds up nobody else and a failed one costs only its own guest the join.
#[derive(Default)]
struct Negotiations {
    tasks: JoinSet<Answered>,
    current: BTreeMap<String, AbortHandle>,
}

impl Negotiations {
    fn len(&self) -> usize {
        self.current.len()
    }

    fn start(
        &mut self,
        participant: &str,
        negotiation: impl Future<Output = Result<Negotiated>> + Send + 'static,
    ) {
        self.cancel(participant);
        let guest = participant.to_owned();
        let task = self.tasks.spawn(async move { (guest, negotiation.await) });
        self.current.insert(participant.to_owned(), task);
    }

    fn cancel(&mut self, participant: &str) {
        if let Some(task) = self.current.remove(participant) {
            task.abort();
        }
    }

    /// The answered offer of a finished task, unless it failed or was cancelled.
    fn finished(
        &mut self,
        joined: Option<std::result::Result<(task::Id, Answered), JoinError>>,
    ) -> Option<(String, Negotiated)> {
        match joined? {
            Ok((task, (participant, outcome))) => {
                // A cancelled negotiation can finish before its abort takes effect.
                if self.current.get(&participant).map(AbortHandle::id) != Some(task) {
                    return None;
                }
                self.current.remove(&participant);
                match outcome {
                    Ok(negotiated) => Some((participant, negotiated)),
                    Err(error) => {
                        eprintln!("WebRTC negotiation failed: {error}");
                        None
                    }
                }
            }
            // Cancelled, or it panicked: the guest may offer again.
            Err(error) => {
                self.current.retain(|_, task| task.id() != error.id());
                None
            }
        }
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
    ///
    /// Each approved offer is answered in a task of its own, so a guest whose relay
    /// credentials or negotiation fail or hang loses only its own join. A participant's
    /// newer offer ends its older one that is still being answered.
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
        let (tick_hz, max_players) = {
            let runtime = self.state.runtime.lock().await;
            self.state.measurements = runtime.measurements().cloned();
            (runtime.tick_hz(), runtime.max_players())
        };
        if tick_hz == 0 {
            return Err(WebRtcError("invalid tick frequency"));
        }
        // The welcome carries the capacity in 16 bits, so every join would fail and keep its slot.
        if max_players > usize::from(u16::MAX) {
            return Err(WebRtcError("player capacity exceeds the welcome limit"));
        }
        let _ticks = self
            .managed
            .is_none()
            .then(|| crate::tick::spawn_tick_loop(self.state.clone(), tick_hz));
        let authorize = Arc::new(authorize);
        let revalidate = Arc::new(revalidate);
        let mut approvals: JoinSet<(String, Value, bool)> = JoinSet::new();
        let mut pending: BTreeMap<String, task::Id> = BTreeMap::new();
        let mut managed_poll = tokio::time::interval(MANAGED_HOST_POLL);
        let mut peers = JoinSet::new();
        let mut participants: BTreeMap<String, Guest> = BTreeMap::new();
        let mut negotiations = Negotiations::default();
        let turn = Arc::new(self.lobby.turn_source());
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
                    // The game's approval panicked: the guest may ask again.
                    Some(Err(error)) => {
                        pending.retain(|_, task| *task != error.id());
                        continue;
                    }
                    None => continue,
                },
                joined = negotiations.tasks.join_next_with_id(), if !negotiations.tasks.is_empty() => {
                    if let Some((participant, negotiated)) = negotiations.finished(joined)
                        && let Some(guest) = self.serve_negotiated(&participant, negotiated, &revalidate, &mut peers).await
                    {
                        participants.insert(participant, guest);
                    }
                    continue;
                }
                ended = peers.join_next_with_id(), if !peers.is_empty() => {
                    let task = match ended {
                        Some(Ok((task, ()))) => task,
                        Some(Err(error)) => error.id(),
                        None => continue,
                    };
                    participants.retain(|_, guest| guest.task != task);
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
                        // Signaling has no offer id: the guest would take the answer to its
                        // older offer for the answer to this one.
                        negotiations.cancel(from);
                        let Some(authorization) = offered_authorization(payload) else {
                            continue;
                        };
                        if approvals.len() >= MAX_PENDING_APPROVALS || pending.contains_key(from) {
                            continue;
                        }
                        let participant = from.to_owned();
                        let guest = participant.clone();
                        let authorize = Arc::clone(&authorize);
                        let approval = approvals.spawn(async move {
                            let approval =
                                async { authorize(participant.clone(), authorization).await };
                            let approved =
                                timeout(APPROVAL_TIMEOUT, approval).await.unwrap_or(false);
                            (participant, event, approved)
                        });
                        pending.insert(guest, approval.id());
                        continue;
                    }
                    // Every offer being answered holds the peer task and the seat it will take.
                    if !revalidate(from) || peers.len() + negotiations.len() >= MAX_PEER_TASKS {
                        continue;
                    }
                    if let Some(previous) = participants.remove(from) {
                        previous.close().await;
                    }
                    if participants.len() + negotiations.len() >= MAX_CONNECTED_GUESTS {
                        continue;
                    }
                    let Ok(offer) = serde_json::from_value(payload["description"].clone()) else {
                        continue;
                    };
                    let content_enabled = self.content.is_some() && payload["contentVersion"] == 1;
                    let negotiation = negotiate(
                        Arc::clone(&turn),
                        self.config.clone(),
                        self.match_id.clone(),
                        offer,
                        content_enabled,
                    );
                    negotiations.start(from, negotiation);
                }
                Some("participant-disconnected") => {
                    if let Some(id) = event["participantId"].as_str() {
                        negotiations.cancel(id);
                        if let Some(guest) = participants.remove(id) {
                            guest.close().await;
                        }
                    }
                }
                // A peer can leave while its answer is gathering. Refusing
                // that one targeted signal must not stop the whole match.
                Some("error") => eprintln!("setup service refused a signaling operation"),
                _ => {}
            }
        };
        // Nobody is left to send an answer.
        negotiations.tasks.shutdown().await;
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

    /// Sends the answer of a finished negotiation to its guest and starts serving the peer.
    async fn serve_negotiated<A>(
        &mut self,
        participant: &str,
        negotiated: Negotiated,
        revalidate: &Arc<A>,
        peers: &mut JoinSet<()>,
    ) -> Option<Guest>
    where
        A: Fn(&str) -> bool + Send + Sync + 'static,
    {
        let Negotiated {
            peer,
            channels,
            ticket,
            answer,
            content_enabled,
        } = negotiated;
        // WSS targets the authenticated participant.
        if let Err(error) = self.lobby.signal(participant, answer).await {
            eprintln!("WebRTC answer was not sent: {error}");
            return None;
        }
        let connection = Arc::clone(&peer.pc);
        let state = self.guest_state(participant);
        let content = content_enabled
            .then(|| self.guest_content(participant))
            .flatten();
        let revalidate = Arc::clone(revalidate);
        let managed_host = self.managed.as_ref().map(|managed| managed.host.clone());
        let guest = participant.to_owned();
        let served = peers.spawn(async move {
            let authorized = move || {
                revalidate(&guest) && managed_host.as_ref().is_none_or(LiveMatchHost::is_serving)
            };
            let served = serve_peer(peer, channels, ticket, state, content, authorized).await;
            if let Err(error) = served {
                eprintln!("WebRTC peer ended: {error}");
            }
        });
        let task = served.id();
        Some(Guest { connection, task })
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

/// Answers one approved offer away from the host loop, which sends the answer. The answer
/// carries a fresh ticket the guest must return before it is admitted.
async fn negotiate(
    turn: Arc<TurnSource>,
    config: WebRtcHostConfig,
    match_id: MatchId,
    offer: RTCSessionDescription,
    content_enabled: bool,
) -> Result<Negotiated> {
    let servers = turn.servers().await?;
    let answer = async {
        let mut peer = Peer::new(servers, config.relay_only, &config.bind_ip).await?;
        peer.pc.set_remote_description(offer).await?;
        let mut channels = peer.create_channels().await?;
        if content_enabled {
            channels.content = Some(peer.create_content_channel().await?);
        }
        let description = peer.local_description(false).await?;
        let mut ticket = [0_u8; TICKET_BYTES];
        SystemRandom::new()
            .fill(&mut ticket)
            .map_err(|_| WebRtcError("ticket randomness unavailable"))?;
        // This ticket is single-use, match/lobby/DTLS-offer scoped and expires with the
        // admission deadline.
        let answer = json!({
            "adapter": SIGNAL_ADAPTER,
            "kind": "answer",
            "matchId": match_id.as_str(),
            "description": description,
            "ticket": ticket,
            "contentVersion": content_enabled.then_some(1),
        });
        Ok::<_, WebRtcError>(Negotiated {
            peer,
            channels,
            ticket,
            answer,
            content_enabled,
        })
    };
    timeout(NEGOTIATE_TIMEOUT, answer)
        .await
        .map_err(|_| WebRtcError("host negotiation timed out"))?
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
    use crate::webrtc_transport::setup::test_support::{self, TurnReply};
    use crate::{SimulationError, SimulationSnapshot};

    /// Far below the ten seconds after which a held credential request gives up by itself.
    const PROMPT: Duration = Duration::from_secs(5);

    struct EchoContent;

    impl ControlService for EchoContent {
        fn handle(
            &self,
            _: ControlContext,
            payload: &[u8],
        ) -> std::result::Result<Vec<u8>, ControlServiceError> {
            Ok(payload.to_vec())
        }
    }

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

    /// A match that only has a capacity.
    struct Crowd(usize);
    impl GameSimulation for Crowd {
        fn tick_hz(&self) -> u16 {
            20
        }
        fn max_players(&self) -> usize {
            self.0
        }
        fn current_tick(&self) -> u64 {
            0
        }
        fn add_player(&mut self, _: crate::PlayerId) -> std::result::Result<(), SimulationError> {
            Ok(())
        }
        fn remove_player(&mut self, _: crate::PlayerId) -> bool {
            true
        }
        fn apply_command(
            &mut self,
            _: crate::PlayerId,
            _: u32,
            _: &[u8],
        ) -> std::result::Result<(), SimulationError> {
            Ok(())
        }
        fn advance_tick(&mut self) -> std::result::Result<(), SimulationError> {
            Ok(())
        }
        fn snapshot(&self) -> std::result::Result<SimulationSnapshot, SimulationError> {
            Ok(SimulationSnapshot::new(0, Vec::new()))
        }
    }

    /// A standalone host for `simulation` and its guest's end of the signaling.
    async fn standalone<S: GameSimulation>(simulation: S) -> (WebRtcHost<S>, Lobby, JoinSet<()>) {
        let (lobby, guest, signaling) = test_support::lobbies().await;
        (standalone_host(lobby, simulation), guest, signaling)
    }

    /// A standalone host whose control echoes the request.
    fn standalone_host<S: GameSimulation>(lobby: Lobby, simulation: S) -> WebRtcHost<S> {
        WebRtcHost::new(
            lobby,
            MatchId::new("standalone").unwrap(),
            Arc::new(Mutex::new(MatchRuntime::new(simulation, 400))),
            Arc::new(EchoContent),
            WebRtcHostConfig {
                bind_ip: "127.0.0.1".to_owned(),
                relay_only: false,
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn refuses_a_match_whose_capacity_does_not_fit_the_welcome() {
        let too_many = usize::from(u16::MAX) + 1;
        let (host, _guest, _signaling) = standalone(Crowd(too_many)).await;
        assert_eq!(
            host.run(|_| true, std::future::ready(())).await,
            Err(WebRtcError("player capacity exceeds the welcome limit"))
        );
        let (host, _guest, _signaling) = standalone(Crowd(too_many - 1)).await;
        assert_eq!(host.run(|_| true, std::future::ready(())).await, Ok(()));
    }

    #[tokio::test]
    async fn a_panicking_approval_lets_the_guest_ask_again() {
        let (host, mut guest, _signaling) = standalone(crate::DemoSimulation::default()).await;
        let (asked, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(host.run_with_authorization(
            move |participant, _| {
                asked.send(participant).unwrap();
                async { panic!("the game's approval failed") }
            },
            |_| true,
            async {
                let _ = shutdown.await;
            },
        ));
        for _ in 0..2 {
            let asked = async {
                // An offer that arrives before the host noticed the panic is still ignored.
                loop {
                    let offer = json!({
                        "adapter": SIGNAL_ADAPTER,
                        "kind": "offer",
                        "matchId": "standalone",
                    });
                    guest.signal("00000001", offer).await.unwrap();
                    let wait = Duration::from_millis(100);
                    if let Ok(asked) = timeout(wait, requests.recv()).await {
                        break asked;
                    }
                }
            };
            let asked = timeout(Duration::from_secs(5), asked)
                .await
                .expect("the host asks the game about the guest");
            assert_eq!(asked.as_deref(), Some("00000002"));
        }
        stop.send(()).unwrap();
        assert_eq!(tasks.join_next().await.unwrap().unwrap(), Ok(()));
    }

    /// An approved offer whose description the host never reads in these tests: its
    /// credential request for the offer is refused or held first.
    fn offer_without_session() -> Value {
        json!({
            "adapter": SIGNAL_ADAPTER,
            "kind": "offer",
            "matchId": "standalone",
            "description": {"type": "offer", "sdp": ""},
        })
    }

    /// A standalone host that serves until the returned sender fires or is dropped.
    fn serve(lobby: Lobby) -> (tokio::sync::oneshot::Sender<()>, JoinSet<Result<()>>) {
        let host = standalone_host(lobby, crate::DemoSimulation::default());
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let mut hosting = JoinSet::new();
        hosting.spawn(host.run(|_| true, async {
            let _ = shutdown.await;
        }));
        (stop, hosting)
    }

    async fn join(guest: Lobby) -> Result<crate::webrtc_transport::WebRtcClient> {
        let id = MatchId::new("standalone").unwrap();
        crate::webrtc_transport::WebRtcClient::connect(guest, id, "127.0.0.1", false).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_credential_request_fails_only_that_guests_join() {
        let probe = async {
            let mut setup = test_support::setup(2).await;
            let mut refused = setup.guests.pop().unwrap();
            let (stop, mut hosting) = serve(setup.host);
            let mut connected = join(setup.guests.pop().unwrap()).await.unwrap();

            setup.host_turn.send(TurnReply::Refuse).unwrap();
            refused
                .signal(test_support::HOST, offer_without_session())
                .await
                .unwrap();
            setup.host_turn_applied.recv().await.unwrap();

            // The host goes on admitting guests, this one included once the service answers.
            let joined = tokio::select! {
                ended = hosting.join_next() => panic!("the host stopped serving: {ended:?}"),
                joined = join(refused) => joined.unwrap(),
            };
            assert_eq!(
                connected.control(b"still served").await.unwrap().payload,
                b"still served"
            );
            joined.close().await.unwrap();
            connected.close().await.unwrap();
            stop.send(()).unwrap();
            assert_eq!(hosting.join_next().await.unwrap().unwrap(), Ok(()));
        };
        timeout(Duration::from_secs(20), probe)
            .await
            .expect("bounded refused-credentials probe");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hanging_negotiation_holds_up_neither_another_guest_nor_shutdown() {
        let probe = async {
            let mut setup = test_support::setup(2).await;
            let mut hanging = setup.guests.pop().unwrap();
            let (stop, mut hosting) = serve(setup.host);

            setup.host_turn.send(TurnReply::Hold).unwrap();
            hanging
                .signal(test_support::HOST, offer_without_session())
                .await
                .unwrap();
            setup.host_turn_applied.recv().await.unwrap();

            let admitted = timeout(PROMPT, join(setup.guests.pop().unwrap()))
                .await
                .expect("another guest is admitted while the negotiation hangs")
                .unwrap();
            admitted.close().await.unwrap();
            stop.send(()).unwrap();
            let stopped = timeout(PROMPT, hosting.join_next())
                .await
                .expect("shutdown is observed while the negotiation hangs");
            assert_eq!(stopped.unwrap().unwrap(), Ok(()));
        };
        timeout(Duration::from_secs(20), probe)
            .await
            .expect("bounded hanging-negotiation probe");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_newer_offer_replaces_the_same_guests_negotiation_in_flight() {
        let probe = async {
            let mut setup = test_support::setup(1).await;
            let mut guest = setup.guests.pop().unwrap();
            let (stop, mut hosting) = serve(setup.host);

            setup.host_turn.send(TurnReply::Hold).unwrap();
            guest
                .signal(test_support::HOST, offer_without_session())
                .await
                .unwrap();
            setup.host_turn_applied.recv().await.unwrap();

            let client = timeout(PROMPT, join(guest))
                .await
                .expect("the newer offer is answered while the older one hangs")
                .unwrap();
            client.close().await.unwrap();
            stop.send(()).unwrap();
            assert_eq!(hosting.join_next().await.unwrap().unwrap(), Ok(()));
        };
        timeout(Duration::from_secs(20), probe)
            .await
            .expect("bounded replaced-offer probe");
    }
}
