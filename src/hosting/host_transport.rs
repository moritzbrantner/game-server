use super::host::MatchId;
use super::host_recovery::{MatchHostRecoveryPlan, consume_recovery_bundle, write_recovery_bundle};
use super::live_host::LiveMatchHost;
use crate::browser::{BrowserAdmission, BrowserOriginAllowlist, BrowserRoutePrefix};
use crate::connection::{
    AdmissionRequest, ConnectionState, MAX_CONCURRENT_CONTROL_HANDLERS, handle_connection,
};
use crate::control::{ControlContext, ControlService, ControlServiceError, MatchControlService};
use crate::listener::{self, ListenerError, Sessions};
use crate::recovery::RecoveryImage;
use crate::simulation::GameSimulation;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::spawn_blocking;
use wtransport::Endpoint;
use wtransport::endpoint::IncomingSession;
use wtransport::endpoint::endpoint_side::Server;

#[derive(Clone, Debug)]
pub struct MatchHostWebTransportConfig {
    pub port: u16,
    /// None retains the dedicated listener's dual-stack wildcard bind.
    /// Managed home hosts can restrict their owner-only listener to loopback.
    pub bind_ip: Option<IpAddr>,
    pub certificate_pem: PathBuf,
    pub private_key_pem: PathBuf,
    pub route_prefix: BrowserRoutePrefix,
    /// Applies only to sessions that send an Origin; native clients without one are always
    /// admitted. None admits every origin. Browser deployments should configure this.
    pub allowed_origins: Option<BrowserOriginAllowlist>,
    pub drain_grace: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MatchHostTransportError {
    Identity(String),
    Endpoint(String),
    Recovery(String),
    EmptyHost,
    HostAlreadyStarted,
    HostAlreadyDraining,
    ConflictingRecoveryPolicies,
    InvalidTickRate(MatchId),
    PlayerCapacityTooLarge { match_id: MatchId, capacity: usize },
}

impl fmt::Display for MatchHostTransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(error) => write!(formatter, "TLS identity error: {error}"),
            Self::Endpoint(error) => write!(formatter, "WebTransport endpoint error: {error}"),
            Self::Recovery(error) => write!(formatter, "host recovery error: {error}"),
            Self::HostAlreadyStarted => {
                write!(formatter, "match host transport has already started")
            }
            Self::EmptyHost => write!(formatter, "match host must contain at least one match"),
            Self::ConflictingRecoveryPolicies => write!(
                formatter,
                "durable publication requires application-owned recovery, not a graceful file recovery bundle"
            ),
            Self::HostAlreadyDraining => {
                write!(
                    formatter,
                    "match host cannot start transport while already draining"
                )
            }
            Self::InvalidTickRate(match_id) => {
                write!(
                    formatter,
                    "match {match_id} has a zero simulation tick rate"
                )
            }
            Self::PlayerCapacityTooLarge { match_id, capacity } => write!(
                formatter,
                "match {match_id} player capacity {capacity} exceeds wire limit"
            ),
        }
    }
}

impl Error for MatchHostTransportError {}

impl From<ListenerError> for MatchHostTransportError {
    fn from(error: ListenerError) -> Self {
        match error {
            ListenerError::Identity(error) => Self::Identity(error),
            ListenerError::Endpoint(error) => Self::Endpoint(error),
        }
    }
}

struct HostedServerState<S> {
    host: LiveMatchHost<S>,
    control: Arc<dyn MatchControlService>,
    control_handlers: Arc<Semaphore>,
}
impl<S> Clone for HostedServerState<S> {
    fn clone(&self) -> Self {
        Self {
            host: self.host.clone(),
            control: Arc::clone(&self.control),
            control_handlers: Arc::clone(&self.control_handlers),
        }
    }
}
impl<S: GameSimulation> HostedServerState<S> {
    fn connection_state(&self, id: &MatchId) -> Option<ConnectionState<S>> {
        let hosted = self.host.get(id)?;
        Some(ConnectionState {
            runtime: Arc::clone(&hosted.runtime),
            measurements: hosted.measurements.clone(),
            control: Arc::new(HostedControl {
                match_id: id.clone(),
                service: Arc::clone(&self.control),
            }),
            control_handlers: Arc::clone(&self.control_handlers),
            snapshots: hosted.snapshots.clone(),
            shutdown: hosted.shutdown.clone(),
            admission_gate: Some(self.host.admission_gate()),
        })
    }
}
struct ServingOwner<S: GameSimulation>(LiveMatchHost<S>);
impl<S: GameSimulation> Drop for ServingOwner<S> {
    fn drop(&mut self) {
        self.0.close();
    }
}

// Bind match identity once; the shared connection module only knows ControlService.
struct HostedControl {
    match_id: MatchId,
    service: Arc<dyn MatchControlService>,
}

impl ControlService for HostedControl {
    fn handle(
        &self,
        context: ControlContext,
        payload: &[u8],
    ) -> Result<Vec<u8>, ControlServiceError> {
        self.service.handle(&self.match_id, context, payload)
    }
}

/// The one WebTransport serving loop behind [`crate::MatchHostServer`].
pub(crate) async fn serve_live_host_inner<S: GameSimulation>(
    host: LiveMatchHost<S>,
    control: Arc<dyn MatchControlService>,
    config: MatchHostWebTransportConfig,
    mut shutdown_requests: mpsc::Receiver<()>,
    ready: Option<oneshot::Sender<()>>,
    recovery: Option<MatchHostRecoveryPlan>,
    allow_empty: bool,
) -> Result<(), MatchHostTransportError> {
    if host.has_persistence() && recovery.is_some() {
        return Err(MatchHostTransportError::ConflictingRecoveryPolicies);
    }
    let entries = host.entries();
    if entries.is_empty() && !allow_empty {
        return Err(MatchHostTransportError::EmptyHost);
    }
    if host.is_draining().await {
        return Err(MatchHostTransportError::HostAlreadyDraining);
    }
    for (id, hosted) in &entries {
        let runtime = hosted.runtime.lock().await;
        if runtime.tick_hz() == 0 {
            return Err(MatchHostTransportError::InvalidTickRate(id.clone()));
        }
        if runtime.max_players() > usize::from(u16::MAX) {
            return Err(MatchHostTransportError::PlayerCapacityTooLarge {
                match_id: id.clone(),
                capacity: runtime.max_players(),
            });
        }
    }
    drop(entries);
    host.claim()
        .map_err(|_| MatchHostTransportError::HostAlreadyStarted)?;
    let _owner = ServingOwner(host.clone());
    let endpoint = bind(&config).await?;

    if let Some(plan) = recovery.as_ref().filter(|plan| plan.consume_on_start) {
        consume_host_recovery(plan.directory.clone()).await?;
    }

    let state = HostedServerState {
        host,
        control,
        control_handlers: Arc::new(Semaphore::new(MAX_CONCURRENT_CONTROL_HANDLERS)),
    };
    state.host.start().await;
    if let Some(ready) = ready {
        let _ = ready.send(());
    }

    let entrance = Arc::new(Entrance {
        route_prefix: config.route_prefix,
        allowed_origins: config.allowed_origins,
    });
    let mut sessions = Sessions::new(&endpoint, |incoming| {
        serve_session(incoming, state.clone(), Arc::clone(&entrance))
    });
    while let Some(()) = sessions.serve_until(shutdown_requests.recv()).await {
        state.host.begin_drain().await;
        sessions
            .serve_until(tokio::time::sleep(config.drain_grace))
            .await;
        if let Some(plan) = &recovery
            && let Err(error) = persist_host_recovery(&state, &plan.directory).await
        {
            eprintln!(
                "graceful hosted shutdown aborted because recovery persistence failed: {error}"
            );
            continue;
        }

        state.host.stop().await;
        endpoint.close(wtransport::VarInt::from_u32(0), b"server shutting down");
        sessions.shutdown().await;
        endpoint.wait_idle().await;
        return Ok(());
    }
    // Nobody can request a shutdown any more.
    sessions.serve_until(std::future::pending()).await
}

async fn bind(config: &MatchHostWebTransportConfig) -> Result<Endpoint<Server>, ListenerError> {
    listener::bind(
        config.bind_ip,
        config.port,
        &config.certificate_pem,
        &config.private_key_pem,
    )
    .await
}

/// Which browser origins and routes reach a match.
struct Entrance {
    route_prefix: BrowserRoutePrefix,
    allowed_origins: Option<BrowserOriginAllowlist>,
}

async fn serve_session<S: GameSimulation>(
    incoming: IncomingSession,
    state: HostedServerState<S>,
    entrance: Arc<Entrance>,
) {
    let Some(request) = listener::negotiate(incoming).await else {
        return;
    };
    if let Some(allowed) = &entrance.allowed_origins
        && !allowed.allows(request.origin())
    {
        request.forbidden().await;
        return;
    }
    let route = match entrance.route_prefix.parse(request.path()) {
        Ok(Some(route)) if state.host.resolve_match(&route.match_id).await => route,
        Ok(Some(_)) | Ok(None) | Err(_) => {
            let _ = request.not_found().await;
            return;
        }
    };
    let Some(connection) = listener::accept(request).await else {
        return;
    };
    let Some(connection_state) = state.connection_state(&route.match_id) else {
        return;
    };
    let admission = match route.admission {
        BrowserAdmission::New => AdmissionRequest::New,
        BrowserAdmission::Reconnect(token) => AdmissionRequest::Reconnect(token),
    };
    if let Err(error) = handle_connection(connection, connection_state, admission).await {
        eprintln!("hosted game session failed: {error}");
    }
}

/// Consumes the bundle the host was restored from, so that a second start cannot restore it.
async fn consume_host_recovery(directory: PathBuf) -> Result<(), MatchHostTransportError> {
    let consumption = spawn_blocking(move || {
        let result = consume_recovery_bundle(&directory);
        let active_exists = directory.exists();
        let consumed_exists = directory.file_name().is_some_and(|file_name| {
            let mut consumed_name = file_name.to_os_string();
            consumed_name.push(".consumed");
            directory.with_file_name(consumed_name).exists()
        });
        (result, active_exists, consumed_exists)
    })
    .await;
    match consumption {
        Ok((Ok(()), _, _)) => Ok(()),
        Ok((Err(error), false, false)) => {
            eprintln!(
                "hosted recovery bundle was fully consumed but the final durability step reported an error; continuing with the already-restored authoritative state: {error}"
            );
            Ok(())
        }
        Ok((Err(error), _, _)) => Err(MatchHostTransportError::Recovery(error.to_string())),
        Err(error) => Err(MatchHostTransportError::Recovery(format!(
            "recovery consumption task failed: {error}"
        ))),
    }
}

async fn persist_host_recovery<S: GameSimulation>(
    state: &HostedServerState<S>,
    directory: &Path,
) -> Result<(), String> {
    let mut images = BTreeMap::<MatchId, RecoveryImage>::new();
    for (id, hosted) in state.host.entries() {
        let image = {
            let mut runtime = hosted.runtime.lock().await;
            runtime.freeze_for_recovery();
            runtime.recovery_image()
        };
        match image {
            Ok(image) => {
                images.insert(id.clone(), image);
            }
            Err(error) => {
                resume_host_after_failed_recovery(state).await;
                return Err(format!("match {id}: {error}"));
            }
        }
    }

    let directory = directory.to_path_buf();
    let persistence = spawn_blocking(move || {
        let existed_before = directory.exists();
        let result = write_recovery_bundle(&directory, &images);
        let exists_after = directory.exists();
        (result, existed_before, exists_after)
    })
    .await;
    let result = match persistence {
        Ok((Ok(()), _, _)) => Ok(()),
        Ok((Err(error), false, true)) => {
            eprintln!(
                "hosted recovery bundle exists after an atomic publish reported an error; treating it as committed to avoid resuming beyond that snapshot: {error}"
            );
            Ok(())
        }
        Ok((Err(error), _, _)) => Err(error.to_string()),
        Err(error) => Err(format!("hosted recovery persistence task failed: {error}")),
    };
    if result.is_err() {
        resume_host_after_failed_recovery(state).await;
    }
    result
}

async fn resume_host_after_failed_recovery<S: GameSimulation>(state: &HostedServerState<S>) {
    for (_, hosted) in state.host.entries() {
        hosted.runtime.lock().await.resume_after_failed_recovery();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DEFAULT_RECONNECT_GRACE_TICKS, DemoSimulation, MatchHost, MatchHostServer,
        MatchHostServerError, MatchRuntime, RejectMatchControlService,
    };
    use tokio::task::JoinSet;

    fn config() -> MatchHostWebTransportConfig {
        MatchHostWebTransportConfig {
            port: 0,
            bind_ip: None,
            certificate_pem: PathBuf::from("unused-cert.pem"),
            private_key_pem: PathBuf::from("unused-key.pem"),
            route_prefix: BrowserRoutePrefix::new("/matches").unwrap(),
            allowed_origins: None,
            drain_grace: Duration::ZERO,
        }
    }

    #[tokio::test]
    async fn managed_owner_listener_binds_only_the_configured_loopback_address() {
        let directory = crate::tests::test_support::TestDirectory::new();
        let (_, certificate_pem, private_key_pem) = directory.self_signed_identity().await;
        let mut config = MatchHostWebTransportConfig {
            bind_ip: Some(std::net::Ipv4Addr::LOCALHOST.into()),
            certificate_pem,
            private_key_pem,
            ..config()
        };
        let endpoint = bind(&config).await.ok().unwrap();
        let address = endpoint.local_addr().unwrap();
        assert_eq!(address.ip(), std::net::Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        drop(endpoint);

        config.bind_ip = None;
        let endpoint = bind(&config).await.ok().unwrap();
        assert!(endpoint.local_addr().unwrap().ip().is_unspecified());
    }

    #[tokio::test]
    async fn configured_origins_gate_browser_sessions_and_admit_native_sessions_without_origin() {
        use crate::tests::test_support::TestDirectory;
        use crate::{BrowserOriginAllowlist, ReconnectToken, WELCOME_BYTES, decode_welcome};
        use wtransport::{ClientConfig, endpoint::ConnectOptions, error::ConnectingError};

        tokio::time::timeout(Duration::from_secs(20), async {
            let directory = TestDirectory::new();
            let (hash, certificate, key) = directory.self_signed_identity().await;
            let reservation = std::net::UdpSocket::bind(("127.0.0.1", 0)).unwrap();
            let port = reservation.local_addr().unwrap().port();
            drop(reservation);
            let prefix = BrowserRoutePrefix::new("/game").unwrap();
            let id = MatchId::new("alpha").unwrap();
            let mut matches = MatchHost::new(1).unwrap();
            matches
                .insert(id.clone(), MatchRuntime::new(DemoSimulation::new(), 1000))
                .unwrap();
            let host = LiveMatchHost::new(matches);
            let (shutdown, receiver) = mpsc::channel(1);
            let (ready, started) = oneshot::channel();
            let mut tasks = JoinSet::new();
            tasks.spawn(serve_live_host_inner(
                host.clone(),
                Arc::new(RejectMatchControlService),
                MatchHostWebTransportConfig {
                    port,
                    bind_ip: None,
                    certificate_pem: certificate,
                    private_key_pem: key,
                    route_prefix: prefix.clone(),
                    drain_grace: Duration::ZERO,
                    allowed_origins: Some(
                        BrowserOriginAllowlist::new(["https://board.example"]).unwrap(),
                    ),
                },
                receiver,
                Some(ready),
                None,
                false,
            ));
            started.await.unwrap();
            let client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_server_certificate_hashes([hash])
                    .build(),
            )
            .unwrap();
            let url = format!("https://127.0.0.1:{port}{}", prefix.match_path(&id));
            assert!(matches!(
                client
                    .connect(
                        ConnectOptions::builder(url.clone())
                            .add_header("origin", "https://other.example")
                            .build()
                    )
                    .await,
                Err(ConnectingError::SessionRejected)
            ));
            assert_eq!(host.statuses().await[0].occupied_player_slots, 0);
            let admitted = client
                .connect(
                    ConnectOptions::builder(url.clone())
                        .add_header("origin", "https://board.example")
                        .build(),
                )
                .await
                .unwrap();
            let mut stream = admitted.accept_uni().await.unwrap();
            let mut bytes = [0; WELCOME_BYTES];
            stream.read_exact(&mut bytes).await.unwrap();
            let original = decode_welcome(&bytes).unwrap();
            assert_eq!(original.player_id, 1);
            let reconnect = format!(
                "https://127.0.0.1:{port}{}",
                prefix.reconnect_path(&id, ReconnectToken(original.reconnect_token))
            );
            assert!(matches!(
                client
                    .connect(
                        ConnectOptions::builder(reconnect.clone())
                            .add_header("origin", "https://other.example")
                            .build()
                    )
                    .await,
                Err(ConnectingError::SessionRejected)
            ));
            host.inspect(&id, |runtime| {
                runtime.validate_connection(original.player_id, original.connection_epoch)
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(host.statuses().await[0].occupied_player_slots, 1);
            admitted.close(0_u32.into(), b"");
            admitted.closed().await;
            while host.statuses().await[0].active_players != 0 {
                tokio::task::yield_now().await;
            }
            let resumed = client
                .connect(
                    ConnectOptions::builder(reconnect)
                        .add_header("origin", "https://board.example")
                        .build(),
                )
                .await
                .unwrap();
            let mut stream = resumed.accept_uni().await.unwrap();
            stream.read_exact(&mut bytes).await.unwrap();
            let current = decode_welcome(&bytes).unwrap();
            assert_eq!(current.player_id, original.player_id);
            assert!(current.connection_epoch > original.connection_epoch);
            assert_eq!(host.statuses().await[0].occupied_player_slots, 1);
            // Native clients send no Origin; the allowlist only gates browser sessions.
            let native = client.connect(url).await.unwrap();
            let mut stream = native.accept_uni().await.unwrap();
            stream.read_exact(&mut bytes).await.unwrap();
            assert_eq!(decode_welcome(&bytes).unwrap().player_id, 2);
            assert_eq!(host.statuses().await[0].occupied_player_slots, 2);
            shutdown.send(()).await.unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn cold_hosted_routes_restore_one_runtime_before_real_session_admission() {
        use crate::tests::checkpoint_tests::CounterSimulation;
        use crate::tests::test_support::TestDirectory;
        use crate::{
            ColdMatchResolver, PersistenceError, SnapshotCommitFuture, WELCOME_BYTES,
            decode_welcome,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        use wtransport::ClientConfig;
        struct Resolver {
            image: RecoveryImage,
            calls: AtomicUsize,
        }
        impl ColdMatchResolver<CounterSimulation> for Resolver {
            fn resolve<'a>(
                &'a self,
                host: &'a LiveMatchHost<CounterSimulation>,
                id: &'a MatchId,
            ) -> SnapshotCommitFuture<'a> {
                Box::pin(async move {
                    if id.as_str() != "alpha" {
                        return Err(PersistenceError::new("unknown match"));
                    }
                    self.calls.fetch_add(1, Ordering::SeqCst);
                    let runtime = MatchRuntime::restore_from_recovery(
                        CounterSimulation::default(),
                        self.image.clone(),
                    )
                    .map_err(|cause| PersistenceError::new(cause.to_string()))?;
                    host.place(id.clone(), runtime)
                        .await
                        .map_err(|cause| PersistenceError::new(cause.to_string()))
                })
            }
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            let directory = TestDirectory::new();
            let (hash, certificate, key) = directory.self_signed_identity().await;
            let reservation = std::net::UdpSocket::bind(("127.0.0.1", 0)).unwrap();
            let port = reservation.local_addr().unwrap().port();
            drop(reservation);
            let mut runtime =
                MatchRuntime::new_with_replay_capture(CounterSimulation::default(), 1000);
            for _ in 0..17 {
                runtime.advance_tick().unwrap();
            }
            let service = Arc::new(Resolver {
                image: runtime.checkpoint_replay().unwrap(),
                calls: AtomicUsize::new(0),
            });
            let host = LiveMatchHost::new(MatchHost::new(1).unwrap())
                .with_cold_admission(service.clone(), Duration::from_secs(2))
                .unwrap();
            let (shutdown, receiver) = mpsc::channel(1);
            let (ready, started) = oneshot::channel();
            let mut tasks = JoinSet::new();
            tasks.spawn(serve_live_host_inner(
                host.clone(),
                Arc::new(RejectMatchControlService),
                MatchHostWebTransportConfig {
                    port,
                    bind_ip: None,
                    certificate_pem: certificate,
                    private_key_pem: key,
                    route_prefix: BrowserRoutePrefix::new("/game").unwrap(),
                    drain_grace: Duration::ZERO,
                    allowed_origins: None,
                },
                receiver,
                Some(ready),
                None,
                true,
            ));
            started.await.unwrap();
            let client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_server_certificate_hashes([hash])
                    .build(),
            )
            .unwrap();
            let url = format!("https://127.0.0.1:{port}/game/matches/alpha");
            let (first, second) = tokio::join!(client.connect(url.clone()), client.connect(url));
            let first = first.unwrap();
            let second = second.unwrap();
            let mut a = [0; WELCOME_BYTES];
            first
                .accept_uni()
                .await
                .unwrap()
                .read_exact(&mut a)
                .await
                .unwrap();
            let mut b = [0; WELCOME_BYTES];
            second
                .accept_uni()
                .await
                .unwrap()
                .read_exact(&mut b)
                .await
                .unwrap();
            assert_ne!(
                decode_welcome(&a).unwrap().player_id,
                decode_welcome(&b).unwrap().player_id
            );
            assert_eq!(service.calls.load(Ordering::SeqCst), 1);
            assert_eq!(host.statuses().await[0].occupied_player_slots, 2);
            shutdown.send(()).await.unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn static_empty_or_pre_draining_hosts_fail_closed_before_binding() {
        let empty = MatchHost::<DemoSimulation>::new(1).unwrap();
        let (_, shutdown) = mpsc::channel(1);
        assert_eq!(
            MatchHostServer::new(empty, config())
                .shutdown(shutdown)
                .serve()
                .await,
            Err(MatchHostServerError::Transport(
                MatchHostTransportError::EmptyHost
            ))
        );
        let mut draining = MatchHost::new(1).unwrap();
        draining
            .insert(
                MatchId::new("alpha").unwrap(),
                MatchRuntime::new(DemoSimulation::new(), DEFAULT_RECONNECT_GRACE_TICKS),
            )
            .unwrap();
        draining.begin_drain();
        let (_, shutdown) = mpsc::channel(1);
        assert_eq!(
            MatchHostServer::new(draining, config())
                .shutdown(shutdown)
                .serve()
                .await,
            Err(MatchHostServerError::Transport(
                MatchHostTransportError::HostAlreadyDraining
            ))
        );
    }

    #[tokio::test]
    async fn dropping_host_tick_owner_closes_every_snapshot_source() {
        let host = LiveMatchHost::new(MatchHost::new(2).unwrap());
        host.claim().unwrap();
        host.start().await;
        let owner = ServingOwner(host.clone());
        let mut publications = Vec::new();
        for name in ["alpha", "beta"] {
            let id = MatchId::new(name).unwrap();
            host.place(
                id.clone(),
                MatchRuntime::new(DemoSimulation::new(), DEFAULT_RECONNECT_GRACE_TICKS),
            )
            .await
            .unwrap();
            publications.push(host.get(&id).unwrap().snapshots.subscribe());
        }
        for published in &mut publications {
            published.recv().await.unwrap();
        }
        drop(owner);
        tokio::time::timeout(Duration::from_secs(1), async {
            for published in &mut publications {
                while published.recv().await.is_ok() {}
            }
        })
        .await
        .expect("cancelled host must release every tick task and runtime");
        assert!(host.statuses().await.is_empty());
        assert_eq!(
            host.place(
                MatchId::new("gamma").unwrap(),
                MatchRuntime::new(DemoSimulation::new(), DEFAULT_RECONNECT_GRACE_TICKS)
            )
            .await
            .unwrap_err()
            .error(),
            &crate::LiveHostError::NotServing
        );
    }
}
