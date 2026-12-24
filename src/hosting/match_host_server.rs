//! One entry point for serving a [`MatchHost`] over WebTransport.
//!
//! [`MatchHostServer`] takes any [`HostSource`] (a static, live, or prepared host)
//! plus the listener configuration; control, status and shutdown are optional
//! capabilities added with builder methods before [`MatchHostServer::serve`].

use super::host::MatchHost;
use super::host_recovery::{MatchHostRecoveryPlan, PreparedLiveMatchHost, PreparedMatchHost};
use super::host_status::{MatchHostStatusConfig, StatusState, serve_status_listener};
use super::host_transport::{
    MatchHostTransportError, MatchHostWebTransportConfig, serve_live_host_inner,
};
use super::live_host::LiveMatchHost;
use crate::control::{MatchControlService, RejectMatchControlService};
use crate::simulation::GameSimulation;
use std::error::Error;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};

/// The host a [`MatchHostServer`] serves.
///
/// Static hosts ([`MatchHost`], [`PreparedMatchHost`]) must contain at least one
/// match. Live hosts ([`LiveMatchHost`], [`PreparedLiveMatchHost`]) may start empty
/// and accept placement once serving; an empty live host reports ready. Prepared
/// hosts consume their recovery bundle once the endpoint is bound and write a new
/// one on graceful shutdown. Every variant converts with `From`, so
/// [`MatchHostServer::new`] takes any of them directly.
pub enum HostSource<S: GameSimulation> {
    Static(MatchHost<S>),
    Live(LiveMatchHost<S>),
    Prepared(PreparedMatchHost<S>),
    PreparedLive(PreparedLiveMatchHost<S>),
}

impl<S: GameSimulation> HostSource<S> {
    fn into_parts(self) -> (LiveMatchHost<S>, Option<MatchHostRecoveryPlan>, bool) {
        match self {
            Self::Static(host) => (LiveMatchHost::new(host), None, false),
            Self::Live(host) => (host, None, true),
            Self::Prepared(PreparedMatchHost { host, recovery }) => {
                (LiveMatchHost::new(host), Some(recovery), false)
            }
            Self::PreparedLive(PreparedLiveMatchHost { host, recovery }) => {
                (host, Some(recovery), true)
            }
        }
    }
}

impl<S: GameSimulation> From<MatchHost<S>> for HostSource<S> {
    fn from(host: MatchHost<S>) -> Self {
        Self::Static(host)
    }
}

impl<S: GameSimulation> From<LiveMatchHost<S>> for HostSource<S> {
    fn from(host: LiveMatchHost<S>) -> Self {
        Self::Live(host)
    }
}

impl<S: GameSimulation> From<PreparedMatchHost<S>> for HostSource<S> {
    fn from(host: PreparedMatchHost<S>) -> Self {
        Self::Prepared(host)
    }
}

impl<S: GameSimulation> From<PreparedLiveMatchHost<S>> for HostSource<S> {
    fn from(host: PreparedLiveMatchHost<S>) -> Self {
        Self::PreparedLive(host)
    }
}

/// Serves a match host over WebTransport.
///
/// ```no_run
/// # use game_server::*;
/// # async fn run(host: MatchHost<DemoSimulation>, config: MatchHostWebTransportConfig)
/// #     -> Result<(), MatchHostServerError> {
/// let (_stop, shutdown) = tokio::sync::mpsc::channel(1);
/// MatchHostServer::new(host, config)
///     .control(RejectMatchControlService) // default
///     .status(MatchHostStatusConfig { port: DEFAULT_HOST_STATUS_PORT })
///     .shutdown(shutdown)
///     .serve()
///     .await
/// # }
/// ```
///
/// Each message on the shutdown receiver requests a graceful drain. If a prepared
/// host fails to write its recovery bundle, serving resumes and a later request
/// retries. Without [`shutdown`](Self::shutdown) the server runs until it fails.
pub struct MatchHostServer<S: GameSimulation> {
    host: HostSource<S>,
    transport: MatchHostWebTransportConfig,
    control: Arc<dyn MatchControlService>,
    status: Option<MatchHostStatusConfig>,
    shutdown: Option<mpsc::Receiver<()>>,
}

impl<S: GameSimulation> MatchHostServer<S> {
    pub fn new(host: impl Into<HostSource<S>>, transport: MatchHostWebTransportConfig) -> Self {
        Self {
            host: host.into(),
            transport,
            control: Arc::new(RejectMatchControlService),
            status: None,
            shutdown: None,
        }
    }

    /// Handles reliable control requests; the default rejects them all.
    pub fn control(mut self, control: impl MatchControlService) -> Self {
        self.control = Arc::new(control);
        self
    }

    /// Also serves the read-only HTTP status surface on `status.port`.
    pub fn status(mut self, status: MatchHostStatusConfig) -> Self {
        self.status = Some(status);
        self
    }

    /// Drains and stops gracefully on each message received.
    pub fn shutdown(mut self, requests: mpsc::Receiver<()>) -> Self {
        self.shutdown = Some(requests);
        self
    }

    pub async fn serve(self) -> Result<(), MatchHostServerError> {
        let (host, recovery, allow_empty) = self.host.into_parts();
        // Without a caller-owned receiver, keep a sender alive so the channel never closes.
        let (_never_sent, default_shutdown) = mpsc::channel(1);
        let shutdown = self.shutdown.unwrap_or(default_shutdown);
        match self.status {
            Some(status) => {
                serve_live_host_with_status(
                    host,
                    self.control,
                    self.transport,
                    status,
                    shutdown,
                    recovery,
                    allow_empty,
                )
                .await
            }
            None => Ok(serve_live_host_inner(
                host,
                self.control,
                self.transport,
                shutdown,
                None,
                recovery,
                allow_empty,
            )
            .await?),
        }
    }
}

/// Serves the transport and the status listener together; see [`MatchHostServer::status`].
async fn serve_live_host_with_status<S>(
    host: LiveMatchHost<S>,
    control: Arc<dyn MatchControlService>,
    transport_config: MatchHostWebTransportConfig,
    status_config: MatchHostStatusConfig,
    mut shutdown_requests: mpsc::Receiver<()>,
    recovery: Option<MatchHostRecoveryPlan>,
    allow_empty: bool,
) -> Result<(), MatchHostServerError>
where
    S: GameSimulation,
{
    let listener = TcpListener::bind(status_bind_address(&transport_config, status_config))
        .await
        .map_err(|error| MatchHostServerError::Bind(error.to_string()))?;
    let state = Arc::new(StatusState::starting(host.max_matches(), allow_empty));
    let (transport_shutdown_sender, transport_shutdown_receiver) = mpsc::channel(4);
    let (status_stop_sender, status_stop_receiver) = mpsc::channel(1);
    let (transport_ready_sender, transport_ready_receiver) = oneshot::channel();

    let forward_state = Arc::clone(&state);
    let forward_transport_shutdown = transport_shutdown_sender.clone();
    let shutdown_forwarder = tokio::spawn(async move {
        while let Some(()) = shutdown_requests.recv().await {
            forward_state.begin_process_drain();
            if forward_transport_shutdown.send(()).await.is_err() {
                break;
            }
        }
    });

    let ready_state = Arc::clone(&state);
    let mut readiness_task = tokio::spawn(async move {
        if transport_ready_receiver.await.is_ok() {
            ready_state.mark_serving();
        }
    });
    let mut status_task = tokio::spawn(serve_status_listener(
        listener,
        Arc::clone(&state),
        host.clone(),
        status_stop_receiver,
    ));
    let _auxiliary = AuxiliaryTasks(vec![
        shutdown_forwarder.abort_handle(),
        readiness_task.abort_handle(),
        status_task.abort_handle(),
    ]);
    let transport = serve_live_host_inner(
        host,
        control,
        transport_config,
        transport_shutdown_receiver,
        Some(transport_ready_sender),
        recovery,
        allow_empty,
    );
    tokio::pin!(transport);

    tokio::select! {
        transport_result = &mut transport => {
            let _ = status_stop_sender.send(()).await;
            let status_result = join_status_task(&mut status_task).await;
            let _ = (&mut readiness_task).await;
            shutdown_forwarder.abort();
            let _ = shutdown_forwarder.await;
            transport_result?;
            status_result
        }
        status_result = &mut status_task => {
            let status_result = status_result
                .map_err(|error| MatchHostServerError::Task(error.to_string()))?;
            state.begin_process_drain();
            let _ = transport_shutdown_sender.send(()).await;
            let transport_result = transport.await;
            let _ = (&mut readiness_task).await;
            shutdown_forwarder.abort();
            let _ = shutdown_forwarder.await;
            transport_result?;
            match status_result {
                Ok(()) => Err(MatchHostServerError::ExitedUnexpectedly),
                Err(error) => Err(MatchHostServerError::Serve(error.to_string())),
            }
        }
    }
}

/// The status listener follows the transport's bind address, so a host that serves
/// players only on loopback does not publish its status to the network. Without one it
/// keeps listening on every IPv4 interface.
fn status_bind_address(
    transport: &MatchHostWebTransportConfig,
    status: MatchHostStatusConfig,
) -> SocketAddr {
    let ip = transport
        .bind_ip
        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    SocketAddr::new(ip, status.port)
}

async fn join_status_task(
    task: &mut JoinHandle<std::io::Result<()>>,
) -> Result<(), MatchHostServerError> {
    task.await
        .map_err(|error| MatchHostServerError::Task(error.to_string()))?
        .map_err(|error| MatchHostServerError::Serve(error.to_string()))
}

struct AuxiliaryTasks(Vec<AbortHandle>);
impl Drop for AuxiliaryTasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MatchHostServerError {
    /// The status listener could not bind its port.
    Bind(String),
    /// The status listener failed while serving.
    Serve(String),
    /// A status task panicked or was cancelled.
    Task(String),
    /// The status listener stopped before the transport did.
    ExitedUnexpectedly,
    Transport(MatchHostTransportError),
}

impl fmt::Display for MatchHostServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(error) => write!(formatter, "host status listener bind failed: {error}"),
            Self::Serve(error) => write!(formatter, "host status listener failed: {error}"),
            Self::Task(error) => write!(formatter, "host status task failed: {error}"),
            Self::ExitedUnexpectedly => {
                write!(
                    formatter,
                    "host status listener exited before transport stopped"
                )
            }
            Self::Transport(error) => error.fmt(formatter),
        }
    }
}

impl Error for MatchHostServerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            _ => None,
        }
    }
}

impl From<MatchHostTransportError> for MatchHostServerError {
    fn from(error: MatchHostTransportError) -> Self {
        Self::Transport(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::test_support::{TestDirectory, http_get as http};
    use crate::{
        BrowserRoutePrefix, DemoSimulation, MatchHostRecoveryConfig, MatchId, MatchRuntime,
        WELCOME_BYTES, decode_welcome, prepare_live_match_host_for_recovery,
    };
    use std::time::Duration;
    use tokio::task::JoinSet;
    use wtransport::{ClientConfig, Endpoint};

    async fn welcome(connection: &wtransport::Connection) -> crate::Welcome {
        let mut stream = connection.accept_uni().await.unwrap();
        let mut bytes = [0; WELCOME_BYTES];
        stream.read_exact(&mut bytes).await.unwrap();
        decode_welcome(&bytes).unwrap()
    }
    fn factory(_: &MatchId) -> Result<DemoSimulation, std::convert::Infallible> {
        Ok(DemoSimulation::new())
    }

    #[tokio::test]
    async fn status_listener_follows_the_transport_bind_address() {
        let mut transport = MatchHostWebTransportConfig {
            port: 0,
            bind_ip: Some(Ipv4Addr::LOCALHOST.into()),
            certificate_pem: "cert.pem".into(),
            private_key_pem: "key.pem".into(),
            route_prefix: BrowserRoutePrefix::new("/game").unwrap(),
            allowed_origins: None,
            drain_grace: Duration::ZERO,
        };
        let status = MatchHostStatusConfig { port: 0 };
        let listener = TcpListener::bind(status_bind_address(&transport, status))
            .await
            .unwrap();
        assert!(listener.local_addr().unwrap().ip().is_loopback());
        // Without a configured address the listener keeps its every-interface default.
        transport.bind_ip = None;
        assert_eq!(
            status_bind_address(&transport, MatchHostStatusConfig { port: 8080 }),
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8080))
        );
    }

    #[tokio::test]
    async fn live_transport_status_retirement_and_manifest_recovery_work_without_process_reconfiguration()
     {
        tokio::time::timeout(Duration::from_secs(20), async {
            let directory = TestDirectory::new();
            let (hash, cert, key) = directory.self_signed_identity().await;
            let udp = std::net::UdpSocket::bind(("127.0.0.1", 0)).unwrap();
            let port = udp.local_addr().unwrap().port();
            drop(udp);
            let tcp = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let status_port = tcp.local_addr().unwrap().port();
            drop(tcp);
            let prefix = BrowserRoutePrefix::new("/game").unwrap();
            let config = MatchHostWebTransportConfig {
                port,
                bind_ip: None,
                certificate_pem: cert,
                private_key_pem: key,
                route_prefix: prefix.clone(),
                allowed_origins: None,
                drain_grace: Duration::ZERO,
            };
            let recovery = MatchHostRecoveryConfig {
                directory: directory.path().join("recovery"),
            };
            let prepared = prepare_live_match_host_for_recovery(
                Vec::new(),
                factory,
                2,
                1000,
                recovery.clone(),
            )
            .await
            .unwrap();
            let host = prepared.host();
            let (shutdown, receiver) = mpsc::channel(1);
            let mut tasks = JoinSet::new();
            let first_config = config.clone();
            tasks.spawn(async move {
                MatchHostServer::new(prepared, first_config)
                    .status(MatchHostStatusConfig { port: status_port })
                    .shutdown(receiver)
                    .serve()
                    .await
            });
            while !host.is_serving() {
                tokio::task::yield_now().await;
            }
            while !http(status_port, "/readyz")
                .await
                .starts_with("HTTP/1.1 200")
            {
                tokio::task::yield_now().await;
            }
            let status = http(status_port, "/status").await;
            assert!(status.contains("\"hostedMatches\":0"));
            assert!(status.contains("\"remainingMatches\":2"));
            let client = Endpoint::client(
                ClientConfig::builder()
                    .with_bind_default()
                    .with_server_certificate_hashes([hash])
                    .build(),
            )
            .unwrap();
            let alpha = MatchId::new("created-alpha").unwrap();
            let beta = MatchId::new("created-beta").unwrap();
            let url = |path: String| format!("https://127.0.0.1:{port}{path}");
            assert!(
                client
                    .connect(url(prefix.match_path(&alpha)))
                    .await
                    .is_err()
            );
            host.place(
                alpha.clone(),
                MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 1000),
            )
            .await
            .unwrap();
            host.place(
                beta.clone(),
                MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 1000),
            )
            .await
            .unwrap();
            let status = http(status_port, "/status").await;
            assert!(status.contains("\"hostedMatches\":2"));
            assert!(status.contains("\"remainingMatches\":0"));
            assert!(
                http(status_port, "/readyz")
                    .await
                    .starts_with("HTTP/1.1 200")
            );
            let alpha_connection = client
                .connect(url(prefix.match_path(&alpha)))
                .await
                .unwrap();
            let alpha_welcome = welcome(&alpha_connection).await;
            let beta_connection = client.connect(url(prefix.match_path(&beta))).await.unwrap();
            let beta_welcome = welcome(&beta_connection).await;
            alpha_connection.receive_datagram().await.unwrap();
            beta_connection.receive_datagram().await.unwrap();
            host.retire(&beta).await.unwrap();
            beta_connection.closed().await;
            assert!(
                http(status_port, "/matches/created-beta/status")
                    .await
                    .starts_with("HTTP/1.1 404")
            );
            assert!(client.connect(url(prefix.match_path(&beta))).await.is_err());
            assert!(
                client
                    .connect(url(prefix.reconnect_path(
                        &beta,
                        crate::ReconnectToken(beta_welcome.reconnect_token)
                    )))
                    .await
                    .is_err()
            );
            // The unrelated live match keeps publishing after retirement.
            alpha_connection.receive_datagram().await.unwrap();
            host.place(
                beta.clone(),
                MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 1000),
            )
            .await
            .unwrap();
            if let Ok(stale) = client
                .connect(url(prefix.reconnect_path(
                    &beta,
                    crate::ReconnectToken(beta_welcome.reconnect_token),
                )))
                .await
            {
                assert!(
                    stale.accept_uni().await.is_err(),
                    "reused ID must reject the previous runtime's token"
                );
            }
            let replacement = client.connect(url(prefix.match_path(&beta))).await.unwrap();
            welcome(&replacement).await;
            host.retire(&beta).await.unwrap();
            replacement.closed().await;
            shutdown.send(()).await.unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
            alpha_connection.closed().await;
            assert!(!host.is_serving());
            assert!(recovery.directory.join("manifest").exists());
            let prepared = prepare_live_match_host_for_recovery(
                Vec::new(),
                factory,
                2,
                1000,
                recovery.clone(),
            )
            .await
            .unwrap();
            let recovered = prepared.host();
            assert_eq!(recovered.statuses().await.len(), 1);
            assert_eq!(recovered.statuses().await[0].id, alpha);
            let (shutdown, receiver) = mpsc::channel(1);
            tasks.spawn(async move {
                MatchHostServer::new(prepared, config)
                    .status(MatchHostStatusConfig { port: status_port })
                    .shutdown(receiver)
                    .serve()
                    .await
            });
            while !recovered.is_serving() {
                tokio::select! {
                    result = tasks.join_next() => panic!("restarted server exited before readiness: {result:?}"),
                    _ = tokio::task::yield_now() => {},
                }
            }
            assert!(
                !recovery.directory.exists(),
                "bound startup must consume recovery before serving"
            );
            let restored = client
                .connect(url(prefix.reconnect_path(
                    &alpha,
                    crate::ReconnectToken(alpha_welcome.reconnect_token),
                )))
                .await
                .unwrap();
            let restored_welcome = welcome(&restored).await;
            assert_eq!(restored_welcome.player_id, alpha_welcome.player_id);
            assert!(restored_welcome.connection_epoch > alpha_welcome.connection_epoch);
            assert!(client.connect(url(prefix.match_path(&beta))).await.is_err());
            shutdown.send(()).await.unwrap();
            tasks.join_next().await.unwrap().unwrap().unwrap();
        })
        .await
        .expect("live placement, retirement and recovery must finish on loopback");
    }
}
