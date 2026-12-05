//! One entry point for serving a [`MatchHost`] over WebTransport.
//!
//! [`MatchHostServer`] takes any [`HostSource`] (a static, live, or prepared host)
//! plus the listener configuration; control, status and shutdown are optional
//! capabilities added with builder methods before [`MatchHostServer::serve`].

use crate::control::{MatchControlService, RejectMatchControlService};
use crate::host::MatchHost;
use crate::host_recovery::{MatchHostRecoveryPlan, PreparedLiveMatchHost, PreparedMatchHost};
use crate::host_status::{MatchHostStatusConfig, serve_live_host_with_status};
use crate::host_transport::{
    MatchHostTransportError, MatchHostWebTransportConfig, serve_live_host_inner,
};
use crate::live_host::LiveMatchHost;
use crate::simulation::GameSimulation;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use tokio::sync::mpsc;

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
