//! The WebTransport listener under the single-match and the hosted server: binding, the
//! negotiation of one session, and the tasks of the sessions being served.

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::pin;
use std::time::Duration;
use tokio::task::JoinSet;
use wtransport::endpoint::endpoint_side::Server;
use wtransport::endpoint::{IncomingSession, SessionRequest};
use wtransport::{Connection, Endpoint, Identity, ServerConfig};

/// Sent on idle sessions so that neither side times them out.
const KEEP_ALIVE: Duration = Duration::from_secs(3);

pub(crate) enum ListenerError {
    Identity(String),
    Endpoint(String),
}

/// Binds `port` on `ip`, or on every interface without one.
pub(crate) async fn bind(
    ip: Option<IpAddr>,
    port: u16,
    certificate_pem: &Path,
    private_key_pem: &Path,
) -> Result<Endpoint<Server>, ListenerError> {
    let identity = Identity::load_pemfiles(certificate_pem, private_key_pem)
        .await
        .map_err(|error| ListenerError::Identity(error.to_string()))?;
    let config = match ip {
        Some(ip) => ServerConfig::builder().with_bind_address(SocketAddr::new(ip, port)),
        None => ServerConfig::builder().with_bind_default(port),
    }
    .with_identity(identity)
    .keep_alive_interval(Some(KEEP_ALIVE))
    .build();
    Endpoint::server(config).map_err(|error| ListenerError::Endpoint(error.to_string()))
}

/// The request of a session, `None` once a failure is logged.
pub(crate) async fn negotiate(incoming: IncomingSession) -> Option<SessionRequest> {
    incoming
        .await
        .inspect_err(|error| eprintln!("WebTransport negotiation failed: {error}"))
        .ok()
}

/// Accepts a session whose origin and path the caller has checked.
pub(crate) async fn accept(request: SessionRequest) -> Option<Connection> {
    request
        .accept()
        .await
        .inspect_err(|error| eprintln!("WebTransport acceptance failed: {error}"))
        .ok()
}

/// Serves every session arriving at an endpoint in a task of its own. Dropping it aborts them.
pub(crate) struct Sessions<'a, Serve> {
    endpoint: &'a Endpoint<Server>,
    serve: Serve,
    tasks: JoinSet<()>,
}

impl<'a, Serve, Session> Sessions<'a, Serve>
where
    Serve: Fn(IncomingSession) -> Session,
    Session: Future<Output = ()> + Send + 'static,
{
    pub(crate) fn new(endpoint: &'a Endpoint<Server>, serve: Serve) -> Self {
        Self {
            endpoint,
            serve,
            tasks: JoinSet::new(),
        }
    }

    /// Accepts sessions until `event` completes. Running sessions continue in their tasks.
    pub(crate) async fn serve_until<T>(&mut self, event: impl Future<Output = T>) -> T {
        let mut event = pin!(event);
        loop {
            tokio::select! {
                output = &mut event => return output,
                incoming = self.endpoint.accept() => {
                    self.tasks.spawn((self.serve)(incoming));
                }
                Some(completed) = self.tasks.join_next() => {
                    if let Err(error) = completed {
                        eprintln!("connection task failed: {error}");
                    }
                }
            }
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        self.tasks.shutdown().await;
    }
}
