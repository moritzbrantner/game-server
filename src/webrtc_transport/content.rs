use super::session::Authorize;
use super::{Result, WebRtcError, peer};
use crate::{
    ControlContext, ControlServiceError, GameSimulation, MatchId, MatchRuntime, SessionLease,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;
use webrtc::{data_channel::DataChannel, peer_connection::PeerConnection};

/// Maximum opaque request or response payload. Games own manifests and chunk offsets.
pub const MAX_CONTENT_BYTES: usize = 16 * 1024;
/// Bounds one content exchange on both ends.
const CONTENT_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);
/// Content handlers one host runs at a time, over all its peers.
pub(super) const MAX_CONCURRENT_CONTENT_REQUESTS: usize = 4;
/// Wait before each lookup, so paced chunks leave room for gameplay traffic.
const CONTENT_PACE: Duration = Duration::from_millis(10);
pub type WebRtcContentFuture<'a> =
    Pin<Box<dyn Future<Output = std::result::Result<Vec<u8>, ControlServiceError>> + Send + 'a>>;

/// Optional game-owned content lookup. Invoked outside the authoritative runtime lock.
/// Implementations must use asynchronous I/O and make cancellation release external work;
/// do not spawn detached or unbounded blocking jobs. Recheck game-owned entitlements
/// before protected side effects, just as for delayed control operations.
pub trait WebRtcContentService: Send + Sync + 'static {
    fn handle<'a>(
        &'a self,
        participant_id: &'a str,
        match_id: &'a MatchId,
        context: ControlContext,
        request: &'a [u8],
    ) -> WebRtcContentFuture<'a>;
}

/// Game refusal is separate from a failed transport and leaves gameplay connected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WebRtcContentError {
    Refused,
    Transport(WebRtcError),
}
impl From<WebRtcError> for WebRtcContentError {
    fn from(error: WebRtcError) -> Self {
        Self::Transport(error)
    }
}
impl std::fmt::Display for WebRtcContentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused => formatter.write_str("content request refused"),
            Self::Transport(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for WebRtcContentError {}

/// Independent, cloneable handle to this admitted session's optional content lane.
/// Only one request may be outstanding across clones: concurrent callers fail busy.
#[derive(Clone)]
pub struct WebRtcContentClient {
    channel: Arc<dyn DataChannel>,
    peer: Weak<dyn PeerConnection>,
    usable: Arc<AtomicBool>,
}
impl WebRtcContentClient {
    pub(super) fn new(channel: Arc<dyn DataChannel>, peer: Arc<dyn PeerConnection>) -> Self {
        Self {
            channel,
            peer: Arc::downgrade(&peer),
            usable: Arc::new(AtomicBool::new(true)),
        }
    }

    /// At most 16 KiB each way, with a five-second exchange bound. A transport failure or
    /// canceled exchange disables this lane; reconnect to obtain a fresh handle.
    /// No later exchange can mistake a delayed response for its own response.
    pub async fn request(
        &self,
        payload: &[u8],
    ) -> std::result::Result<Vec<u8>, WebRtcContentError> {
        if payload.len() > MAX_CONTENT_BYTES {
            return Err(WebRtcError("content request exceeds limit").into());
        }
        let peer = self
            .peer
            .upgrade()
            .ok_or(WebRtcError("content peer closed"))?;
        if !self.usable.swap(false, Ordering::AcqRel) {
            return Err(WebRtcError("content lane busy or canceled").into());
        }
        let result = timeout(CONTENT_EXCHANGE_TIMEOUT, async {
            peer::opened(&self.channel).await?;
            peer::send(&self.channel, payload).await?;
            let response = peer::receive(&self.channel, MAX_CONTENT_BYTES + 1).await?;
            if response == [0] {
                return Err(WebRtcContentError::Refused);
            }
            if response.first() != Some(&1) {
                return Err(WebRtcError("invalid content response").into());
            }
            Ok(response[1..].to_vec())
        })
        .await
        .unwrap_or(Err(WebRtcError("content response timed out").into()));
        if result.is_ok() || result == Err(WebRtcContentError::Refused) {
            self.usable.store(true, Ordering::Release);
        } else {
            peer.close().await.map_err(WebRtcError::from)?;
        }
        result
    }
}

/// One peer's content requests, bound to the service and the participant they come from.
pub(super) struct ContentBinding {
    pub(super) service: Arc<dyn WebRtcContentService>,
    pub(super) participant: String,
    pub(super) match_id: MatchId,
    pub(super) permits: Arc<Semaphore>,
}

impl ContentBinding {
    /// The response frame: byte 1 and the payload, or byte 0 for a refusal.
    ///
    /// One active operation per peer; [`MAX_CONCURRENT_CONTENT_REQUESTS`] across the host. No
    /// queued external jobs: a saturated host refuses.
    pub(super) async fn answer<S: GameSimulation>(
        self: Arc<Self>,
        runtime: Arc<Mutex<MatchRuntime<S>>>,
        lease: SessionLease,
        authorize: Authorize,
        request: Vec<u8>,
    ) -> Result<Vec<u8>> {
        timeout(CONTENT_EXCHANGE_TIMEOUT, async {
            let Ok(_permit) = self.permits.try_acquire() else {
                return Ok(vec![0]);
            };
            tokio::time::sleep(CONTENT_PACE).await;
            require_access(&*runtime.lock().await, lease, &authorize)?;
            let context = ControlContext {
                player_id: lease.player_id,
                connection_epoch: lease.connection_epoch,
            };
            let result = self
                .service
                .handle(&self.participant, &self.match_id, context, &request)
                .await;
            let mut response = vec![u8::from(result.is_ok())];
            if let Ok(payload) = result {
                if payload.len() > MAX_CONTENT_BYTES {
                    return Err(WebRtcError("content response exceeds limit"));
                }
                response.extend_from_slice(&payload);
            }
            Ok(response)
        })
        .await
        .map_err(|_| WebRtcError("content service timed out"))?
    }
}

/// Content needs a current authorization, a match that is not draining and a live connection.
pub(super) fn require_access<S: GameSimulation>(
    runtime: &MatchRuntime<S>,
    lease: SessionLease,
    authorize: &Authorize,
) -> Result<()> {
    if !authorize() || runtime.is_draining() {
        return Err(WebRtcError("content access revoked"));
    }
    runtime
        .validate_connection(lease.player_id, lease.connection_epoch)
        .map_err(|_| WebRtcError("content fencing refused"))
}
