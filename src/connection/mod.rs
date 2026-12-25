//! One admitted connection to one match: what WebTransport and WebRTC sessions share, and the
//! WebTransport session itself. The WebRTC session lives in `webrtc_transport`.

mod admission;
mod commands;
mod control_dispatch;
mod publication;
mod snapshot_sender;
mod webtransport;

pub(crate) use admission::AdmissionRequest;
pub(crate) use publication::{
    SnapshotPublication, committed_snapshot_publication, snapshot_publication,
};
pub(crate) use webtransport::handle_connection;

#[cfg(any(test, feature = "webrtc-transport"))]
pub(crate) use publication::snapshot_for_connection;
// The rules a WebRTC session applies exactly like a WebTransport session.
#[cfg(feature = "webrtc-transport")]
pub(crate) use {
    admission::{generate_reconnect_token, rollback_failed_welcome, welcome},
    commands::{datagram_rejection, run_command_lane_with_authorization},
    control_dispatch::control_response,
    publication::next_publication,
    snapshot_sender::SentTicks,
};

use crate::control::{ControlContext, ControlService};
use crate::runtime::MatchRuntime;
use crate::runtime_measurements::{self, MeasuredRuntimeLock, RuntimeMeasurements};
use crate::session::SessionLease;
use crate::simulation::GameSimulation;
use control_dispatch::ControlDispatch;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore, broadcast};

const CLOSE_PROTOCOL: u32 = 1;
const CLOSE_DATAGRAM: u32 = 2;
const CLOSE_RUNTIME: u32 = 3;
const CLOSE_SERVER: u32 = 4;
pub(crate) const SNAPSHOT_CHANNEL_DEPTH: usize = 1;
pub(crate) const MAX_CONCURRENT_CONTROL_HANDLERS: usize = 64;
/// Bounds one control exchange: from the accepted stream over WebTransport, from the decoded
/// request to the handler's answer over WebRTC.
pub(crate) const CONTROL_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);
/// Prefix that tells a control stream (`GSCT`) from a command lane (`GSCL`).
pub(crate) const STREAM_CLASS_BYTES: usize = 4;

/// Once a reliable lane frame (or the rest of the lane header) has started, it
/// must complete within this time. An idle lane between frames has no deadline.
pub(crate) const COMMAND_LANE_FRAME_TIMEOUT: Duration = Duration::from_secs(10);

/// Why the server ends a WebTransport session: its close code and reason.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Close {
    pub(crate) code: u32,
    pub(crate) reason: String,
}

impl Close {
    fn protocol(reason: impl ToString) -> Self {
        Self::new(CLOSE_PROTOCOL, reason)
    }

    fn new(code: u32, reason: impl ToString) -> Self {
        Self {
            code,
            reason: reason.to_string(),
        }
    }
}

/// What the connections of one match share.
pub(crate) struct ConnectionState<S> {
    pub(crate) runtime: Arc<Mutex<MatchRuntime<S>>>,
    pub(crate) measurements: Option<RuntimeMeasurements>,
    pub(crate) control: Arc<dyn ControlService>,
    pub(crate) control_handlers: Arc<Semaphore>,
    pub(crate) snapshots: broadcast::Sender<SnapshotPublication>,
    pub(crate) admission_gate: Option<Arc<RwLock<bool>>>,
    pub(crate) shutdown: broadcast::Sender<()>,
}

impl<S> Clone for ConnectionState<S> {
    fn clone(&self) -> Self {
        Self {
            runtime: Arc::clone(&self.runtime),
            measurements: self.measurements.clone(),
            control: Arc::clone(&self.control),
            control_handlers: Arc::clone(&self.control_handlers),
            snapshots: self.snapshots.clone(),
            shutdown: self.shutdown.clone(),
            admission_gate: self.admission_gate.clone(),
        }
    }
}

impl<S> ConnectionState<S> {
    pub(crate) async fn lock_runtime(&self) -> MeasuredRuntimeLock<'_, MatchRuntime<S>> {
        runtime_measurements::lock(&self.runtime, self.measurements.as_ref()).await
    }
}

impl<S: GameSimulation> ConnectionState<S> {
    /// Prepares one control request of the connection holding `lease`.
    pub(crate) fn control_dispatch(&self, lease: SessionLease) -> ControlDispatch<S> {
        ControlDispatch {
            runtime: Arc::clone(&self.runtime),
            context: ControlContext {
                player_id: lease.player_id,
                connection_epoch: lease.connection_epoch,
            },
            control: Arc::clone(&self.control),
            handlers: Arc::clone(&self.control_handlers),
            measurements: self.measurements.clone(),
        }
    }
}
