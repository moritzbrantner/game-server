//! One admitted connection to one match: what WebTransport and WebRTC sessions share, and the
//! WebTransport session itself. The WebRTC session lives in `webrtc_transport`.

mod admission;
mod command_lane;
mod control_dispatch;
mod publication;
mod snapshot_sender;
mod webtransport;

pub(crate) use admission::{AdmissionRequest, generate_reconnect_token, rollback_failed_welcome};
pub(crate) use command_lane::run_command_lane_with_authorization;
pub(crate) use control_dispatch::dispatch_control;
pub(crate) use publication::{
    SnapshotPublication, committed_snapshot_publication, snapshot_for_connection,
    snapshot_publication,
};
pub(crate) use webtransport::handle_connection;

use crate::control::ControlService;
use crate::runtime::MatchRuntime;
use crate::runtime_measurements::{self, MeasuredRuntimeLock, RuntimeMeasurements};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore, broadcast};

const CLOSE_PROTOCOL: u32 = 1;
const CLOSE_DATAGRAM: u32 = 2;
const CLOSE_RUNTIME: u32 = 3;
const CLOSE_SERVER: u32 = 4;
pub(crate) const SNAPSHOT_CHANNEL_DEPTH: usize = 1;
pub(crate) const MAX_CONCURRENT_CONTROL_HANDLERS: usize = 64;
const CONTROL_STREAM_TIMEOUT: Duration = Duration::from_secs(5);
/// Prefix that tells a control stream (`GSCT`) from a command lane (`GSCL`).
const STREAM_CLASS_BYTES: usize = 4;

/// Once a reliable lane frame (or the rest of the lane header) has started, it
/// must complete within this time. An idle lane between frames has no deadline.
const COMMAND_LANE_FRAME_TIMEOUT: Duration = Duration::from_secs(10);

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
