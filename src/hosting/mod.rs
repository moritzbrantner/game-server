//! Many matches in one process: placement, lifecycle, recovery of the whole host, its
//! WebTransport listener and its status surface.
//!
//! The crate root re-exports every module here, so `game_server::live_host` stays a public
//! path. [`match_host_server`] is the entry point and uses the others; nothing uses it.

pub mod host;
pub mod host_recovery;
pub mod host_status;
pub mod host_transport;
pub mod live_host;
pub mod match_host_server;
