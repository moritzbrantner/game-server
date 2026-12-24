//! The demo server: hosts the reference simulation, as one match or as several.

mod settings;

use game_server::{
    ControlContext, ControlService, ControlServiceError, DEFAULT_RECONNECT_GRACE_TICKS,
    DemoSimulation, HostSource, MatchControlService, MatchHost, MatchHostRecoveryConfig,
    MatchHostServer, MatchId, MatchRuntime, SingleMatchServer, prepare_match_host_for_recovery,
};
use settings::Settings;
use std::error::Error;
use std::path::PathBuf;
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Default)]
struct DemoControlService;

impl ControlService for DemoControlService {
    fn handle(
        &self,
        _context: ControlContext,
        payload: &[u8],
    ) -> Result<Vec<u8>, ControlServiceError> {
        handle_demo_control(payload)
    }
}

impl MatchControlService for DemoControlService {
    fn handle(
        &self,
        match_id: &MatchId,
        _context: ControlContext,
        payload: &[u8],
    ) -> Result<Vec<u8>, ControlServiceError> {
        if payload == b"match-id" {
            return Ok(match_id.as_str().as_bytes().to_vec());
        }
        handle_demo_control(payload)
    }
}

fn handle_demo_control(payload: &[u8]) -> Result<Vec<u8>, ControlServiceError> {
    match payload {
        b"ping" => Ok(b"pong".to_vec()),
        b"reject" => Err(ControlServiceError::new("demo control request rejected")),
        _ => Err(ControlServiceError::new("unsupported demo control request")),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let settings = settings::read(|name| std::env::var_os(name))?;
    let (shutdown_sender, shutdown_receiver) = mpsc::channel(4);
    install_shutdown_forwarder(shutdown_sender)?;

    match settings {
        Settings::Single(config) => {
            SingleMatchServer::new(DemoSimulation::new(), DEFAULT_RECONNECT_GRACE_TICKS, config)
                .control(DemoControlService)
                .shutdown(shutdown_receiver)
                .serve()
                .await?;
        }
        Settings::Hosted {
            match_ids,
            transport,
            status,
            recovery_directory,
        } => {
            MatchHostServer::new(demo_host(match_ids, recovery_directory).await?, transport)
                .control(DemoControlService)
                .status(status)
                .shutdown(shutdown_receiver)
                .serve()
                .await?;
        }
    }
    Ok(())
}

/// One demo match per ID, restored from `recovery_directory` if one is set.
async fn demo_host(
    match_ids: Vec<MatchId>,
    recovery_directory: Option<PathBuf>,
) -> Result<HostSource<DemoSimulation>, Box<dyn Error>> {
    let max_matches = match_ids.len();
    if let Some(directory) = recovery_directory {
        let matches = match_ids
            .into_iter()
            .map(|match_id| (match_id, DemoSimulation::new()))
            .collect();
        let prepared = prepare_match_host_for_recovery(
            matches,
            max_matches,
            DEFAULT_RECONNECT_GRACE_TICKS,
            MatchHostRecoveryConfig { directory },
        )
        .await?;
        return Ok(prepared.into());
    }
    let mut host = MatchHost::new(max_matches)?;
    for match_id in match_ids {
        host.insert(
            match_id,
            MatchRuntime::new(DemoSimulation::new(), DEFAULT_RECONNECT_GRACE_TICKS),
        )?;
    }
    Ok(host.into())
}

#[cfg(unix)]
fn install_shutdown_forwarder(sender: mpsc::Sender<()>) -> Result<(), Box<dyn Error>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    tokio::spawn(async move {
        loop {
            let signal_received = tokio::select! {
                result = tokio::signal::ctrl_c() => result.is_ok(),
                received = terminate.recv() => received.is_some(),
            };
            if !signal_received || sender.send(()).await.is_err() {
                break;
            }
        }
    });
    Ok(())
}

#[cfg(not(unix))]
fn install_shutdown_forwarder(sender: mpsc::Sender<()>) -> Result<(), Box<dyn Error>> {
    tokio::spawn(async move {
        loop {
            if tokio::signal::ctrl_c().await.is_err() || sender.send(()).await.is_err() {
                break;
            }
        }
    });
    Ok(())
}
