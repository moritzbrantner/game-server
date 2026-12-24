//! When a match ticks, and the tick loop of a server that runs a single match.

use crate::connection::{ConnectionState, snapshot_publication};
use crate::runtime::RuntimeError;
use crate::runtime_measurements::{RuntimeMeasurements, RuntimeTiming};
use crate::simulation::GameSimulation;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Interval, MissedTickBehavior};

/// Paces a match at `tick_hz`, which the caller has checked to be non-zero. Its period is
/// what a late tick is measured against. Ticks missed by a busy server are skipped, not
/// caught up in a burst.
pub(crate) fn ticker(tick_hz: u16) -> Interval {
    let mut ticker = tokio::time::interval(Duration::from_micros(1_000_000 / u64::from(tick_hz)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker
}

/// Ticks the runtime and publishes each snapshot until the returned set is dropped. The
/// snapshot is encoded after the runtime lock is released.
pub(crate) fn spawn_tick_loop<S: GameSimulation>(
    state: ConnectionState<S>,
    tick_hz: u16,
) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let mut ticker = ticker(tick_hz);
        loop {
            let deadline = ticker.tick().await;
            if let Some(measurements) = &state.measurements {
                measurements.scheduled(deadline, ticker.period());
            }
            let (scope, snapshot) = {
                let mut runtime = state.lock_runtime().await;
                let snapshot = match runtime.advance_tick() {
                    Ok(snapshot) => snapshot,
                    Err(RuntimeError::Frozen) => continue,
                    Err(error) => {
                        eprintln!("authoritative tick failed: {error}");
                        continue;
                    }
                };
                let scope = runtime.snapshot_scope();
                (scope, snapshot)
            };
            match snapshot_publication(scope, snapshot, state.measurements.as_ref()) {
                Ok(publication) => {
                    RuntimeMeasurements::time(
                        state.measurements.as_ref(),
                        RuntimeTiming::SnapshotPublication,
                        || {
                            let _ = state.snapshots.send(publication);
                        },
                    );
                }
                Err(error) => eprintln!("snapshot encoding failed: {error}"),
            }
        }
    });
    tasks
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{MAX_CONCURRENT_CONTROL_HANDLERS, SNAPSHOT_CHANNEL_DEPTH};
    use crate::control::RejectControlService;
    use crate::runtime::MatchRuntime;
    use crate::world::DemoSimulation;
    use std::sync::Arc;
    use tokio::sync::{Mutex, Semaphore, broadcast};

    #[tokio::test]
    async fn dropping_tick_owner_closes_the_snapshot_source() {
        let (snapshots, mut published) = broadcast::channel(SNAPSHOT_CHANNEL_DEPTH);
        let (shutdown, _) = broadcast::channel(1);
        let state = ConnectionState {
            measurements: None,
            runtime: Arc::new(Mutex::new(MatchRuntime::new(DemoSimulation::new(), 10))),
            control: Arc::new(RejectControlService),
            control_handlers: Arc::new(Semaphore::new(MAX_CONCURRENT_CONTROL_HANDLERS)),
            snapshots,
            shutdown,
            admission_gate: None,
        };
        let ticks = spawn_tick_loop(state, 20);
        published.recv().await.unwrap();
        drop(ticks);
        tokio::time::timeout(Duration::from_secs(1), async {
            while published.recv().await.is_ok() {}
        })
        .await
        .expect("cancelled server must release its tick task and runtime");
    }
}
