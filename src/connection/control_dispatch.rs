//! Runs reliable control handlers off the async runtime, bounded and fenced by epoch.

use crate::control::{
    ControlContext, ControlService, ControlServiceError, ControlWireError, encode_control_response,
};
use crate::runtime::MatchRuntime;
use crate::runtime_measurements::{RuntimeMeasurements, RuntimeTiming};
use crate::simulation::GameSimulation;
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;

/// What one control request needs to reach the game's handler for its connection.
pub(crate) struct ControlDispatch<S> {
    pub(super) runtime: Arc<Mutex<MatchRuntime<S>>>,
    pub(super) context: ControlContext,
    pub(super) control: Arc<dyn ControlService>,
    pub(super) handlers: Arc<Semaphore>,
    pub(super) measurements: Option<RuntimeMeasurements>,
}

impl<S: GameSimulation> ControlDispatch<S> {
    pub(crate) async fn handle(
        self,
        payload: Vec<u8>,
    ) -> Result<Result<Vec<u8>, ControlServiceError>, String> {
        let Self {
            runtime,
            context,
            control,
            handlers,
            measurements,
        } = self;
        let waiting = measurements
            .as_ref()
            .map(|one| one.span(RuntimeTiming::ControlQueueWait));
        let handler_permit = handlers
            .acquire_owned()
            .await
            .map_err(|_| "reliable-control handler capacity closed".to_owned())?;
        drop(waiting);
        // Dropping the exchange aborts work still queued in the blocking pool.
        // Already-running handlers retain their permits until they actually exit.
        let mut handler = JoinSet::new();
        handler.spawn_blocking(move || {
            let _handler_permit = handler_permit;
            runtime
                .blocking_lock()
                .validate_connection(context.player_id, context.connection_epoch)
                .map_err(|error| error.to_string())?;
            // External work must not hold the authoritative runtime lock. Handlers
            // still use the epoch to fence external effects committed after dispatch.
            Ok(control.handle(context, &payload))
        });
        handler
            .join_next()
            .await
            .ok_or_else(|| "reliable-control handler was not spawned".to_owned())?
            .map_err(|error| format!("reliable-control handler task failed: {error}"))?
    }
}

/// The frame that answers a handled request. A refusal and a payload above the wire limit both
/// reject only this request; the connection stays open.
pub(crate) fn control_response(
    handled: Result<Vec<u8>, ControlServiceError>,
) -> Result<Vec<u8>, ControlWireError> {
    let accepted = match handled {
        Ok(payload) => {
            encode_control_response(true, &payload).map_err(|error| ("response", error.to_string()))
        }
        Err(error) => Err(("request", error.to_string())),
    };
    accepted.or_else(|(refused, error)| {
        eprintln!("reliable-control {refused} rejected: {error}");
        encode_control_response(false, b"")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::RECONNECT_TOKEN_BYTES;
    use crate::session::ReconnectToken;
    use crate::world::DemoSimulation;
    use tokio::task::spawn_blocking;

    #[derive(Default)]
    struct CountingControl(std::sync::atomic::AtomicUsize);

    impl ControlService for CountingControl {
        fn handle(
            &self,
            _context: ControlContext,
            payload: &[u8],
        ) -> Result<Vec<u8>, ControlServiceError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(payload.to_vec())
        }
    }

    #[tokio::test]
    async fn queued_control_rechecks_epoch_after_capacity_becomes_available() {
        let mut runtime = MatchRuntime::new(DemoSimulation::new(), 10);
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let runtime = Arc::new(Mutex::new(runtime));
        let control = Arc::new(CountingControl::default());
        let capacity = Arc::new(Semaphore::new(0));
        let pending = ControlDispatch {
            runtime: Arc::clone(&runtime),
            context: ControlContext {
                player_id: lease.player_id,
                connection_epoch: lease.connection_epoch,
            },
            control: control.clone(),
            handlers: Arc::clone(&capacity),
            measurements: None,
        }
        .handle(b"old request".to_vec());
        tokio::pin!(pending);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(pending.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;

        let replacement = {
            let mut runtime = runtime.lock().await;
            assert!(runtime.disconnect(lease.player_id, lease.connection_epoch));
            runtime
                .reconnect(
                    lease.reconnect_token,
                    ReconnectToken([2; RECONNECT_TOKEN_BYTES]),
                )
                .unwrap()
        };
        capacity.add_permits(1);
        assert!(
            pending.await.is_err(),
            "a queued request from the old epoch executed"
        );
        assert_eq!(control.0.load(std::sync::atomic::Ordering::SeqCst), 0);

        let response = ControlDispatch {
            runtime,
            context: ControlContext {
                player_id: replacement.player_id,
                connection_epoch: replacement.connection_epoch,
            },
            control: control.clone(),
            handlers: capacity,
            measurements: None,
        }
        .handle(b"current request".to_vec())
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response, b"current request");
        assert_eq!(control.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn cancelled_control_does_not_execute_from_blocking_queue() {
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        executor.block_on(async {
            let (release, held) = tokio::sync::oneshot::channel::<()>();
            let blocker = spawn_blocking(move || held.blocking_recv().unwrap());
            let mut runtime = MatchRuntime::new(DemoSimulation::new(), 10);
            let lease = runtime
                .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
                .unwrap();
            let control = Arc::new(CountingControl::default());
            let capacity = Arc::new(Semaphore::new(1));
            {
                let pending = ControlDispatch {
                    runtime: Arc::new(Mutex::new(runtime)),
                    context: ControlContext {
                        player_id: lease.player_id,
                        connection_epoch: lease.connection_epoch,
                    },
                    control: control.clone(),
                    handlers: Arc::clone(&capacity),
                    measurements: None,
                }
                .handle(vec![]);
                tokio::pin!(pending);
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(pending.as_mut(), cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            }
            release.send(()).unwrap();
            blocker.await.unwrap();
            // A sentinel completes after the queued blocking work is processed.
            spawn_blocking(|| ()).await.unwrap();
            assert_eq!(control.0.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(capacity.available_permits(), 1);
        });
    }

    struct BlockingControl {
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl ControlService for BlockingControl {
        fn handle(
            &self,
            _context: ControlContext,
            _payload: &[u8],
        ) -> Result<Vec<u8>, ControlServiceError> {
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            self.release
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .blocking_recv()
                .unwrap();
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn running_control_retains_capacity_without_blocking_authoritative_ticks() {
        let mut runtime = MatchRuntime::new(DemoSimulation::new(), 10);
        let lease = runtime
            .admit(ReconnectToken([1; RECONNECT_TOKEN_BYTES]))
            .unwrap();
        let runtime = Arc::new(Mutex::new(runtime));
        let capacity = Arc::new(Semaphore::new(1));
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        {
            let pending = ControlDispatch {
                runtime: Arc::clone(&runtime),
                context: ControlContext {
                    player_id: lease.player_id,
                    connection_epoch: lease.connection_epoch,
                },
                control: Arc::new(BlockingControl {
                    entered: std::sync::Mutex::new(Some(entered)),
                    release: std::sync::Mutex::new(Some(held)),
                }),
                handlers: Arc::clone(&capacity),
                measurements: None,
            }
            .handle(vec![]);
            tokio::pin!(pending);
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(pending.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            started.await.unwrap();
        }
        // The exchange is cancelled, but the synchronous handler is still running.
        assert_eq!(capacity.available_permits(), 0);
        assert_eq!(runtime.try_lock().unwrap().advance_tick().unwrap().tick, 1);
        release.send(()).unwrap();
        let _released = capacity.acquire().await.unwrap();
    }
}
