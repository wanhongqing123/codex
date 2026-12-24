use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use tokio::runtime::{Builder, Handle};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle as TokioJoinHandle;
use tokio::time::Instant;

use crate::error::StatsigError;
use crate::internal::error_observer::{ErrorObserver, sdk_error_unassigned};
use crate::internal::start_once::StartOnce;
use crate::options::StatsigOptions;

pub(crate) struct ClientRuntime {
    abandoned: AtomicBool,
    options: Arc<StatsigOptions>,
    runtime_handle: Option<Handle>,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    started: StartOnce<StartedClientRuntime>,
}

struct StartedClientRuntime {
    handle: Handle,
    shutdown: Option<watch::Sender<bool>>,
    thread_completed: Option<Arc<AtomicBool>>,
}

impl ClientRuntime {
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
    ) -> Self {
        Self {
            abandoned: AtomicBool::new(false),
            options: Arc::clone(options),
            runtime_handle: options.runtime_handle(),
            sdk_key: Arc::clone(sdk_key),
            session_id: Arc::clone(session_id),
            started: StartOnce::new(),
        }
    }

    pub(crate) fn start(&self) -> Result<(), StatsigError> {
        if self.abandoned.load(Ordering::Acquire) {
            return Err(StatsigError::Mailbox);
        }

        self.started.get_or_try_init(|| {
            let started = StartedClientRuntime::new(self.runtime_handle.clone())?;
            ErrorObserver::register_sdk_err_context(
                &self.sdk_key,
                &self.session_id,
                &self.options,
                started.handle(),
            );
            Ok(started)
        })?;
        Ok(())
    }

    pub(crate) fn handle(&self) -> Result<Handle, StatsigError> {
        self.start()?;
        let started = self.started_runtime()?;
        Ok(started.handle())
    }

    pub(crate) fn is_owned(&self) -> bool {
        self.started
            .get()
            .is_some_and(StartedClientRuntime::is_owned)
    }

    pub(crate) fn spawn<F>(&self, future: F) -> Result<TokioJoinHandle<F::Output>, StatsigError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Ok(self.handle()?.spawn(future))
    }

    pub(crate) fn timeout_at(
        &self,
        instant: Instant,
    ) -> Result<oneshot::Receiver<()>, StatsigError> {
        let (tx, rx) = oneshot::channel();
        self.spawn(async move {
            tokio::time::sleep_until(instant).await;
            let _ = tx.send(());
        })?;
        Ok(rx)
    }

    pub(crate) fn shutdown(&self) {
        if self.abandoned.load(Ordering::Acquire) {
            return;
        }

        if let Some(started) = self.started.get() {
            started.shutdown();
        }
    }

    pub(crate) fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
    }

    fn started_runtime(&self) -> Result<&StartedClientRuntime, StatsigError> {
        match self.started.get() {
            Some(started) => Ok(started),
            None => Err(StatsigError::LogEventWorkerStart),
        }
    }
}

impl Drop for ClientRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl StartedClientRuntime {
    fn new(runtime_handle: Option<Handle>) -> Result<Self, StatsigError> {
        match runtime_handle {
            Some(handle) => Ok(Self {
                handle,
                shutdown: None,
                thread_completed: None,
            }),
            None => Self::spawn_owned_runtime(),
        }
    }

    fn handle(&self) -> Handle {
        self.handle.clone()
    }

    fn is_owned(&self) -> bool {
        self.shutdown.is_some()
    }

    fn shutdown(&self) {
        if let Some(shutdown) = &self.shutdown {
            let _ = shutdown.send(true);
        }

        if let Some(thread_completed) = &self.thread_completed {
            while !thread_completed.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    fn spawn_owned_runtime() -> Result<Self, StatsigError> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let thread_completed = Arc::new(AtomicBool::new(false));
        let thread_completed_signal = Arc::clone(&thread_completed);

        thread::Builder::new()
            .name("statsig-client-runtime".to_string())
            .spawn(move || {
                let runtime = match Builder::new_current_thread().enable_all().build() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = tx.send(Err(StatsigError::BackgroundThread(error)));
                        thread_completed_signal.store(true, Ordering::Release);
                        return;
                    }
                };
                let (shutdown, mut shutdown_rx) = watch::channel(false);
                let handle = runtime.handle().clone();

                if tx.send(Ok((handle, shutdown))).is_err() {
                    sdk_error_unassigned!("failed to send Statsig client runtime handle");
                    thread_completed_signal.store(true, Ordering::Release);
                    return;
                }

                runtime.block_on(async {
                    while !*shutdown_rx.borrow() {
                        if shutdown_rx.changed().await.is_err() {
                            break;
                        }
                    }
                });
                thread_completed_signal.store(true, Ordering::Release);
            })
            .map_err(|error| {
                sdk_error_unassigned!(
                    error = error;
                    "failed to spawn Statsig client runtime thread"
                );
                StatsigError::BackgroundThread(error)
            })?;

        let (handle, shutdown) = rx.recv().map_err(|_| {
            sdk_error_unassigned!("Statsig client runtime did not start");
            StatsigError::LogEventWorkerStart
        })??;

        Ok(Self {
            handle,
            shutdown: Some(shutdown),
            thread_completed: Some(thread_completed),
        })
    }
}
