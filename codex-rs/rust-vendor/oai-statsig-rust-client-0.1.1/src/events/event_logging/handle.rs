use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use crate::error::StatsigError;
use crate::event::QueuedEvent;

use super::pending_exposures::PendingExposureStore;

const FAST_FLUSH_DELAY: Duration = Duration::from_millis(200);

/// Handles returned after the worker is spawned.
pub(crate) struct SpawnedEventLoggerWorker {
    pub(crate) worker_handle: EventLoggerHandle,
    pub(crate) completion: Arc<AtomicBool>,
    pub(crate) task_handle: JoinHandle<()>,
}

pub(crate) type WorkerReply<T> = oneshot::Sender<Result<T, StatsigError>>;

/// Commands accepted by the event logging worker.
pub(crate) enum WorkerCommand {
    Wake,
    FastFlush,
    FlushEvents { reply: WorkerReply<usize> },
    Shutdown { reply: WorkerReply<()> },
}

impl WorkerCommand {
    /// Returns a stable label for diagnostics when a command cannot be delivered.
    fn kind(&self) -> &'static str {
        match self {
            Self::Wake => "wake",
            Self::FastFlush => "fast_flush",
            Self::FlushEvents { .. } => "flush_events",
            Self::Shutdown { .. } => "shutdown",
        }
    }
}

/// Send-side handle used by the client facade to communicate with the worker.
#[derive(Clone)]
pub(crate) struct EventLoggerHandle {
    sender: mpsc::Sender<WorkerCommand>,
    shutdown: watch::Sender<bool>,
    pending_events: Arc<PendingExposureStore>,
    runtime_handle: Handle,
    fast_flush_scheduled: Arc<AtomicBool>,
    fast_flush_disabled: bool,
    creation_time: Instant,
    batch_size: usize,
    command_channel_capacity: usize,
}

impl EventLoggerHandle {
    /// Creates a handle over the worker command and shutdown channels.
    pub(crate) fn new(
        sender: mpsc::Sender<WorkerCommand>,
        shutdown: watch::Sender<bool>,
        pending_events: Arc<PendingExposureStore>,
        runtime_handle: Handle,
        fast_flush_disabled: bool,
        batch_size: usize,
        command_channel_capacity: usize,
    ) -> Self {
        Self {
            sender,
            shutdown,
            pending_events,
            runtime_handle,
            fast_flush_scheduled: Arc::new(AtomicBool::new(false)),
            fast_flush_disabled,
            creation_time: Instant::now(),
            batch_size,
            command_channel_capacity,
        }
    }

    /// Queues an event in the shared pending store and wakes the worker when a full batch is likely.
    pub(crate) fn try_enqueue_event(&self, event: QueuedEvent) {
        self.schedule_fast_flush_after_first_enqueue_attempt();

        let statsig_event = event.into_statsig_event();

        if !self.pending_events.insert_custom_event(statsig_event) {
            return;
        }

        if self.pending_events.should_wake_worker(self.batch_size) {
            self.try_send_command(WorkerCommand::Wake);
        }
    }

    /// Sends a manual-flush command and waits for the worker's result.
    pub(crate) async fn flush(&self) -> Result<usize, StatsigError> {
        let (reply, response) = oneshot::channel();
        self.send_command(WorkerCommand::FlushEvents { reply })
            .await?;

        Self::await_reply(response).await
    }

    /// Sends a shutdown command and waits for the worker's shutdown result.
    pub(crate) async fn shutdown(&self) -> Result<(), StatsigError> {
        let (reply, response) = oneshot::channel();
        self.send_command(WorkerCommand::Shutdown { reply }).await?;

        Self::await_reply(response).await
    }

    /// Signals shutdown through the watch channel without waiting for completion.
    pub(crate) fn shutdown_in_background(&self) {
        let _ = self.shutdown.send(true);
    }

    /// Attempts to enqueue a command immediately, logging and dropping it if delivery is impossible.
    pub(crate) fn try_send_command(&self, command: WorkerCommand) {
        match self.sender.try_send(command) {
            Ok(()) => {}
            Err(TrySendError::Full(command)) => {
                warn!(
                    command = command.kind(),
                    capacity = self.command_channel_capacity,
                    "Statsig event logger queue full; dropping command"
                );
            }
            Err(TrySendError::Closed(command)) => {
                warn!(
                    command = command.kind(),
                    "Statsig event logger stopped; dropping command"
                );
            }
        }
    }

    /// Schedules one fast background flush after the first event-recording attempt.
    pub(crate) fn schedule_fast_flush_after_first_enqueue_attempt(&self) {
        if self.fast_flush_disabled {
            return;
        }
        if self.fast_flush_scheduled.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.creation_time.elapsed() > FAST_FLUSH_DELAY {
            return;
        }

        let handle = self.clone();
        let mut shutdown = self.shutdown.subscribe();
        let _fast_flush_task = self.runtime_handle.spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(FAST_FLUSH_DELAY) => {
                    if !*shutdown.borrow() {
                        handle.try_send_command(WorkerCommand::FastFlush);
                    }
                }
                _ = shutdown.changed() => {}
            }
        });
    }

    /// Sends a command through the async command channel and reports closed channels as mailbox errors.
    async fn send_command(&self, command: WorkerCommand) -> Result<(), StatsigError> {
        self.sender
            .send(command)
            .await
            .map_err(|_| StatsigError::Mailbox)
    }

    /// Converts a dropped worker reply into the mailbox error used by client-facing calls.
    async fn await_reply<T>(
        response: oneshot::Receiver<Result<T, StatsigError>>,
    ) -> Result<T, StatsigError> {
        match response.await {
            Ok(result) => result,
            Err(_) => Err(StatsigError::Mailbox),
        }
    }
}
