use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, watch};
use tokio::time::Interval;
use tracing::debug;

use crate::error::StatsigError;
use crate::internal::error_observer::{ErrorObserver, sdk_err};
use crate::options::ShutdownStrategy;

use super::EventLoggerWorker;
use super::event_flush_coordinator::EventFlushCompletion;
use super::handle::{EventLoggerHandle, SpawnedEventLoggerWorker, WorkerCommand, WorkerReply};
type EventFlushCompletionSender = mpsc::Sender<EventFlushCompletion>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerLoopAction {
    Continue,
    Stop,
}

struct WorkerLoopState {
    receiver: mpsc::Receiver<WorkerCommand>,
    shutdown: watch::Receiver<bool>,
    event_flush_tx: EventFlushCompletionSender,
    event_flush_rx: mpsc::Receiver<EventFlushCompletion>,
    flush_interval: Interval,
}

impl WorkerLoopState {
    fn new(
        receiver: mpsc::Receiver<WorkerCommand>,
        shutdown: watch::Receiver<bool>,
        event_logger_channel_capacity: usize,
        scheduled_flush_tick_interval: Duration,
    ) -> Self {
        let (event_flush_tx, event_flush_rx) = mpsc::channel(event_logger_channel_capacity);

        Self {
            receiver,
            shutdown,
            event_flush_tx,
            event_flush_rx,
            flush_interval: tokio::time::interval(scheduled_flush_tick_interval),
        }
    }

    async fn skip_initial_flush_tick(&mut self) {
        let _ = self.flush_interval.tick().await;
    }
}

impl EventLoggerWorker {
    /// Spawns this worker on the supplied Tokio runtime.
    pub(crate) fn spawn(self, runtime_handle: Handle) -> SpawnedEventLoggerWorker {
        self.spawn_on_runtime_handle(runtime_handle)
    }

    /// Runs the event logging command loop until shutdown or channel closure.
    pub(crate) async fn run(
        mut self,
        receiver: mpsc::Receiver<WorkerCommand>,
        shutdown: watch::Receiver<bool>,
    ) {
        let event_logger_channel_capacity = self.options.log_event_worker_channel_capacity();
        let scheduled_flush_tick_interval = self
            .flush_coordinator
            .event_flush_planner
            .scheduled_flush_tick_interval();
        let mut loop_state = WorkerLoopState::new(
            receiver,
            shutdown,
            event_logger_channel_capacity,
            scheduled_flush_tick_interval,
        );
        loop_state.skip_initial_flush_tick().await;

        if self.run_startup_phase(&mut loop_state).await == WorkerLoopAction::Stop {
            return;
        }

        loop {
            let action = self.run_once(&mut loop_state).await;

            if action == WorkerLoopAction::Stop {
                break;
            }
        }
    }

    /// Applies one worker command and kicks off any resulting flush work.
    pub(crate) async fn handle_command(
        &mut self,
        command: WorkerCommand,
        event_flush_tx: &EventFlushCompletionSender,
    ) {
        match command {
            WorkerCommand::Wake => {
                if self.start_limit_flush_if_eligible() {
                    self.prepare_non_shutdown_flush_attempt_for_background()
                        .await;
                }
                self.drive_event_flushes(event_flush_tx).await;
            }
            WorkerCommand::FastFlush => {
                self.handle_fast_flush(event_flush_tx).await;
            }
            WorkerCommand::FlushEvents { reply } => {
                if let Err(error) = self.prepare_non_shutdown_flush_attempt().await {
                    let _ = reply.send(Err(error));
                    return;
                }
                self.handle_flush_events(reply);
                self.drive_event_flushes(event_flush_tx).await;
            }
            WorkerCommand::Shutdown { .. } => {}
        }
    }

    async fn run_startup_phase(&mut self, loop_state: &mut WorkerLoopState) -> WorkerLoopAction {
        loop {
            if *loop_state.shutdown.borrow() {
                return self.shutdown_from_loop(loop_state).await;
            }

            match loop_state.receiver.try_recv() {
                Ok(command) => {
                    let action = self.handle_worker_command(command, loop_state).await;
                    if action == WorkerLoopAction::Stop {
                        return action;
                    }
                }
                Err(TryRecvError::Empty) => {
                    return WorkerLoopAction::Continue;
                }
                Err(TryRecvError::Disconnected) => {
                    return self.shutdown_from_loop(loop_state).await;
                }
            }
        }
    }

    async fn run_once(&mut self, loop_state: &mut WorkerLoopState) -> WorkerLoopAction {
        if *loop_state.shutdown.borrow() {
            return self.shutdown_from_loop(loop_state).await;
        }

        tokio::select! {
            _ = loop_state.flush_interval.tick() => {
                self.handle_flush_tick(loop_state).await
            }
            shutdown_result = loop_state.shutdown.changed() => {
                self.handle_shutdown_signal(shutdown_result, loop_state).await
            }
            flush_completion = loop_state.event_flush_rx.recv() => {
                self.handle_event_flush_result(flush_completion, loop_state).await
            }
            command = loop_state.receiver.recv() => {
                self.handle_command_result(command, loop_state).await
            }
        }
    }

    async fn handle_flush_tick(&mut self, loop_state: &mut WorkerLoopState) -> WorkerLoopAction {
        self.handle_scheduled_flush(&loop_state.event_flush_tx)
            .await;
        WorkerLoopAction::Continue
    }

    async fn handle_scheduled_flush(&mut self, event_flush_tx: &EventFlushCompletionSender) {
        if self.start_scheduled_flush_if_eligible() {
            self.prepare_non_shutdown_flush_attempt_for_background()
                .await;
        }
        self.drive_event_flushes(event_flush_tx).await;
    }

    async fn handle_shutdown_signal(
        &mut self,
        shutdown_result: Result<(), watch::error::RecvError>,
        loop_state: &mut WorkerLoopState,
    ) -> WorkerLoopAction {
        if shutdown_result.is_ok() && !*loop_state.shutdown.borrow() {
            return WorkerLoopAction::Continue;
        }

        self.shutdown_from_loop(loop_state).await
    }

    async fn handle_event_flush_result(
        &mut self,
        flush_completion: Option<EventFlushCompletion>,
        loop_state: &mut WorkerLoopState,
    ) -> WorkerLoopAction {
        let Some(flush_completion) = flush_completion else {
            return self.shutdown_from_loop(loop_state).await;
        };

        self.handle_event_flush_completion(flush_completion);
        if self.start_limit_flush_if_eligible() {
            self.prepare_non_shutdown_flush_attempt_for_background()
                .await;
        }
        self.drive_event_flushes(&loop_state.event_flush_tx).await;
        WorkerLoopAction::Continue
    }

    async fn handle_command_result(
        &mut self,
        command: Option<WorkerCommand>,
        loop_state: &mut WorkerLoopState,
    ) -> WorkerLoopAction {
        let Some(command) = command else {
            return self.shutdown_from_loop(loop_state).await;
        };

        self.handle_worker_command(command, loop_state).await
    }

    async fn handle_worker_command(
        &mut self,
        command: WorkerCommand,
        loop_state: &mut WorkerLoopState,
    ) -> WorkerLoopAction {
        match command {
            WorkerCommand::Shutdown { reply } => self.shutdown_with_reply(reply, loop_state).await,
            command => {
                self.handle_command(command, &loop_state.event_flush_tx)
                    .await;
                WorkerLoopAction::Continue
            }
        }
    }

    async fn shutdown_from_loop(&mut self, loop_state: &mut WorkerLoopState) -> WorkerLoopAction {
        if let Err(error) = self
            .begin_shutdown(
                &mut loop_state.receiver,
                &mut loop_state.event_flush_rx,
                &loop_state.event_flush_tx,
            )
            .await
        {
            sdk_err!(
                bind = self,
                statsig_error = error;
                "Statsig event logger worker shutdown failed"
            );
        }

        WorkerLoopAction::Stop
    }

    async fn shutdown_with_reply(
        &mut self,
        reply: WorkerReply<()>,
        loop_state: &mut WorkerLoopState,
    ) -> WorkerLoopAction {
        let result = self
            .begin_shutdown(
                &mut loop_state.receiver,
                &mut loop_state.event_flush_rx,
                &loop_state.event_flush_tx,
            )
            .await;
        let _ = reply.send(result);

        WorkerLoopAction::Stop
    }

    async fn prepare_non_shutdown_flush_attempt_for_background(&mut self) {
        if let Err(error) = self.drain_adapter_backlog().await {
            sdk_err!(
                bind = self,
                statsig_error = error;
                "failed to drain Statsig event backlog"
            );
        }
    }

    async fn prepare_non_shutdown_flush_attempt(&mut self) -> Result<(), StatsigError> {
        self.drain_adapter_backlog().await
    }

    async fn drain_adapter_backlog(&self) -> Result<(), StatsigError> {
        if !self.options.disable_all_logging {
            ErrorObserver::flush_pending_unassigned_sdk_errors();
        }
        let stable_id = self.refresh_stable_id_from_current_user().await;
        self.flush_coordinator
            .event_flush_planner
            .drain_adapter_backlog(stable_id.as_ref())
            .await
    }

    async fn handle_fast_flush(&mut self, event_flush_tx: &EventFlushCompletionSender) {
        if self.flush_coordinator.manual_flushes.has_active() {
            return;
        }

        if self.start_fast_flush() {
            self.prepare_non_shutdown_flush_attempt_for_background()
                .await;
        }
        self.drive_event_flushes(event_flush_tx).await;
    }

    /// Closes command intake and applies the configured shutdown strategy.
    async fn begin_shutdown(
        &mut self,
        receiver: &mut mpsc::Receiver<WorkerCommand>,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
        event_flush_tx: &EventFlushCompletionSender,
    ) -> Result<(), StatsigError> {
        debug!(
            pending_event_count = self
                .flush_coordinator
                .event_flush_planner
                .pending_event_count()
                + self.pending_expo_store.pending_event_count(),
            in_flight_event_batch_count = self.flush_coordinator.in_flight_flushes.len(),
            "Statsig event logger worker received shutdown request"
        );

        receiver.close();
        self.reject_buffered_commands(receiver);
        self.drain_buffered_event_flush_completions(event_flush_rx);

        match self.options.event_logging.shutdown_strategy {
            ShutdownStrategy::AttemptFlush => {
                self.finish_active_event_flushes(event_flush_rx, event_flush_tx)
                    .await;
                self.flush_events_for_shutdown().await
            }
            ShutdownStrategy::Store => self.store_pending_events_for_shutdown(event_flush_rx).await,
            ShutdownStrategy::DropEvents => {
                self.drop_pending_events_for_shutdown(event_flush_rx).await;
                Ok(())
            }
        }
    }

    /// Drains queued commands after shutdown begins and replies to waiting callers.
    fn reject_buffered_commands(&mut self, receiver: &mut mpsc::Receiver<WorkerCommand>) {
        loop {
            match receiver.try_recv() {
                Ok(command) => match command {
                    WorkerCommand::Wake => {}
                    WorkerCommand::FastFlush => {}
                    WorkerCommand::FlushEvents { reply } => {
                        let _ = reply.send(Err(StatsigError::Mailbox));
                    }
                    WorkerCommand::Shutdown { reply } => {
                        let _ = reply.send(Ok(()));
                    }
                },
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return,
            }
        }
    }

    /// Applies any flush completions already received before shutdown handling continues.
    fn drain_buffered_event_flush_completions(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) {
        loop {
            match event_flush_rx.try_recv() {
                Ok(completion) => self.handle_event_flush_completion(completion),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return,
            }
        }
    }

    /// Waits for queued and in-flight flushes to settle before an attempt-flush shutdown.
    async fn finish_active_event_flushes(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
        event_flush_tx: &EventFlushCompletionSender,
    ) {
        self.drive_event_flushes(event_flush_tx).await;

        while self.has_pending_event_flush_work() {
            let completion = match event_flush_rx.recv().await {
                Some(completion) => completion,
                None => return,
            };

            self.handle_event_flush_completion(completion);
            self.drive_event_flushes(event_flush_tx).await;
        }
    }

    /// Allocates worker channels and schedules the worker future on the runtime.
    fn spawn_on_runtime_handle(self, runtime_handle: Handle) -> SpawnedEventLoggerWorker {
        debug!("starting Statsig event logger worker on provided Tokio runtime");
        let event_logger_channel_capacity = self.options.log_event_worker_channel_capacity();
        let pending_events = Arc::clone(&self.pending_expo_store);
        let batch_size = self.options.event_logging.batch_size.max(1);
        let fast_flush_disabled = self.options.event_logging.disable_fast_flush;
        let (sender, receiver) = tokio::sync::mpsc::channel(event_logger_channel_capacity);
        let (shutdown_sender, shutdown_receiver) = watch::channel(false);
        let handle = EventLoggerHandle::new(
            sender,
            shutdown_sender,
            pending_events,
            runtime_handle.clone(),
            fast_flush_disabled,
            batch_size,
            event_logger_channel_capacity,
        );
        let completion = Arc::new(AtomicBool::new(false));
        let completion_signal = Arc::clone(&completion);

        let task_handle = runtime_handle.spawn(async move {
            self.run(receiver, shutdown_receiver).await;
            completion_signal.store(true, Ordering::Release);
        });

        SpawnedEventLoggerWorker {
            worker_handle: handle,
            completion,
            task_handle,
        }
    }
}

#[cfg(test)]
impl EventLoggerWorker {
    pub(crate) async fn handle_scheduled_flush_for_test(
        &mut self,
        event_flush_tx: &EventFlushCompletionSender,
    ) {
        self.handle_scheduled_flush(event_flush_tx).await;
    }
}
