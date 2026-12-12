use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::error::StatsigError;
use crate::evaluations::evaluations_store::{EvaluationLookup, SharedClientState};
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, LayerEvaluation,
};
use crate::event::{ExposureTrigger, QueuedEvent};
use crate::internal::client_lifecycle::ClientLifecycle;
use crate::internal::client_runtime::ClientRuntime;
use crate::internal::stable_id::StableIdResolver;
use crate::internal::start_once::StartOnce;
use crate::options::StatsigOptions;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

use super::pending_exposures::{ExpoRecordResult, PendingExposureStore};
use super::{EventLoggerHandle, EventLoggerWorker, WorkerCommand};

/// Client-owned handle for starting, using, and stopping the event logging worker.
pub(crate) struct EventLogger {
    abandoned: AtomicBool,
    lifecycle: Arc<ClientLifecycle>,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    options: Arc<StatsigOptions>,
    state: SharedClientState,
    stable_id: Arc<StableIdResolver>,
    started: StartOnce<StartedEventLogger>,
    worker_handle: Arc<OnceLock<EventLoggerHandle>>,
    shutdown_command_started: AtomicBool,
    pending_expo_store: Arc<PendingExposureStore>,
    batch_size: usize,
}

struct StartedEventLogger {
    worker_handle: EventLoggerHandle,
    completion: Arc<AtomicBool>,
    task_handle: JoinHandle<()>,
}

impl EventLogger {
    /// Creates a lightweight event logger facade without starting background work.
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
        state: &SharedClientState,
        stable_id: &Arc<StableIdResolver>,
        lifecycle: &Arc<ClientLifecycle>,
    ) -> Self {
        let pending_exposures = Arc::new(PendingExposureStore::new_pre_start_for_options(
            options.as_ref(),
        ));
        let batch_size = options.event_logging.batch_size.max(1);
        Self {
            abandoned: AtomicBool::new(false),
            lifecycle: Arc::clone(lifecycle),
            sdk_key: Arc::clone(sdk_key),
            session_id: Arc::clone(session_id),
            options: Arc::clone(options),
            state: Arc::clone(state),
            stable_id: Arc::clone(stable_id),
            started: StartOnce::new(),
            worker_handle: Arc::new(OnceLock::new()),
            shutdown_command_started: AtomicBool::new(false),
            pending_expo_store: pending_exposures,
            batch_size,
        }
    }

    /// Starts the event logging worker if it has not already been started.
    pub(crate) fn start(&self, runtime: &ClientRuntime) -> Result<(), StatsigError> {
        if self.lifecycle.is_shutdown_started() {
            return Err(StatsigError::Mailbox);
        }

        self.started
            .get_or_try_init(|| self.start_worker(runtime))?;
        Ok(())
    }

    pub(crate) fn begin_shutdown(&self) -> bool {
        self.lifecycle.begin_shutdown()
    }

    /// Returns true after the event logger worker has started.
    pub(crate) fn has_started(&self) -> bool {
        self.started.get().is_some()
    }

    /// Queues an event without blocking the caller when the worker channel is full.
    pub(crate) fn enqueue(&self, event: QueuedEvent) {
        if self.lifecycle.is_shutdown_started() {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.try_enqueue_event(event);
            return;
        }

        self.pending_expo_store
            .insert_custom_event(event.into_statsig_event());
    }

    /// Tries to record a gate exposure or non-exposed check according to evaluation options.
    pub(crate) fn try_record_gate_expo(
        &self,
        operation: &'static str,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
    ) {
        if self.lifecycle.warn_after_shutdown(
            operation,
            "returning cached evaluation and skipping exposure logging",
        ) {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.schedule_fast_flush_after_first_enqueue_attempt();
        }

        if self
            .pending_expo_store
            .try_record_gate_expo(user, name, lookup, trigger)
            == ExpoRecordResult::Recorded
        {
            self.wake_worker_if_pending_exposures_reached_batch_size();
        }
    }

    /// Tries to record a dynamic config exposure or non-exposed check according to options.
    pub(crate) fn try_record_dynamic_config_expo(
        &self,
        operation: &'static str,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) {
        if self.lifecycle.warn_after_shutdown(
            operation,
            "returning cached evaluation and skipping exposure logging",
        ) {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.schedule_fast_flush_after_first_enqueue_attempt();
        }

        if self
            .pending_expo_store
            .try_record_dynamic_config_expo(user, name, lookup, trigger)
            == ExpoRecordResult::Recorded
        {
            self.wake_worker_if_pending_exposures_reached_batch_size();
        }
    }

    /// Tries to record an experiment exposure or non-exposed check according to evaluation options.
    pub(crate) fn try_record_experiment_expo(
        &self,
        operation: &'static str,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) {
        if self.lifecycle.warn_after_shutdown(
            operation,
            "returning cached evaluation and skipping exposure logging",
        ) {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.schedule_fast_flush_after_first_enqueue_attempt();
        }

        if self
            .pending_expo_store
            .try_record_experiment_expo(user, name, lookup, trigger)
            == ExpoRecordResult::Recorded
        {
            self.wake_worker_if_pending_exposures_reached_batch_size();
        }
    }

    /// Tries to record a layer lookup as a non-exposed check.
    pub(crate) fn try_record_layer_non_exposed_check(
        &self,
        operation: &'static str,
        name: &StatsigName,
    ) {
        self.try_record_non_exposed_check(operation, name);
    }

    /// Tries to record a lookup as a non-exposed check.
    pub(crate) fn try_record_non_exposed_check(&self, operation: &'static str, name: &StatsigName) {
        if self.lifecycle.warn_after_shutdown(
            operation,
            "returning cached evaluation and skipping exposure logging",
        ) {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.schedule_fast_flush_after_first_enqueue_attempt();
        }

        self.pending_expo_store.try_record_non_exposure_check(name);
    }

    /// Tries to record a successful layer parameter read as a layer exposure.
    pub(crate) fn try_record_layer_param_expo(
        &self,
        operation: &'static str,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<LayerEvaluation>,
        parameter_name: &StatsigName,
        trigger: ExposureTrigger,
    ) {
        if !trigger.should_record_exposure() {
            return;
        }

        if self.lifecycle.warn_after_shutdown(
            operation,
            "returning cached layer parameter and skipping exposure logging",
        ) {
            return;
        }

        if let Some(handle) = self.running_handle() {
            handle.schedule_fast_flush_after_first_enqueue_attempt();
        }

        if self.pending_expo_store.try_record_layer_param_expo(
            user,
            name,
            lookup,
            parameter_name,
            trigger,
        ) == ExpoRecordResult::Recorded
        {
            self.wake_worker_if_pending_exposures_reached_batch_size();
        }
    }

    /// Requests a manual flush and resolves with the number of flushed events.
    pub(crate) async fn flush(&self) -> Result<usize, StatsigError> {
        let handle = match self.running_handle() {
            Some(handle) => handle,
            None if self.started.get().is_none() => {
                return Err(StatsigError::EventLoggerNotStarted);
            }
            None => return Err(StatsigError::Mailbox),
        };

        handle.flush().await
    }

    /// Stops the worker and waits for shutdown handling to finish.
    pub(crate) async fn shutdown(&self) -> Result<(), StatsigError> {
        self.lifecycle.begin_shutdown();
        if self.shutdown_command_started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        let Some(started) = self.started.get() else {
            self.pending_expo_store.clear();
            return Ok(());
        };

        started.worker_handle.shutdown().await
    }

    /// Signals shutdown without awaiting the async shutdown result.
    pub(crate) fn shutdown_in_background(&self) {
        self.lifecycle.begin_shutdown();
        if self.shutdown_command_started.swap(true, Ordering::AcqRel) {
            return;
        }

        let Some(started) = self.started.get() else {
            self.pending_expo_store.clear();
            return;
        };

        started.worker_handle.shutdown_in_background();
    }

    /// Abandons the worker without asking it to run shutdown cleanup.
    pub(crate) fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.lifecycle.begin_shutdown();
        self.shutdown_command_started.store(true, Ordering::Release);
        if let Some(started) = self.started.get() {
            started.task_handle.abort();
        }
    }

    /// Blocks the current thread until the worker has left its run loop.
    pub(crate) fn wait_for_completion(&self) {
        if self.abandoned.load(Ordering::Acquire) {
            return;
        }

        let Some(started) = self.started.get() else {
            return;
        };

        while !started.completion.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn start_worker(&self, runtime: &ClientRuntime) -> Result<StartedEventLogger, StatsigError> {
        self.pending_expo_store
            .promote_capacity_for_options(self.options.as_ref());

        let worker = EventLoggerWorker::new_with_pending_exposures(
            &self.sdk_key,
            &self.session_id,
            &self.options,
            &self.state,
            &self.stable_id,
            &self.pending_expo_store,
        );
        let spawned_worker = worker.spawn(runtime.handle()?);
        let started = StartedEventLogger {
            worker_handle: spawned_worker.worker_handle,
            completion: spawned_worker.completion,
            task_handle: spawned_worker.task_handle,
        };
        let _ = self.worker_handle.set(started.worker_handle.clone());
        self.schedule_startup_flush_if_pending(&started.worker_handle);

        Ok(started)
    }

    fn schedule_startup_flush_if_pending(&self, handle: &EventLoggerHandle) {
        if self.pending_expo_store.is_empty() {
            return;
        }

        handle.schedule_fast_flush_after_first_enqueue_attempt();
        self.wake_worker_if_pending_exposures_reached_batch_size();
    }

    fn running_handle(&self) -> Option<&EventLoggerHandle> {
        if self.lifecycle.is_shutdown_started() {
            return None;
        }

        self.worker_handle.get()
    }

    fn wake_worker_if_pending_exposures_reached_batch_size(&self) {
        if !self.pending_expo_store.should_wake_worker(self.batch_size) {
            return;
        }

        let Some(handle) = self.running_handle() else {
            return;
        };

        handle.try_send_command(WorkerCommand::Wake);
    }
}
