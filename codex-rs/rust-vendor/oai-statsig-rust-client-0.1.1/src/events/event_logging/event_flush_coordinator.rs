use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::debug;

use crate::StatsigEvent;
use crate::error::StatsigError;
use crate::events::event_logging::event_flush_planner::{
    EventBatchFlushResult, EventFlushPlanner, EventFlushType, FailedBatchFlush,
    StartedEventBatchFlush, TakenEventBatches,
};
use crate::events::event_logging::event_queue::EventBatch;
use crate::internal::error_observer::{impl_sdk_err_bindings, sdk_err};
use crate::options::StatsigOptions;

use super::EventLoggerWorker;
use super::handle::WorkerReply;

/// Completion message sent from a spawned flush task back to the worker loop.
pub(crate) struct EventFlushCompletion {
    pub(crate) batch_id: u64,
    pub(crate) result: EventBatchFlushResult,
}

/// Worker-owned ownership tag for a pending or running flush task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FlushOwner {
    Background,
    Limit(u64),
    Manual(u64),
}

/// A captured batch that is waiting for available flush-task capacity.
pub(crate) struct FlushJob {
    pub(crate) batch: EventBatch,
    pub(crate) owner: FlushOwner,
    pub(crate) flush_type: EventFlushType,
}

/// A limit flush snapshot that is still running or waiting to run.
pub(crate) struct ActiveLimitFlush {
    pub(crate) id: u64,
    pub(crate) outstanding_batch_ids: HashSet<u64>,
}

/// Caller-visible replies waiting on the same manual flush snapshot.
pub(crate) struct ManualFlushReplyGroup {
    replies: Vec<WorkerReply<usize>>,
}

impl ManualFlushReplyGroup {
    fn from_reply(reply: WorkerReply<usize>) -> Self {
        Self {
            replies: vec![reply],
        }
    }

    fn push(&mut self, reply: WorkerReply<usize>) {
        self.replies.push(reply);
    }

    fn len(&self) -> usize {
        self.replies.len()
    }

    fn send(self, outcome: &ManualFlushOutcome) {
        for reply in self.replies {
            let _ = reply.send(outcome.to_result());
        }
    }
}

/// Result shared by every caller waiting on one manual flush snapshot.
enum ManualFlushOutcome {
    Success {
        flushed_event_count: usize,
    },
    PartialFailure {
        flushed_event_count: usize,
        failed_event_count: usize,
        failed_batch_count: usize,
        error: String,
    },
    Mailbox,
    QueueFull {
        capacity: usize,
    },
}

impl ManualFlushOutcome {
    fn to_result(&self) -> Result<usize, StatsigError> {
        match self {
            Self::Success {
                flushed_event_count,
            } => Ok(*flushed_event_count),
            Self::PartialFailure {
                flushed_event_count,
                failed_event_count,
                failed_batch_count,
                error,
            } => Err(StatsigError::EventLogPartialFailure {
                flushed_event_count: *flushed_event_count,
                failed_event_count: *failed_event_count,
                failed_batch_count: *failed_batch_count,
                error: error.to_string(),
            }),
            Self::Mailbox => Err(StatsigError::Mailbox),
            Self::QueueFull { capacity } => Err(StatsigError::EventFlushQueueFull {
                capacity: *capacity,
            }),
        }
    }
}

/// One caller-visible manual flush snapshot.
pub(crate) struct ActiveManualFlush {
    pub(crate) id: u64,
    pub(crate) outstanding_batch_ids: HashSet<u64>,
    pub(crate) flushed_event_count: usize,
    pub(crate) failed_event_count: usize,
    pub(crate) failed_batch_count: usize,
    pub(crate) first_error: Option<String>,
    pub(crate) waiters: ManualFlushReplyGroup,
}

impl ActiveManualFlush {
    fn new(id: u64, waiters: ManualFlushReplyGroup) -> Self {
        Self {
            id,
            outstanding_batch_ids: HashSet::new(),
            flushed_event_count: 0,
            failed_event_count: 0,
            failed_batch_count: 0,
            first_error: None,
            waiters,
        }
    }

    fn into_outcome_and_waiters(self) -> (ManualFlushOutcome, ManualFlushReplyGroup) {
        let outcome = if self.failed_batch_count == 0 {
            ManualFlushOutcome::Success {
                flushed_event_count: self.flushed_event_count,
            }
        } else {
            let error = match self.first_error {
                Some(error) => error,
                None => "unknown event flush failure".to_string(),
            };
            ManualFlushOutcome::PartialFailure {
                flushed_event_count: self.flushed_event_count,
                failed_event_count: self.failed_event_count,
                failed_batch_count: self.failed_batch_count,
                error,
            }
        };

        (outcome, self.waiters)
    }
}

/// Coalesces and bounds manual flush callers while preserving snapshot order.
pub(crate) struct ManualFlushState {
    active: Option<ActiveManualFlush>,
    next_wave: Option<ManualFlushReplyGroup>,
    max_next_wave_waiters: usize,
}

impl ManualFlushState {
    pub(crate) fn has_active(&self) -> bool {
        self.active.is_some()
    }

    fn new(max_next_wave_waiters: usize) -> Self {
        Self {
            active: None,
            next_wave: None,
            max_next_wave_waiters: max_next_wave_waiters.max(1),
        }
    }

    fn accept(&mut self, reply: WorkerReply<usize>) -> Option<ManualFlushReplyGroup> {
        if self.active.is_none() {
            return Some(ManualFlushReplyGroup::from_reply(reply));
        }

        if let Some(next_wave) = self.next_wave.as_mut() {
            if next_wave.len() >= self.max_next_wave_waiters {
                let outcome = ManualFlushOutcome::QueueFull {
                    capacity: self.max_next_wave_waiters,
                };
                let _ = reply.send(outcome.to_result());
                return None;
            }

            next_wave.push(reply);
            return None;
        }

        self.next_wave = Some(ManualFlushReplyGroup::from_reply(reply));
        None
    }

    fn active_mut(&mut self, manual_id: u64) -> Option<&mut ActiveManualFlush> {
        self.active.as_mut().filter(|manual| manual.id == manual_id)
    }

    fn set_active(&mut self, manual: ActiveManualFlush) {
        self.active = Some(manual);
    }

    fn take_completed_active(&mut self) -> Option<ActiveManualFlush> {
        if !self
            .active
            .as_ref()
            .is_some_and(|manual| manual.outstanding_batch_ids.is_empty())
        {
            return None;
        }

        self.active.take()
    }

    fn take_next_wave(&mut self) -> Option<ManualFlushReplyGroup> {
        self.next_wave.take()
    }

    fn fail_all_for_shutdown(&mut self) {
        let outcome = ManualFlushOutcome::Mailbox;

        if let Some(manual) = self.active.take() {
            manual.waiters.send(&outcome);
        }

        if let Some(waiters) = self.next_wave.take() {
            waiters.send(&outcome);
        }
    }
}

/// Cancellation and join handles for a flush task currently running.
pub(crate) struct InFlightEventFlush {
    pub(crate) owner: FlushOwner,
    pub(crate) flush_type: EventFlushType,
    pub(crate) task_handle: Option<JoinHandle<()>>,
    pub(crate) cancel_tx: Option<oneshot::Sender<()>>,
}

impl Drop for InFlightEventFlush {
    fn drop(&mut self) {
        if let Some(cancel_tx) = self.cancel_tx.take() {
            let _ = cancel_tx.send(());
        }
        if let Some(task_handle) = self.task_handle.take() {
            task_handle.abort();
        }
    }
}

/// Worker-owned state for scheduling, tracking, and completing event flushes.
pub(crate) struct EventFlushCoordinator {
    pub(crate) event_flush_planner: EventFlushPlanner,
    pub(crate) pending_flush_jobs: VecDeque<FlushJob>,
    pub(crate) in_flight_flushes: HashMap<u64, InFlightEventFlush>,
    pub(crate) active_limit_flush: Option<ActiveLimitFlush>,
    pub(crate) manual_flushes: ManualFlushState,
    next_limit_flush_id: u64,
    next_manual_flush_id: u64,
}

impl EventFlushCoordinator {
    /// Creates a flush coordinator from SDK options and the SDK key used by the adapter.
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
    ) -> Self {
        Self {
            event_flush_planner: EventFlushPlanner::new(sdk_key, session_id, options),
            pending_flush_jobs: VecDeque::new(),
            in_flight_flushes: HashMap::new(),
            active_limit_flush: None,
            manual_flushes: ManualFlushState::new(options.log_event_worker_channel_capacity()),
            next_limit_flush_id: 1,
            next_manual_flush_id: 1,
        }
    }

    fn reserve_limit_flush_id(&mut self) -> u64 {
        let id = self.next_limit_flush_id;
        self.next_limit_flush_id = self.next_limit_flush_id.saturating_add(1);
        id
    }

    fn reserve_manual_flush_id(&mut self) -> u64 {
        let id = self.next_manual_flush_id;
        self.next_manual_flush_id = self.next_manual_flush_id.saturating_add(1);
        id
    }
}

impl_sdk_err_bindings!(EventFlushCoordinator, inherit = event_flush_planner);

impl EventLoggerWorker {
    /// Captures all currently full batches for a limit flush if backoff allows it.
    pub(crate) fn start_limit_flush_if_eligible(&mut self) -> bool {
        if self.flush_coordinator.manual_flushes.has_active()
            || self.flush_coordinator.active_limit_flush.is_some()
        {
            return false;
        }

        self.drain_pending_events_into_queue();

        let batches = match self
            .flush_coordinator
            .event_flush_planner
            .take_all_full_batches_for_limit_flush()
        {
            TakenEventBatches::Disabled { .. } | TakenEventBatches::Empty => return false,
            TakenEventBatches::Batches { batches } => batches,
        };

        let limit_id = self.flush_coordinator.reserve_limit_flush_id();
        let mut outstanding_batch_ids = HashSet::with_capacity(batches.len());

        for batch in batches {
            outstanding_batch_ids.insert(batch.id());
            self.flush_coordinator
                .pending_flush_jobs
                .push_back(FlushJob {
                    batch,
                    owner: FlushOwner::Limit(limit_id),
                    flush_type: EventFlushType::Limit,
                });
        }

        if !outstanding_batch_ids.is_empty() {
            self.flush_coordinator.active_limit_flush = Some(ActiveLimitFlush {
                id: limit_id,
                outstanding_batch_ids,
            });
            return true;
        }

        false
    }

    /// Captures at most one scheduled flush batch for the current timer tick.
    pub(crate) fn start_scheduled_flush_if_eligible(&mut self) -> bool {
        if self.flush_coordinator.manual_flushes.has_active()
            || self.flush_coordinator.active_limit_flush.is_some()
        {
            return false;
        }

        let pending_events = Arc::clone(&self.pending_expo_store);
        let has_pending_events = !pending_events.is_empty();
        let scheduled_flush = self
            .flush_coordinator
            .event_flush_planner
            .take_scheduled_flush_batch(has_pending_events, |planner| {
                for event in pending_events.drain_events() {
                    let _ = planner.queue_event(event);
                }
            });

        let Some((batch, flush_type)) = scheduled_flush else {
            return false;
        };

        self.flush_coordinator
            .pending_flush_jobs
            .push_back(FlushJob {
                batch,
                owner: FlushOwner::Background,
                flush_type,
            });
        true
    }

    /// Captures all queued batches for the one-shot fast flush.
    pub(crate) fn start_fast_flush(&mut self) -> bool {
        if self.flush_coordinator.manual_flushes.has_active() {
            return false;
        }

        self.drain_pending_events_into_queue();

        match self
            .flush_coordinator
            .event_flush_planner
            .take_all_batches_for_fast_flush()
        {
            TakenEventBatches::Disabled {
                dropped_event_count,
            } => {
                debug!(
                    dropped_event_count,
                    "Statsig event logging disabled; dropping pending events"
                );
                false
            }
            TakenEventBatches::Empty => false,
            TakenEventBatches::Batches { batches } => {
                let mut queued_flush = false;
                for batch in batches {
                    queued_flush = true;
                    self.flush_coordinator
                        .pending_flush_jobs
                        .push_back(FlushJob {
                            batch,
                            owner: FlushOwner::Background,
                            flush_type: EventFlushType::Fast,
                        });
                }
                queued_flush
            }
        }
    }

    /// Starts or queues a manual flush request.
    pub(crate) fn handle_flush_events(&mut self, reply: WorkerReply<usize>) {
        if let Some(waiters) = self.flush_coordinator.manual_flushes.accept(reply) {
            self.start_manual_flush(waiters);
        }
    }

    /// Starts as many captured flush jobs as allowed by the in-flight request limit.
    pub(crate) async fn drive_event_flushes(
        &mut self,
        event_flush_tx: &mpsc::Sender<EventFlushCompletion>,
    ) {
        while self.flush_coordinator.in_flight_flushes.len()
            < self.options.max_in_flight_event_requests()
        {
            let Some(job) = self.flush_coordinator.pending_flush_jobs.pop_front() else {
                return;
            };

            let stable_id = self.refresh_stable_id_from_current_user().await;
            let flush = self
                .flush_coordinator
                .event_flush_planner
                .start_flush_for_batch(job.batch, job.flush_type, stable_id);
            self.start_event_flush(flush, job.owner, job.flush_type, event_flush_tx);
        }
    }

    /// Reconciles one completed flush with planner state and any owner state.
    pub(crate) fn handle_event_flush_completion(&mut self, completion: EventFlushCompletion) {
        let Some(in_flight) = self
            .flush_coordinator
            .in_flight_flushes
            .remove(&completion.batch_id)
        else {
            return;
        };

        match in_flight.owner {
            FlushOwner::Background => {
                self.handle_background_flush_completion(in_flight.flush_type, completion);
            }
            FlushOwner::Limit(limit_id) => {
                self.handle_limit_flush_completion(limit_id, in_flight.flush_type, completion);
            }
            FlushOwner::Manual(manual_id) => {
                self.handle_manual_flush_completion(manual_id, completion);
            }
        }
    }

    /// Returns true when shutdown must still wait for pending or in-flight flush work.
    pub(crate) fn has_pending_event_flush_work(&self) -> bool {
        !self.flush_coordinator.in_flight_flushes.is_empty()
            || !self.flush_coordinator.pending_flush_jobs.is_empty()
            || self.flush_coordinator.manual_flushes.has_active()
    }

    /// Cancels in-flight flushes and returns every event that still needs shutdown handling.
    pub(crate) async fn abort_event_flushes_and_take_events_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) -> Vec<StatsigEvent> {
        collect_shutdown_batch_events(
            self.abort_event_flushes_and_take_batches_for_shutdown(event_flush_rx)
                .await,
        )
    }

    /// Cancels in-flight flushes, drops remaining events, and returns the dropped count.
    pub(crate) async fn abort_event_flushes_and_drop_events_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) -> usize {
        self.abort_event_flushes_and_take_batches_for_shutdown(event_flush_rx)
            .await
            .into_iter()
            .map(|batch| batch.len())
            .sum()
    }

    /// Adds an event to the planner queue.
    pub(crate) fn queue_event(&mut self, event: StatsigEvent) {
        self.flush_coordinator
            .event_flush_planner
            .queue_event(event);
    }

    /// Resolves the stable ID for the user currently visible in client state.
    pub(crate) async fn refresh_stable_id_from_current_user(&self) -> Arc<str> {
        let user = {
            let snapshot = self.state.load();
            Arc::clone(&snapshot.user)
        };

        self.stable_id.resolve(user.as_ref())
    }

    /// Converts pending shared event-store entries into normal queued events.
    pub(crate) fn drain_pending_events_into_queue(&mut self) {
        if !self.flush_coordinator.event_flush_planner.is_enabled() {
            self.pending_expo_store.clear();
            return;
        }

        for event in self.pending_expo_store.drain_events() {
            self.queue_event(event);
        }
    }

    /// Spawns a single batch-flush future and records its cancellation handle.
    fn start_event_flush(
        &mut self,
        flush: StartedEventBatchFlush,
        owner: FlushOwner,
        flush_type: EventFlushType,
        event_flush_tx: &mpsc::Sender<EventFlushCompletion>,
    ) {
        let batch_id = flush.batch_id;
        let completion_tx = event_flush_tx.clone();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let future = flush.into_future(cancel_rx);
        let task = tokio::spawn(async move {
            let completion = EventFlushCompletion {
                batch_id,
                result: future.await,
            };
            let _ = completion_tx.send(completion).await;
        });
        self.flush_coordinator.in_flight_flushes.insert(
            batch_id,
            InFlightEventFlush {
                owner,
                flush_type,
                task_handle: Some(task),
                cancel_tx: Some(cancel_tx),
            },
        );
    }

    fn start_manual_flush(&mut self, waiters: ManualFlushReplyGroup) {
        let manual_id = self.flush_coordinator.reserve_manual_flush_id();
        let mut manual = ActiveManualFlush::new(manual_id, waiters);

        for (batch_id, in_flight) in &mut self.flush_coordinator.in_flight_flushes {
            in_flight.owner = FlushOwner::Manual(manual_id);
            manual.outstanding_batch_ids.insert(*batch_id);
        }

        for job in &mut self.flush_coordinator.pending_flush_jobs {
            job.owner = FlushOwner::Manual(manual_id);
            manual.outstanding_batch_ids.insert(job.batch.id());
        }

        self.flush_coordinator.active_limit_flush = None;
        self.drain_pending_events_into_queue();

        match self
            .flush_coordinator
            .event_flush_planner
            .take_all_batches_for_manual_flush()
        {
            TakenEventBatches::Disabled {
                dropped_event_count,
            } => {
                debug!(
                    dropped_event_count,
                    "Statsig event logging disabled; dropping pending events"
                );
            }
            TakenEventBatches::Empty => {}
            TakenEventBatches::Batches { batches } => {
                for batch in batches {
                    manual.outstanding_batch_ids.insert(batch.id());
                    self.flush_coordinator
                        .pending_flush_jobs
                        .push_back(FlushJob {
                            batch,
                            owner: FlushOwner::Manual(manual_id),
                            flush_type: EventFlushType::Manual,
                        });
                }
            }
        }

        if manual.outstanding_batch_ids.is_empty() {
            debug!("Statsig event queue empty; skipping flush");
            manual.waiters.send(&ManualFlushOutcome::Success {
                flushed_event_count: 0,
            });
            return;
        }

        self.flush_coordinator.manual_flushes.set_active(manual);
    }

    fn start_next_queued_manual_flushes(&mut self) {
        while !self.flush_coordinator.manual_flushes.has_active() {
            let Some(waiters) = self.flush_coordinator.manual_flushes.take_next_wave() else {
                return;
            };

            self.start_manual_flush(waiters);
        }
    }

    fn handle_background_flush_completion(
        &mut self,
        flush_type: EventFlushType,
        completion: EventFlushCompletion,
    ) {
        match completion.result {
            EventBatchFlushResult::Success { .. } => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_successful_background_flush(flush_type);
            }
            EventBatchFlushResult::Failed(failed) => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_failed_background_flush(flush_type, failed);
            }
            EventBatchFlushResult::Cancelled { batch } => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_failed_background_flush(
                        flush_type,
                        FailedBatchFlush {
                            error: StatsigError::Network(
                                "Statsig event flush cancelled".to_string(),
                            ),
                            batch,
                        },
                    );
            }
        }
    }

    fn handle_limit_flush_completion(
        &mut self,
        limit_id: u64,
        flush_type: EventFlushType,
        completion: EventFlushCompletion,
    ) {
        match completion.result {
            EventBatchFlushResult::Success { .. } => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_successful_background_flush(flush_type);
                self.complete_limit_flush_batch(limit_id, completion.batch_id);
            }
            EventBatchFlushResult::Failed(failed) => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_failed_background_flush(flush_type, failed);
                self.cancel_unstarted_limit_flush_jobs(limit_id);
                self.complete_limit_flush_batch(limit_id, completion.batch_id);
            }
            EventBatchFlushResult::Cancelled { batch } => {
                self.flush_coordinator
                    .event_flush_planner
                    .complete_failed_background_flush(
                        flush_type,
                        FailedBatchFlush {
                            error: StatsigError::Network(
                                "Statsig event flush cancelled".to_string(),
                            ),
                            batch,
                        },
                    );
                self.cancel_unstarted_limit_flush_jobs(limit_id);
                self.complete_limit_flush_batch(limit_id, completion.batch_id);
            }
        }
    }

    fn handle_manual_flush_completion(&mut self, manual_id: u64, completion: EventFlushCompletion) {
        match completion.result {
            EventBatchFlushResult::Success { event_count } => {
                self.complete_manual_flush_success(manual_id, completion.batch_id, event_count);
            }
            EventBatchFlushResult::Failed(failed) => {
                self.handle_failed_manual_flush(manual_id, completion.batch_id, failed);
            }
            EventBatchFlushResult::Cancelled { batch } => {
                self.handle_failed_manual_flush(
                    manual_id,
                    completion.batch_id,
                    FailedBatchFlush {
                        error: StatsigError::Network("Statsig event flush cancelled".to_string()),
                        batch,
                    },
                );
            }
        }
    }

    fn cancel_unstarted_limit_flush_jobs(&mut self, limit_id: u64) {
        let mut remaining_jobs =
            VecDeque::with_capacity(self.flush_coordinator.pending_flush_jobs.len());
        let mut cancelled_batch_ids = Vec::new();

        while let Some(job) = self.flush_coordinator.pending_flush_jobs.pop_front() {
            if job.owner == FlushOwner::Limit(limit_id) {
                cancelled_batch_ids.push(job.batch.id());
                self.flush_coordinator
                    .event_flush_planner
                    .requeue_unattempted_batch(job.batch);
            } else {
                remaining_jobs.push_back(job);
            }
        }

        self.flush_coordinator.pending_flush_jobs = remaining_jobs;

        if let Some(active_limit) = self
            .flush_coordinator
            .active_limit_flush
            .as_mut()
            .filter(|active_limit| active_limit.id == limit_id)
        {
            for batch_id in cancelled_batch_ids {
                active_limit.outstanding_batch_ids.remove(&batch_id);
            }
        }
    }

    fn complete_limit_flush_batch(&mut self, limit_id: u64, batch_id: u64) {
        let Some(active_limit) = self
            .flush_coordinator
            .active_limit_flush
            .as_mut()
            .filter(|active_limit| active_limit.id == limit_id)
        else {
            return;
        };

        active_limit.outstanding_batch_ids.remove(&batch_id);
        if active_limit.outstanding_batch_ids.is_empty() {
            self.flush_coordinator.active_limit_flush = None;
        }
    }

    fn complete_manual_flush_success(&mut self, manual_id: u64, batch_id: u64, event_count: usize) {
        let Some(manual) = self.flush_coordinator.manual_flushes.active_mut(manual_id) else {
            return;
        };

        if manual.outstanding_batch_ids.remove(&batch_id) {
            manual.flushed_event_count += event_count;
        }

        self.finalize_completed_manual_flush();
    }

    fn handle_failed_manual_flush(
        &mut self,
        manual_id: u64,
        batch_id: u64,
        failed: FailedBatchFlush,
    ) {
        let failed_event_count = failed.batch.len();
        let error_message = failed.error.to_string();
        let error = self
            .flush_coordinator
            .event_flush_planner
            .complete_failed_manual_batch_flush(failed);
        sdk_err!(
            bind = self.flush_coordinator,
            statsig_error = error,
            extra = {
                "eventCount" => failed_event_count,
                "flushType" => EventFlushType::Manual.metadata_value(),
            };
            event_count = failed_event_count,
            flush_type = EventFlushType::Manual.metadata_value(),
            "failed to flush Statsig events"
        );

        let Some(manual) = self.flush_coordinator.manual_flushes.active_mut(manual_id) else {
            return;
        };

        if manual.outstanding_batch_ids.remove(&batch_id) {
            manual.failed_event_count += failed_event_count;
            manual.failed_batch_count += 1;
            if manual.first_error.is_none() {
                manual.first_error = Some(error_message);
            }
        }

        self.finalize_completed_manual_flush();
    }

    fn finalize_completed_manual_flush(&mut self) {
        let Some(manual) = self
            .flush_coordinator
            .manual_flushes
            .take_completed_active()
        else {
            return;
        };

        let (outcome, waiters) = manual.into_outcome_and_waiters();
        waiters.send(&outcome);
        self.start_next_queued_manual_flushes();
    }

    /// Cancels all active flush work and returns the remaining batches in flush order.
    async fn abort_event_flushes_and_take_batches_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) -> Vec<EventBatch> {
        self.drain_pending_events_into_queue();
        self.fail_manual_flushes_for_shutdown();
        self.flush_coordinator.active_limit_flush = None;

        let mut batches = self
            .cancel_in_flight_event_flushes_and_take_batches_for_shutdown(event_flush_rx)
            .await;
        batches.extend(
            self.flush_coordinator
                .pending_flush_jobs
                .drain(..)
                .map(|job| job.batch),
        );
        batches.extend(
            self.flush_coordinator
                .event_flush_planner
                .take_pending_batches_for_shutdown(),
        );
        batches.sort_by_key(EventBatch::sequence_id);

        batches
    }

    /// Fails all waiting manual flush callers because shutdown has taken over.
    fn fail_manual_flushes_for_shutdown(&mut self) {
        self.flush_coordinator
            .manual_flushes
            .fail_all_for_shutdown();
    }

    /// Cancels in-flight flush tasks and collects batches that were not successfully flushed.
    async fn cancel_in_flight_event_flushes_and_take_batches_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) -> Vec<EventBatch> {
        for in_flight in self.flush_coordinator.in_flight_flushes.values_mut() {
            if let Some(cancel_tx) = in_flight.cancel_tx.take() {
                let _ = cancel_tx.send(());
            }
        }

        let mut batches = Vec::new();
        let mut task_handles = Vec::with_capacity(self.flush_coordinator.in_flight_flushes.len());

        while !self.flush_coordinator.in_flight_flushes.is_empty() {
            let completion = match event_flush_rx.recv().await {
                Some(completion) => completion,
                None => break,
            };

            let task_handle = self
                .flush_coordinator
                .in_flight_flushes
                .remove(&completion.batch_id)
                .and_then(|mut in_flight| in_flight.task_handle.take());
            if let Some(task_handle) = task_handle {
                task_handles.push(task_handle);
            }

            match completion.result {
                EventBatchFlushResult::Success { .. } => {}
                EventBatchFlushResult::Failed(failed) => batches.push(failed.batch),
                EventBatchFlushResult::Cancelled { batch } => batches.push(batch),
            }
        }

        for task_handle in task_handles {
            let _ = task_handle.await;
        }

        batches
    }
}

/// Flattens shutdown batches back into individual events for cache/drop handling.
fn collect_shutdown_batch_events(batches: Vec<EventBatch>) -> Vec<StatsigEvent> {
    batches
        .into_iter()
        .flat_map(EventBatch::into_events)
        .collect()
}
