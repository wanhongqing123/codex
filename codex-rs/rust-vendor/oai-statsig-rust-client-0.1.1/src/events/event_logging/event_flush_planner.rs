use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tracing::debug;

use crate::StatsigEvent;
use crate::adapters::{
    EventBacklogDrainRequest, EventBacklogWriteRequest, EventDeliveryRequest, EventLoggingAdapter,
};
use crate::error::StatsigError;
use crate::events::event_logging::event_queue::{AddEventResult, EventBatch, EventQueue};
use crate::events::event_logging::flush_timer::{
    FlushTimer, FlushTimerSettings, ScheduledFlushTimerState,
};
use crate::internal::error_observer::{impl_sdk_err_bindings, sdk_err};
use crate::internal::network::is_retryable_http_status;
use crate::options::StatsigOptions;

pub(crate) type EventFlushFuture = Pin<Box<dyn Future<Output = EventFlushResult> + Send>>;
pub(crate) type EventBatchFlushFuture = Pin<Box<dyn Future<Output = EventBatchFlushResult> + Send>>;
pub(crate) type EventFlushResult = Result<usize, Box<FailedFlush>>;

const DEFAULT_MAX_LOG_EVENT_RETRIES: usize = 5;

/// Pure planning state for deciding when and how queued events should flush.
pub(crate) struct EventFlushPlanner {
    enabled: bool,
    queue: EventQueue,
    adapter: EventLoggingAdapterBaseConfig,
    flush_timer: FlushTimer,
    max_log_event_retries: usize,
}

impl EventFlushPlanner {
    /// Builds planner state from client options and the SDK key used in flush requests.
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
    ) -> Self {
        let adapter = options.event_logging_adapter();
        let (flush_timer_settings, max_log_event_retries) =
            EventFlushPlannerSettings::new().into_parts();

        Self {
            enabled: !options.disable_all_logging,
            queue: EventQueue::new(
                options.event_logging.batch_size,
                options.event_logging.max_pending_batches,
            ),
            adapter: EventLoggingAdapterBaseConfig {
                adapter,
                root_cache_directory: options.resolved_root_cache_directory(sdk_key.as_ref()),
                sdk_key: Arc::clone(sdk_key),
                session_id: Arc::clone(session_id),
                options: Arc::clone(options),
            },
            flush_timer: FlushTimer::new(flush_timer_settings),
            max_log_event_retries,
        }
    }

    /// Returns whether event logging is enabled.
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns the number of retained events in the queue.
    pub(crate) fn pending_event_count(&self) -> usize {
        self.queue.pending_event_count()
    }

    /// Queues an event and reports whether a full batch became available.
    pub(crate) fn queue_event(&mut self, event: StatsigEvent) -> bool {
        if !self.enabled {
            return false;
        }

        match self.queue.add_event(event) {
            AddEventResult::Pending => false,
            AddEventResult::BatchCreated {
                dropped_event_count,
            } => {
                self.log_queue_limit_drop(dropped_event_count);
                true
            }
        }
    }

    /// Returns how often the worker should wake up to consider scheduled flushes.
    pub(crate) fn scheduled_flush_tick_interval(&self) -> Duration {
        self.flush_timer.background_tick_interval()
    }

    /// Takes all retained events and returns the shutdown flush action.
    pub(crate) fn start_shutdown_flush(&mut self, stable_id: Arc<str>) -> EventFlush {
        self.start_all_batches_flush(EventFlushType::Shutdown, stable_id)
    }

    /// Takes every retained batch for shutdown cache/drop handling.
    pub(crate) fn take_pending_batches_for_shutdown(&mut self) -> VecDeque<EventBatch> {
        if self.queue.is_empty() {
            return VecDeque::new();
        }

        let (batches, dropped_event_count) = self.queue.take_all_batches();
        self.log_queue_limit_drop(dropped_event_count);
        batches
    }

    /// Takes all retained batches for a manual flush request.
    pub(crate) fn take_all_batches_for_manual_flush(&mut self) -> TakenEventBatches {
        self.take_all_batches_for_flush()
    }

    /// Takes all retained batches for the one-shot fast background flush.
    pub(crate) fn take_all_batches_for_fast_flush(&mut self) -> TakenEventBatches {
        self.take_all_batches_for_flush()
    }

    /// Takes all retained full batches for a limit flush request.
    pub(crate) fn take_all_full_batches_for_limit_flush(&mut self) -> TakenEventBatches {
        if !self.enabled || !self.flush_timer.limit_flush_is_eligible() {
            return TakenEventBatches::Empty;
        }

        let (batches, dropped_event_count) = self.queue.take_all_full_batches();
        self.log_queue_limit_drop(dropped_event_count);

        if batches.is_empty() {
            return TakenEventBatches::Empty;
        }

        TakenEventBatches::Batches { batches }
    }

    /// Takes a batch when the scheduled flush timer allows background work.
    pub(crate) fn take_scheduled_flush_batch(
        &mut self,
        has_pending_external_events: bool,
        append_external_events: impl FnOnce(&mut Self),
    ) -> Option<(EventBatch, EventFlushType)> {
        if !self.enabled {
            return None;
        }

        let now = Instant::now();
        let maximum_interval_elapsed = match self.flush_timer.scheduled_flush_state(now) {
            ScheduledFlushTimerState::Cooldown => return None,
            ScheduledFlushTimerState::Ready {
                maximum_interval_elapsed,
            } => maximum_interval_elapsed,
        };

        let queue_contains_full_batch = self.queue.contains_full_batch();

        if !queue_contains_full_batch && !maximum_interval_elapsed {
            return None;
        }

        if !queue_contains_full_batch && !has_pending_external_events && self.queue.is_empty() {
            return None;
        }

        append_external_events(self);
        if self.queue.is_empty() {
            return None;
        }

        self.flush_timer.record_scheduled_flush_attempt(now);
        self.reconcile_batches();

        let flush_type = if self.queue.contains_full_batch() {
            EventFlushType::ScheduledFullBatch
        } else {
            EventFlushType::ScheduledMaxTime
        };

        let batch = self.queue.take_next_batch()?;
        Some((batch, flush_type))
    }

    /// Updates timer backoff after a successful background flush.
    pub(crate) fn complete_successful_background_flush(&mut self, flush_type: EventFlushType) {
        if flush_type.reduces_backoff_on_success() {
            self.flush_timer.record_successful_background_flush();
        }
    }

    /// Requeues retryable background failures and updates timer backoff.
    pub(crate) fn complete_failed_background_flush(
        &mut self,
        flush_type: EventFlushType,
        failed: FailedBatchFlush,
    ) {
        if flush_type.increases_backoff_on_failure() {
            self.flush_timer.record_retryable_failure();
        }

        let FailedBatchFlush { error, batch } = failed;
        let event_count = batch.len();

        self.requeue_failed_batch_if_retryable(batch, &error);
        sdk_err!(
            bind = self,
            statsig_error = error,
            extra = {
                "eventCount" => event_count,
                "flushType" => flush_type.metadata_value(),
            };
            event_count,
            flush_type = flush_type.metadata_value(),
            "failed to flush Statsig events in background"
        );
    }

    /// Requeues a retryable manual batch failure and returns the caller-visible error.
    pub(crate) fn complete_failed_manual_batch_flush(
        &mut self,
        failed: FailedBatchFlush,
    ) -> StatsigError {
        self.flush_timer.record_retryable_failure();

        let FailedBatchFlush { error, batch } = failed;
        self.requeue_failed_batch_if_retryable(batch, &error);

        error
    }

    /// Requeues a captured batch that was not attempted before its flush owner stopped.
    pub(crate) fn requeue_unattempted_batch(&mut self, batch: EventBatch) {
        self.requeue_failed_batch(batch);
    }

    /// Converts a failed shutdown flush into the events that still need shutdown handling.
    pub(crate) fn complete_failed_shutdown_flush(
        &mut self,
        failed: FailedFlush,
    ) -> CompletedShutdownFlushFailure {
        self.complete_failed_flush(failed, false)
    }

    /// Prepares a single batch for an asynchronous flush task.
    pub(crate) fn start_flush_for_batch(
        &self,
        batch: EventBatch,
        flush_type: EventFlushType,
        stable_id: Arc<str>,
    ) -> StartedEventBatchFlush {
        let batch_id = batch.id();
        let adapter = self.adapter.with_stable_id(stable_id);
        let context = self.request_context(flush_type);

        StartedEventBatchFlush {
            batch_id,
            adapter,
            batch,
            context,
        }
    }

    /// Drains events retained by the adapter before normal queued events are delivered.
    pub(crate) async fn drain_adapter_backlog(&self, stable_id: &str) -> Result<(), StatsigError> {
        if !self.enabled {
            return Ok(());
        }

        self.adapter
            .adapter
            .drain_backlog(EventBacklogDrainRequest {
                sdk_key: self.adapter.sdk_key.as_ref(),
                session_id: self.adapter.session_id.as_ref(),
                stable_id,
                cache_root: self.adapter.root_cache_directory.as_deref(),
                options: &self.adapter.options,
            })
            .await
    }

    /// Stores events that shutdown could not deliver through the configured adapter.
    pub(crate) async fn store_undelivered_batch(
        &self,
        stable_id: &str,
        events: &[StatsigEvent],
    ) -> Result<(), StatsigError> {
        self.adapter
            .adapter
            .store_undelivered_batch(EventBacklogWriteRequest {
                sdk_key: self.adapter.sdk_key.as_ref(),
                session_id: self.adapter.session_id.as_ref(),
                stable_id,
                cache_root: self.adapter.root_cache_directory.as_deref(),
                events,
                options: &self.adapter.options,
                flush_type: "shutdown:store",
                flushing_interval: Duration::ZERO,
                retry_count: 0,
            })
            .await
    }

    fn take_all_batches_for_flush(&mut self) -> TakenEventBatches {
        if !self.enabled {
            return TakenEventBatches::Disabled {
                dropped_event_count: self.queue.clear(),
            };
        }

        if self.queue.is_empty() {
            return TakenEventBatches::Empty;
        }

        let (batches, dropped_event_count) = self.queue.take_all_batches();
        self.log_queue_limit_drop(dropped_event_count);

        TakenEventBatches::Batches { batches }
    }

    /// Builds a single flush future for all currently retained batches.
    fn start_all_batches_flush(
        &mut self,
        flush_type: EventFlushType,
        stable_id: Arc<str>,
    ) -> EventFlush {
        if !self.enabled {
            return EventFlush::Disabled {
                dropped_event_count: self.queue.clear(),
            };
        }

        if self.queue.is_empty() {
            return EventFlush::Empty;
        }

        let adapter = self.adapter.with_stable_id(stable_id);
        let (batches, dropped_event_count) = self.queue.take_all_batches();
        let context = self.request_context(flush_type);
        self.log_queue_limit_drop(dropped_event_count);

        EventFlush::Flushing(Box::pin(async move {
            post_event_batches(adapter, batches, context).await
        }))
    }

    /// Applies failure handling for a multi-batch flush.
    fn complete_failed_flush(
        &mut self,
        failed: FailedFlush,
        requeue_failed_batch: bool,
    ) -> CompletedShutdownFlushFailure {
        let FailedFlush {
            error,
            flush_type,
            flushed_event_count,
            failed_batch,
            unattempted_batches,
        } = failed;

        let event_count = failed_batch.len()
            + unattempted_batches
                .iter()
                .map(EventBatch::len)
                .sum::<usize>();
        let unflushed_events = if requeue_failed_batch {
            self.requeue_failed_flush_batches(failed_batch, unattempted_batches, &error);
            Vec::new()
        } else {
            collect_unflushed_events(failed_batch, unattempted_batches)
        };
        sdk_err!(
            bind = self,
            statsig_error = error,
            extra = {
                "eventCount" => event_count,
                "flushedEventCount" => flushed_event_count,
                "flushType" => flush_type.metadata_value(),
            };
            event_count,
            flushed_event_count,
            flush_type = flush_type.metadata_value(),
            "failed to flush Statsig events"
        );

        CompletedShutdownFlushFailure {
            error,
            unflushed_events,
        }
    }

    /// Captures queue settings and timing metadata for a flush request.
    fn request_context(&self, flush_type: EventFlushType) -> EventFlushRequestContext {
        EventFlushRequestContext {
            flush_type,
            flushing_interval: self.flush_timer.current_flush_interval(),
        }
    }

    /// Rebuilds queue batches and logs any queue-limit drops.
    fn reconcile_batches(&mut self) {
        let dropped_event_count = self.queue.reconcile_batches();
        self.log_queue_limit_drop(dropped_event_count);
    }

    /// Requeues failed and unattempted batches after a multi-batch flush failure.
    fn requeue_failed_flush_batches(
        &mut self,
        failed_batch: EventBatch,
        unattempted_batches: VecDeque<EventBatch>,
        error: &StatsigError,
    ) {
        let mut batches = Vec::with_capacity(1 + unattempted_batches.len());
        if Self::should_requeue_failed_batch(&failed_batch, error, self.max_log_event_retries) {
            batches.push(failed_batch);
        } else {
            self.log_dropped_failed_batch(&failed_batch, error);
        }
        batches.extend(unattempted_batches);
        self.requeue_failed_batches(batches);
    }

    /// Requeues batches in their original order.
    fn requeue_failed_batches(&mut self, batches: Vec<EventBatch>) {
        for batch in batches.into_iter().rev() {
            self.requeue_failed_batch(batch);
        }
    }

    /// Requeues one failed batch or logs that it was dropped by queue pressure.
    fn requeue_failed_batch(&mut self, batch: EventBatch) {
        let event_count = batch.len();
        match self.queue.requeue_failed_batch(batch) {
            Ok(dropped_event_count) => {
                self.log_queue_limit_drop(dropped_event_count);
                debug!(event_count, "requeued failed Statsig event batch");
            }
            Err(batch) => {
                sdk_err!(
                    bind = self,
                    event_count = batch.len(),
                    pending_event_count = self.queue.pending_event_count(),
                    "dropping failed Statsig event batch because event queue is full"
                );
            }
        }
    }

    /// Requeues a batch only when the error and retry count allow another attempt.
    fn requeue_failed_batch_if_retryable(&mut self, batch: EventBatch, error: &StatsigError) {
        if Self::should_requeue_failed_batch(&batch, error, self.max_log_event_retries) {
            self.requeue_failed_batch(batch);
        } else {
            self.log_dropped_failed_batch(&batch, error);
        }
    }

    /// Returns whether a failed batch should be retained for another flush attempt.
    fn should_requeue_failed_batch(
        batch: &EventBatch,
        error: &StatsigError,
        max_log_event_retries: usize,
    ) -> bool {
        is_log_event_failure_retryable(error) && batch.attempts() <= max_log_event_retries
    }

    /// Logs the final drop of a failed batch that will not be retried.
    fn log_dropped_failed_batch(&self, batch: &EventBatch, error: &StatsigError) {
        sdk_err!(
            bind = self,
            statsig_error = error,
            extra = {
                "eventCount" => batch.len(),
                "attempts" => batch.attempts(),
            };
            event_count = batch.len(),
            attempts = batch.attempts(),
            "dropping failed Statsig event batch"
        );
    }

    /// Logs any queue-limit drops produced while adding or reconciling batches.
    fn log_queue_limit_drop(&self, dropped_event_count: usize) {
        if dropped_event_count == 0 {
            return;
        }

        sdk_err!(
            bind = self,
            dropped_event_count,
            pending_event_count = self.queue.pending_event_count(),
            "Statsig event queue limit reached; dropping oldest queued batch"
        );
    }
}

#[cfg(test)]
impl EventFlushPlanner {
    pub(crate) fn set_test_overrides_for_test(test_overrides: EventFlushPlannerTestOverrides) {
        EVENT_FLUSH_PLANNER_TEST_OVERRIDES.store(Some(Arc::new(test_overrides)));
    }

    pub(crate) fn force_scheduled_flush_elapsed_for_test(&mut self, elapsed: Duration) {
        self.flush_timer.force_scheduled_elapsed_for_test(elapsed);
    }
}

impl_sdk_err_bindings!(
    EventFlushPlanner,
    sdk_key = adapter.sdk_key,
    session_id = adapter.session_id,
    options = adapter.options
);

/// Test-only overrides for flush timing and retry behavior.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct EventFlushPlannerTestOverrides {
    pub(crate) background_tick_interval: Option<Duration>,
    pub(crate) minimum_flush_interval: Option<Duration>,
    pub(crate) maximum_flush_interval: Option<Duration>,
    pub(crate) max_log_event_retries: Option<usize>,
}

#[cfg(test)]
static EVENT_FLUSH_PLANNER_TEST_OVERRIDES: arc_swap::ArcSwapOption<EventFlushPlannerTestOverrides> =
    arc_swap::ArcSwapOption::const_empty();

/// Fully resolved flush planner settings.
#[derive(Clone, Copy, Debug)]
struct EventFlushPlannerSettings {
    flush_timer_settings: FlushTimerSettings,
    max_log_event_retries: usize,
}

impl EventFlushPlannerSettings {
    /// Builds settings from defaults and optional test overrides.
    fn new() -> Self {
        let settings = Self {
            flush_timer_settings: FlushTimerSettings::new(),
            max_log_event_retries: DEFAULT_MAX_LOG_EVENT_RETRIES,
        };

        #[cfg(test)]
        {
            settings.with_test_overrides(
                EVENT_FLUSH_PLANNER_TEST_OVERRIDES
                    .load_full()
                    .as_deref()
                    .copied(),
            )
        }

        #[cfg(not(test))]
        {
            settings
        }
    }

    /// Splits settings into timer and retry settings for planner construction.
    fn into_parts(self) -> (FlushTimerSettings, usize) {
        (self.flush_timer_settings, self.max_log_event_retries)
    }

    /// Applies per-test overrides while preserving defaults for unspecified fields.
    #[cfg(test)]
    fn with_test_overrides(self, test_overrides: Option<EventFlushPlannerTestOverrides>) -> Self {
        let Some(test_overrides) = test_overrides else {
            return self;
        };

        let flush_timer_settings = self
            .flush_timer_settings
            .with_background_tick_interval(
                test_overrides
                    .background_tick_interval
                    .unwrap_or(self.flush_timer_settings.background_tick_interval()),
            )
            .with_minimum_flush_interval(
                test_overrides
                    .minimum_flush_interval
                    .unwrap_or(self.flush_timer_settings.minimum_flush_interval()),
            )
            .with_maximum_flush_interval(
                test_overrides
                    .maximum_flush_interval
                    .unwrap_or(self.flush_timer_settings.maximum_flush_interval()),
            );

        Self {
            flush_timer_settings,
            max_log_event_retries: test_overrides
                .max_log_event_retries
                .unwrap_or(self.max_log_event_retries),
        }
    }
}

/// Action selected when all retained events should be flushed.
pub(crate) enum EventFlush {
    Disabled { dropped_event_count: usize },
    Empty,
    Flushing(EventFlushFuture),
}

/// Result of taking batches for a manual flush request.
pub(crate) enum TakenEventBatches {
    Disabled { dropped_event_count: usize },
    Empty,
    Batches { batches: VecDeque<EventBatch> },
}

/// Data needed by the worker to spawn one batch-flush future.
pub(crate) struct StartedEventBatchFlush {
    pub(crate) batch_id: u64,
    adapter: ResolvedEventLoggingAdapterConfig,
    batch: EventBatch,
    context: EventFlushRequestContext,
}

impl StartedEventBatchFlush {
    /// Converts this planned batch flush into a cancellable future.
    pub(crate) fn into_future(self, cancel_rx: oneshot::Receiver<()>) -> EventBatchFlushFuture {
        Box::pin(async move {
            flush_event_batch_with_cancellation(self.adapter, self.batch, self.context, cancel_rx)
                .await
        })
    }
}

/// Error plus unflushed events from a failed shutdown flush.
pub(crate) struct CompletedShutdownFlushFailure {
    pub(crate) error: StatsigError,
    pub(crate) unflushed_events: Vec<StatsigEvent>,
}

/// Classifies why a flush was started.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EventFlushType {
    Fast,
    ScheduledMaxTime,
    ScheduledFullBatch,
    Limit,
    Manual,
    Shutdown,
}

impl EventFlushType {
    /// Returns the flush-type metadata sent with event logging requests.
    pub(crate) fn metadata_value(self) -> &'static str {
        match self {
            Self::Fast => "fast",
            Self::ScheduledMaxTime => "scheduled:max_time",
            Self::ScheduledFullBatch => "scheduled:full_batch",
            Self::Limit => "limit",
            Self::Manual => "manual",
            Self::Shutdown => "shutdown",
        }
    }

    /// Returns true when a failed flush of this type should increase backoff.
    fn increases_backoff_on_failure(self) -> bool {
        matches!(
            self,
            Self::Fast | Self::ScheduledMaxTime | Self::ScheduledFullBatch | Self::Limit
        )
    }

    /// Returns true when a successful flush of this type should reduce backoff.
    fn reduces_backoff_on_success(self) -> bool {
        matches!(
            self,
            Self::Fast | Self::ScheduledMaxTime | Self::ScheduledFullBatch | Self::Limit
        )
    }
}

/// Request metadata shared by every batch in a flush.
#[derive(Clone, Copy, Debug)]
struct EventFlushRequestContext {
    flush_type: EventFlushType,
    flushing_interval: Duration,
}

/// Event logging adapter configuration captured before a flush resolves StableID.
#[derive(Clone)]
struct EventLoggingAdapterBaseConfig {
    adapter: Arc<EventLoggingAdapter>,
    root_cache_directory: Option<PathBuf>,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    options: Arc<StatsigOptions>,
}

impl EventLoggingAdapterBaseConfig {
    /// Returns a request config that includes the resolved stable ID.
    fn with_stable_id(&self, stable_id: Arc<str>) -> ResolvedEventLoggingAdapterConfig {
        ResolvedEventLoggingAdapterConfig {
            adapter: Arc::clone(&self.adapter),
            root_cache_directory: self.root_cache_directory.clone(),
            sdk_key: Arc::clone(&self.sdk_key),
            session_id: Arc::clone(&self.session_id),
            stable_id,
            options: Arc::clone(&self.options),
        }
    }
}

/// Event logging adapter configuration with StableID resolved for a flush.
#[derive(Clone)]
struct ResolvedEventLoggingAdapterConfig {
    adapter: Arc<EventLoggingAdapter>,
    root_cache_directory: Option<PathBuf>,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    stable_id: Arc<str>,
    options: Arc<StatsigOptions>,
}

impl ResolvedEventLoggingAdapterConfig {
    /// Builds the adapter request for one batch flush.
    fn request<'a>(
        &'a self,
        batch: &'a EventBatch,
        context: EventFlushRequestContext,
    ) -> EventDeliveryRequest<'a> {
        EventDeliveryRequest {
            sdk_key: self.sdk_key.as_ref(),
            session_id: self.session_id.as_ref(),
            stable_id: self.stable_id.as_ref(),
            cache_root: self.root_cache_directory.as_deref(),
            events: batch.events(),
            options: &self.options,
            flush_type: context.flush_type.metadata_value(),
            flushing_interval: context.flushing_interval,
            retry_count: batch.attempts(),
        }
    }
}

/// Failure from a multi-batch flush.
pub(crate) struct FailedFlush {
    pub(crate) error: StatsigError,
    pub(crate) flush_type: EventFlushType,
    pub(crate) flushed_event_count: usize,
    pub(crate) failed_batch: EventBatch,
    pub(crate) unattempted_batches: VecDeque<EventBatch>,
}

/// Failure from a single-batch flush.
pub(crate) struct FailedBatchFlush {
    pub(crate) error: StatsigError,
    pub(crate) batch: EventBatch,
}

/// Completion result for a cancellable single-batch flush.
pub(crate) enum EventBatchFlushResult {
    Success { event_count: usize },
    Failed(FailedBatchFlush),
    Cancelled { batch: EventBatch },
}

/// Flushes batches sequentially and stops at the first failed batch.
async fn post_event_batches(
    adapter: ResolvedEventLoggingAdapterConfig,
    mut batches: VecDeque<EventBatch>,
    context: EventFlushRequestContext,
) -> EventFlushResult {
    let mut flushed_event_count = 0;

    while let Some(batch) = batches.pop_front() {
        match flush_event_batch(adapter.clone(), batch, context).await {
            Ok(event_count) => {
                flushed_event_count += event_count;
            }
            Err(failed) => {
                return Err(Box::new(FailedFlush {
                    error: failed.error,
                    flush_type: context.flush_type,
                    flushed_event_count,
                    failed_batch: failed.batch,
                    unattempted_batches: batches,
                }));
            }
        }
    }

    Ok(flushed_event_count)
}

/// Flattens batches into individual events.
fn collect_batch_events(batches: VecDeque<EventBatch>) -> Vec<StatsigEvent> {
    let mut events = Vec::new();
    for batch in batches {
        events.extend(batch.into_events());
    }

    events
}

/// Collects the failed batch plus any unattempted batches into shutdown-cache order.
fn collect_unflushed_events(
    failed_batch: EventBatch,
    unattempted_batches: VecDeque<EventBatch>,
) -> Vec<StatsigEvent> {
    let mut unflushed_events = failed_batch.into_events();
    unflushed_events.extend(collect_batch_events(unattempted_batches));
    unflushed_events
}

/// Sends one batch to the adapter and increments its retry count after the attempt.
async fn flush_event_batch(
    adapter: ResolvedEventLoggingAdapterConfig,
    mut batch: EventBatch,
    context: EventFlushRequestContext,
) -> Result<usize, FailedBatchFlush> {
    let event_count = batch.len();
    let result = {
        let request = adapter.request(&batch, context);
        adapter.adapter.deliver_batch(request).await
    };

    batch.increment_attempts();

    match result {
        Ok(()) => Ok(event_count),
        Err(error) => Err(FailedBatchFlush { error, batch }),
    }
}

/// Sends one batch to the adapter while allowing shutdown to cancel the request.
async fn flush_event_batch_with_cancellation(
    adapter: ResolvedEventLoggingAdapterConfig,
    mut batch: EventBatch,
    context: EventFlushRequestContext,
    mut cancel_rx: oneshot::Receiver<()>,
) -> EventBatchFlushResult {
    let event_count = batch.len();
    let result = {
        let request = adapter.request(&batch, context);
        tokio::select! {
            biased;
            result = adapter.adapter.deliver_batch(request) => Some(result),
            _ = &mut cancel_rx => None,
        }
    };

    let Some(result) = result else {
        return EventBatchFlushResult::Cancelled { batch };
    };

    batch.increment_attempts();

    match result {
        Ok(()) => EventBatchFlushResult::Success { event_count },
        Err(error) => EventBatchFlushResult::Failed(FailedBatchFlush { error, batch }),
    }
}

/// Returns whether a log-event failure should be retried.
fn is_log_event_failure_retryable(error: &StatsigError) -> bool {
    match error {
        StatsigError::Http { status, .. } => is_retryable_http_status(*status),
        _ => true,
    }
}
