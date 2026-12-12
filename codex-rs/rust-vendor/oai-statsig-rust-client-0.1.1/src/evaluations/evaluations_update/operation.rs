use std::sync::Arc;

use tokio::task::JoinHandle;
use tracing::debug;

use crate::LoadingStatus;
use crate::diagnostics::{self, DiagnosticsTracker};
use crate::error::StatsigError;
use crate::evaluations::evaluations_loader::{
    CachedDataResult, EvaluationsLoadRequest, EvaluationsLoader, PreviousEvaluationsBaseline,
};
use crate::evaluations::evaluations_store::{
    ClientState, EvaluationsLoadResult, EvaluationsSnapshot, SharedClientState,
};
use crate::evaluations::init_response::InitializeResponseParser;
use crate::evaluations::source_info::{EvaluationsSource, SourceInfo};
use crate::events::event_logging::EventLogger;
use crate::internal::client_runtime::ClientRuntime;
use crate::internal::error_observer::{SdkErrBindings, impl_sdk_err_bindings, sdk_err};
use crate::internal::operation_timeout::{OperationCancelSignal, OperationDeadline};
use crate::internal::stable_id::StableIdResolver;
use crate::options::{
    BootstrapValidationAction, BootstrapValidationPolicy, BootstrapValuesOpts, FreshValuePolicy,
    RefreshMode,
};
use crate::sdk_event_emitter::StatsigClientEmitter;
use crate::update::{
    BootstrapValidationIssue, CacheOutcome, FreshOutcome, UpdateOutcome, UpdateValuesSource,
};
use crate::user::{StatsigUser, StatsigUserCustomIds};
use crate::user_internal::StatsigUserInternal;

use super::target::{EvaluationsUpdateTarget, EvaluationsUpdateTrigger};

// Async Updater Flow:
// 1. Reserve
//    - Validate that the trigger is allowed to start.
//    - Resolve the target user against the current state.
//    - Publish a Loading state for the reserved generation.
//    - Same-user updates keep current values while loading; replacement-user updates start with
//      NoValues unless cache values are applied later.
// 2. TryApplyCache
//    - Read cache values for the reserved user/cache key.
//    - Apply cache values immediately when they can improve the current loading state.
//    - If a newer generation already exists, skip the cache state publish but continue to fresh.
// 3. FetchFresh
//    - Fetch fresh data using the best available baseline metadata.
//    - Fresh data is reduced to Updated, NotUpdated, or Error.
//    - Fresh results may still update persistence sinks even if the state generation moved.
// 4. Complete
//    - Updated applies fresh values.
//    - NotUpdated keeps already published values when available, otherwise finishes with NoValues.
//    - Error keeps already published values when available, and either returns a fallback outcome
//      or the fresh-loading error according to the per-call fresh-value policy.
//    - Generation mismatch at completion returns Superseded and publishes no state.

// Local Bootstrap Flow:
// 1. Reserve
//    - Validate that the trigger is allowed to start.
//    - Resolve the target user against the current state.
//    - Publish a Loading state for the reserved generation using the same reservation rules as
//      async updates.
// 2. LoadBootstrapValues
//    - Parse caller-provided initialize response bytes as Bootstrap values.
//    - Warm the in-memory cache values when the payload is cacheable.
//    - If parsing fails or produces no values, finish the reserved generation without applying
//      new values.
// 3. Complete
//    - Treat parsed Bootstrap values as Updated fresh data.
//    - Apply values through the same completion path used by async updates.
//    - Generation mismatch at completion returns Superseded and publishes no state.

// Local Cache Flow:
// 1. Reserve
//    - Reserve an initialize or user-update generation.
// 2. TryApplyCache
//    - Apply cache values synchronously when present.
// 3. Complete
//    - Publish cached values as Ready, or finish with NoValues when no cache values exist.
// 4. OptionalRefreshInBackground
//    - None stops after the local publish.
//    - WarmCache starts a detached fresh load that only warms cache values.
//    - ReplaceCurrent starts a detached fresh load that may publish newer live values.

/// Coordinates a single initialize or user update state transition.
#[derive(Clone)]
pub(crate) struct EvaluationsUpdateOperation {
    evaluations_loader: Arc<EvaluationsLoader>,
    emitter: StatsigClientEmitter,
    stable_id: Arc<StableIdResolver>,
    state: SharedClientState,
    target: EvaluationsUpdateTarget,
    trigger: EvaluationsUpdateTrigger,
}

struct UpdateReservation {
    generation: u64,
    preserved_current_values: bool,
    previous_snapshot: Option<Arc<EvaluationsSnapshot>>,
    stable_id: Arc<str>,
    user: Arc<StatsigUserInternal>,
}

#[derive(Clone)]
struct CacheStepResult {
    applied: bool,
    outcome: CacheOutcome,
    snapshot: Option<Arc<EvaluationsSnapshot>>,
    use_as_fresh_baseline: bool,
    is_exact_evaluation_identity_match: bool,
}

enum FreshResult {
    Error(StatsigError),
    NotUpdated(EvaluationsSource),
    Updated(Arc<EvaluationsSnapshot>),
}

struct CompletedUpdate {
    result: Result<UpdateOutcome, StatsigError>,
    source_info: Option<SourceInfo>,
}

struct UpdateTimeoutCleanup<'a> {
    state: &'a SharedClientState,
    emitter: &'a StatsigClientEmitter,
    trigger: EvaluationsUpdateTrigger,
    generation: u64,
}

impl CompletedUpdate {
    fn from_state(state: &ClientState, result: Result<UpdateOutcome, StatsigError>) -> Self {
        Self {
            result,
            source_info: Some(state.snapshot.source_info().clone()),
        }
    }

    fn without_source(result: Result<UpdateOutcome, StatsigError>) -> Self {
        Self {
            result,
            source_info: None,
        }
    }
}

impl CacheStepResult {
    fn skipped() -> Self {
        Self {
            applied: false,
            outcome: CacheOutcome::Skipped,
            snapshot: None,
            use_as_fresh_baseline: false,
            is_exact_evaluation_identity_match: false,
        }
    }

    fn has_cache_or_previous_values(&self, reservation: &UpdateReservation) -> bool {
        self.applied || reservation.preserved_current_values
    }

    fn fresh_baseline<'a>(
        &'a self,
        reservation: &'a UpdateReservation,
    ) -> Option<PreviousEvaluationsBaseline<'a>> {
        if self.use_as_fresh_baseline {
            return self
                .snapshot
                .as_deref()
                .map(|snapshot| PreviousEvaluationsBaseline {
                    snapshot,
                    is_exact_evaluation_identity_match: self.is_exact_evaluation_identity_match,
                });
        }

        reservation
            .previous_snapshot
            .as_deref()
            .map(|snapshot| PreviousEvaluationsBaseline {
                snapshot,
                is_exact_evaluation_identity_match: true,
            })
    }

    fn owned_fresh_baseline(&self) -> Option<(Arc<EvaluationsSnapshot>, bool)> {
        if !self.use_as_fresh_baseline {
            return None;
        }

        self.snapshot.as_ref().map(|snapshot| {
            (
                Arc::clone(snapshot),
                self.is_exact_evaluation_identity_match,
            )
        })
    }
}

impl EvaluationsUpdateOperation {
    pub(crate) fn new(
        evaluations_loader: &Arc<EvaluationsLoader>,
        stable_id: &Arc<StableIdResolver>,
        state: &SharedClientState,
        emitter: &StatsigClientEmitter,
        target: EvaluationsUpdateTarget,
        trigger: EvaluationsUpdateTrigger,
    ) -> Self {
        Self {
            evaluations_loader: Arc::clone(evaluations_loader),
            emitter: emitter.clone(),
            stable_id: Arc::clone(stable_id),
            state: Arc::clone(state),
            target,
            trigger,
        }
    }

    pub(crate) async fn exec_with_deadline(
        self,
        runtime: &ClientRuntime,
        event_logger: &EventLogger,
        diagnostics: Option<DiagnosticsTracker>,
        deadline: Option<OperationDeadline>,
        fresh_value_policy: FreshValuePolicy,
    ) -> Result<UpdateOutcome, StatsigError> {
        let trigger = self.trigger;
        let evaluations_loader = Arc::clone(&self.evaluations_loader);

        debug!(trigger = ?trigger, "{}", trigger.start_message());

        let reservation = self.reserve_update()?;
        let generation = reservation.generation;
        let state = Arc::clone(&self.state);
        let emitter = self.emitter.clone();
        let cancel_signal = OperationCancelSignal::default();
        let task_cancel_signal = cancel_signal.clone();
        let task = runtime.spawn(async move {
            let mut diagnostics = diagnostics;
            let result = self
                .run_reserved_async_update(
                    reservation,
                    &mut diagnostics,
                    deadline,
                    task_cancel_signal,
                    fresh_value_policy,
                )
                .await;
            (result, diagnostics)
        })?;

        let (result, diagnostics) = match deadline {
            Some(deadline) => {
                let timeout_rx = runtime.timeout_at(deadline.instant())?;
                await_update_task_with_deadline(
                    task,
                    deadline,
                    timeout_rx,
                    &cancel_signal,
                    UpdateTimeoutCleanup {
                        state: &state,
                        emitter: &emitter,
                        trigger,
                        generation,
                    },
                )
                .await
            }
            None => task.await.map_err(|_| StatsigError::Mailbox)?,
        };

        diagnostics::try_enqueue_initialize_event(diagnostics, event_logger, &result);
        log_update_result(evaluations_loader.as_ref(), trigger, &result);
        result
    }

    pub(crate) fn exec_with_values(
        self,
        runtime: &ClientRuntime,
        values: &[u8],
        opts: BootstrapValuesOpts,
        refresh: RefreshMode,
    ) -> Result<UpdateOutcome, StatsigError> {
        let trigger = self.trigger;
        let evaluations_loader = Arc::clone(&self.evaluations_loader);

        debug!(trigger = ?trigger, "{}", trigger.start_message());

        let (result, reservation, snapshot, is_exact_evaluation_identity_match) =
            self.run_sync_with_values_update(values, opts)?;
        let request = self.prepare_request(&reservation);
        let baseline = Some((Arc::clone(&snapshot), is_exact_evaluation_identity_match));
        let background_cache = CacheStepResult {
            applied: true,
            outcome: CacheOutcome::Skipped,
            snapshot: Some(snapshot),
            use_as_fresh_baseline: true,
            is_exact_evaluation_identity_match,
        };
        if let Err(error) = self.spawn_background_refresh(
            runtime,
            reservation,
            request,
            baseline,
            background_cache,
            refresh,
        ) {
            sdk_err!(
                bind = self,
                statsig_error = error;
                "failed to start Statsig background local refresh"
            );
        }
        let result = Ok(result);
        log_update_result(evaluations_loader.as_ref(), trigger, &result);
        result
    }

    pub(crate) fn exec_with_cache(
        self,
        runtime: &ClientRuntime,
        refresh: RefreshMode,
    ) -> Result<UpdateOutcome, StatsigError> {
        let trigger = self.trigger;
        let evaluations_loader = Arc::clone(&self.evaluations_loader);

        debug!(trigger = ?trigger, "{}", trigger.start_message());

        let reservation = self.reserve_update()?;
        let request = self.prepare_request(&reservation);
        let cache = self.try_apply_cache(&reservation, &request);
        let baseline = cache.owned_fresh_baseline();
        let background_cache = cache.clone();
        let result = self.finalize_cache_only(&reservation, cache);

        if let Err(error) = self.spawn_background_refresh(
            runtime,
            reservation,
            request,
            baseline,
            background_cache,
            refresh,
        ) {
            sdk_err!(
                bind = self,
                statsig_error = error;
                "failed to start Statsig background local refresh"
            );
        }

        log_update_result(evaluations_loader.as_ref(), trigger, &result);
        result
    }

    async fn run_reserved_async_update(
        &self,
        reservation: UpdateReservation,
        diagnostics: &mut Option<DiagnosticsTracker>,
        deadline: Option<OperationDeadline>,
        cancel_signal: OperationCancelSignal,
        fresh_value_policy: FreshValuePolicy,
    ) -> Result<UpdateOutcome, StatsigError> {
        check_cancelled(&cancel_signal, deadline)?;
        let request = self.prepare_request(&reservation);
        check_cancelled(&cancel_signal, deadline)?;
        let cache = self.try_apply_cache(&reservation, &request);
        check_cancelled(&cancel_signal, deadline)?;
        let fresh = self
            .fetch_fresh(&reservation, &request, &cache, diagnostics)
            .await;
        check_cancelled(&cancel_signal, deadline)?;

        self.finalize(
            &reservation,
            cache,
            fresh,
            FreshOutcome::Updated,
            diagnostics,
            fresh_value_policy,
        )
    }

    fn run_sync_with_values_update(
        &self,
        values: &[u8],
        opts: BootstrapValuesOpts,
    ) -> Result<
        (
            UpdateOutcome,
            UpdateReservation,
            Arc<EvaluationsSnapshot>,
            bool,
        ),
        StatsigError,
    > {
        let reservation = self.reserve_update()?;
        let (snapshot, is_exact_evaluation_identity_match) = self
            .parse_bootstrap_values(values, &reservation, opts.validation_policy)
            .inspect_err(|_| self.finalize_failed_bootstrap_values(&reservation))?;
        self.warm_bootstrap_cache_values(&reservation, &snapshot);

        let mut diagnostics = None;
        let result = self.finalize(
            &reservation,
            CacheStepResult::skipped(),
            FreshResult::Updated(Arc::clone(&snapshot)),
            FreshOutcome::Skipped,
            &mut diagnostics,
            FreshValuePolicy::AllowFallback,
        )?;

        Ok((
            result,
            reservation,
            snapshot,
            is_exact_evaluation_identity_match,
        ))
    }

    fn finalize_cache_only(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
    ) -> Result<UpdateOutcome, StatsigError> {
        if !cache.has_cache_or_previous_values(reservation) {
            return self.complete_no_values(reservation, cache).result;
        }

        let next = self.try_finalize_loading_for_generation(reservation.generation);
        let (next, cache_outcome) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return completed.result,
        };

        Ok(build_outcome_from_state(
            next.as_ref(),
            cache_outcome,
            FreshOutcome::Skipped,
        ))
    }

    fn parse_bootstrap_values(
        &self,
        values: &[u8],
        reservation: &UpdateReservation,
        validation_policy: BootstrapValidationPolicy,
    ) -> Result<(Arc<EvaluationsSnapshot>, bool), StatsigError> {
        let response = InitializeResponseParser::parse(values)?;
        let validation_issue = bootstrap_validation_issue(
            &response,
            reservation.user.inner(),
            reservation.stable_id.as_ref(),
            validation_policy,
        )?;
        let snapshot =
            EvaluationsSnapshot::from_initialize_response(response, EvaluationsSource::Bootstrap);
        match snapshot {
            Some(snapshot) => Ok((
                Arc::new(snapshot.with_bootstrap_validation_issue(validation_issue)),
                validation_issue.is_none(),
            )),
            None => Err(StatsigError::NoValues),
        }
    }

    fn warm_bootstrap_cache_values(
        &self,
        reservation: &UpdateReservation,
        snapshot: &Arc<EvaluationsSnapshot>,
    ) {
        self.evaluations_loader
            .warm_in_memory_cache_values_with_snapshot(
                reservation.user.evaluations_cache_key(),
                Arc::clone(&reservation.stable_id),
                reservation.user.evaluation_identity_hash(),
                snapshot,
            );
    }

    fn prepare_request(&self, reservation: &UpdateReservation) -> EvaluationsLoadRequest {
        EvaluationsLoadRequest {
            user: Arc::clone(&reservation.user),
            cache_key: reservation.user.evaluations_cache_key(),
            stable_id: Arc::clone(&reservation.stable_id),
        }
    }

    fn spawn_background_refresh(
        &self,
        runtime: &ClientRuntime,
        reservation: UpdateReservation,
        request: EvaluationsLoadRequest,
        baseline: Option<(Arc<EvaluationsSnapshot>, bool)>,
        background_cache: CacheStepResult,
        refresh: RefreshMode,
    ) -> Result<(), StatsigError> {
        match refresh {
            RefreshMode::None => return Ok(()),
            RefreshMode::WarmCache => {
                self.spawn_background_cache_refresh(runtime, request, baseline)?
            }
            RefreshMode::ReplaceCurrent => self.spawn_background_publish_refresh(
                runtime,
                reservation,
                request,
                background_cache,
            )?,
        }

        Ok(())
    }

    fn spawn_background_cache_refresh(
        &self,
        runtime: &ClientRuntime,
        request: EvaluationsLoadRequest,
        baseline: Option<(Arc<EvaluationsSnapshot>, bool)>,
    ) -> Result<(), StatsigError> {
        let evaluations_loader = Arc::clone(&self.evaluations_loader);

        let _refresh_task = runtime.spawn(async move {
            let mut diagnostics = None;
            let previous_snapshot =
                baseline
                    .as_ref()
                    .map(|(snapshot, is_exact_evaluation_identity_match)| {
                        PreviousEvaluationsBaseline {
                            snapshot: snapshot.as_ref(),
                            is_exact_evaluation_identity_match: *is_exact_evaluation_identity_match,
                        }
                    });

            if let Err(error) = evaluations_loader
                .get_fresh_data(&request, previous_snapshot, &mut diagnostics)
                .await
            {
                sdk_err!(
                    bind = evaluations_loader.as_ref(),
                    statsig_error = error;
                    "Statsig background cache refresh failed"
                );
            }
        })?;

        Ok(())
    }

    fn spawn_background_publish_refresh(
        &self,
        runtime: &ClientRuntime,
        reservation: UpdateReservation,
        request: EvaluationsLoadRequest,
        background_cache: CacheStepResult,
    ) -> Result<(), StatsigError> {
        let operation = self.clone();

        let _refresh_task = runtime.spawn(async move {
            let mut diagnostics = None;
            let fresh = operation
                .fetch_fresh(&reservation, &request, &background_cache, &mut diagnostics)
                .await;
            if let Err(error) = operation.finalize(
                &reservation,
                background_cache,
                fresh,
                FreshOutcome::Updated,
                &mut diagnostics,
                FreshValuePolicy::AllowFallback,
            ) {
                sdk_err!(
                    bind = operation,
                    statsig_error = error;
                    "Statsig background live refresh failed"
                );
            }
        })?;

        Ok(())
    }

    fn try_apply_cache(
        &self,
        reservation: &UpdateReservation,
        request: &EvaluationsLoadRequest,
    ) -> CacheStepResult {
        let cache_data = self.evaluations_loader.get_cached_data(request);
        let outcome = cache_outcome(&cache_data);

        let (snapshot, is_exact_evaluation_identity_match) = match cache_data {
            CachedDataResult::Hit(hit) => {
                (Some(hit.snapshot), hit.is_exact_evaluation_identity_match)
            }
            CachedDataResult::Miss | CachedDataResult::Rejected(_) => (None, false),
        };

        let use_as_fresh_baseline = snapshot.as_deref().is_some_and(|snapshot| {
            should_use_cache_snapshot_as_baseline(
                snapshot,
                reservation.previous_snapshot.as_deref(),
            )
        });

        let should_apply_cache =
            snapshot.is_some() && (!reservation.preserved_current_values || use_as_fresh_baseline);
        let applied = if should_apply_cache {
            match snapshot.as_ref() {
                Some(snapshot) => self
                    .try_apply_loaded_data_for_generation(
                        reservation,
                        Arc::clone(snapshot),
                        LoadingStatus::Loading,
                    )
                    .is_some(),
                None => false,
            }
        } else {
            false
        };

        CacheStepResult {
            applied,
            outcome,
            snapshot,
            use_as_fresh_baseline,
            is_exact_evaluation_identity_match,
        }
    }

    async fn fetch_fresh(
        &self,
        reservation: &UpdateReservation,
        request: &EvaluationsLoadRequest,
        cache: &CacheStepResult,
        diagnostics: &mut Option<DiagnosticsTracker>,
    ) -> FreshResult {
        let previous_snapshot = cache.fresh_baseline(reservation);
        match self
            .evaluations_loader
            .get_fresh_data(request, previous_snapshot, diagnostics)
            .await
        {
            Ok(EvaluationsLoadResult::Updated(snapshot)) => FreshResult::Updated(snapshot),
            Ok(EvaluationsLoadResult::NoUpdates(source)) => FreshResult::NotUpdated(source),
            Err(error) => FreshResult::Error(error),
        }
    }

    fn finalize(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        fresh: FreshResult,
        updated_fresh_outcome: FreshOutcome,
        diagnostics: &mut Option<DiagnosticsTracker>,
        fresh_value_policy: FreshValuePolicy,
    ) -> Result<UpdateOutcome, StatsigError> {
        let completed = match fresh {
            FreshResult::Updated(snapshot) => self.finalize_with_updates(
                reservation,
                cache,
                snapshot,
                updated_fresh_outcome,
                diagnostics,
            ),
            FreshResult::NotUpdated(source) => {
                self.finalize_with_no_updates(reservation, cache, source)
            }
            FreshResult::Error(error) => {
                diagnostics::try_set_initialize_fresh_failure(diagnostics, &error);
                if cache.has_cache_or_previous_values(reservation) {
                    self.finalize_err_with_values(reservation, cache, error, fresh_value_policy)
                } else {
                    self.finalize_err_without_values(reservation, cache, error)
                }
            }
        };

        if let Some(source_info) = completed.source_info.as_ref() {
            diagnostics::try_set_initialize_source_info(diagnostics, source_info);
        }

        completed.result
    }

    fn finalize_with_updates(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        snapshot: Arc<EvaluationsSnapshot>,
        updated_fresh_outcome: FreshOutcome,
        diagnostics: &mut Option<DiagnosticsTracker>,
    ) -> CompletedUpdate {
        diagnostics::try_mark_initialize_process_start(diagnostics);
        let next = self.try_apply_loaded_data_for_generation(
            reservation,
            Arc::clone(&snapshot),
            LoadingStatus::Ready,
        );
        let applied = next.is_some();
        diagnostics::try_mark_initialize_process_end(
            diagnostics,
            applied && snapshot.has_update_payload(),
        );

        let (next, cache_outcome) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return *completed,
        };
        if !snapshot.has_update_payload() {
            return CompletedUpdate::from_state(next.as_ref(), Err(StatsigError::NoValues));
        }

        CompletedUpdate::from_state(
            next.as_ref(),
            Ok(build_outcome_from_state(
                next.as_ref(),
                cache_outcome,
                updated_fresh_outcome,
            )),
        )
    }

    fn finalize_with_no_updates(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        source: EvaluationsSource,
    ) -> CompletedUpdate {
        if cache.has_cache_or_previous_values(reservation) {
            return self.complete_not_updated_with_values(reservation, cache, source);
        }

        self.complete_no_values(reservation, cache)
    }

    fn complete_not_updated_with_values(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        source: EvaluationsSource,
    ) -> CompletedUpdate {
        let next = self.try_update_source_for_generation(
            reservation.generation,
            not_modified_source_for(source),
        );
        let (next, cache_outcome) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return *completed,
        };

        CompletedUpdate::from_state(
            next.as_ref(),
            Ok(build_outcome_from_state(
                next.as_ref(),
                cache_outcome,
                FreshOutcome::NotModified,
            )),
        )
    }

    fn complete_no_values(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
    ) -> CompletedUpdate {
        let next = self.try_finalize_no_values_for_generation(reservation.generation);
        let (next, _) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return *completed,
        };

        CompletedUpdate::from_state(next.as_ref(), Err(StatsigError::NoValues))
    }

    fn finalize_err_with_values(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        error: StatsigError,
        fresh_value_policy: FreshValuePolicy,
    ) -> CompletedUpdate {
        let next = self.try_finalize_loading_for_generation(reservation.generation);
        let (next, cache_outcome) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return *completed,
        };

        if fresh_value_policy == FreshValuePolicy::RequireFresh {
            return CompletedUpdate::from_state(next.as_ref(), Err(error));
        }

        sdk_err!(
            bind = self,
            statsig_error = error;
            trigger = ?self.trigger,
            "Statsig fresh load failed after applying existing evaluations"
        );

        CompletedUpdate::from_state(
            next.as_ref(),
            Ok(build_outcome_from_state(
                next.as_ref(),
                cache_outcome,
                FreshOutcome::Failed(error.to_string()),
            )),
        )
    }

    fn finalize_err_without_values(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        error: StatsigError,
    ) -> CompletedUpdate {
        let next = self.try_finalize_no_values_for_generation(reservation.generation);
        let (next, _) = match self.state_or_superseded(reservation, cache, next) {
            Ok(applied) => applied,
            Err(completed) => return *completed,
        };

        CompletedUpdate::from_state(next.as_ref(), Err(error))
    }

    fn state_or_superseded(
        &self,
        reservation: &UpdateReservation,
        cache: CacheStepResult,
        next: Option<Arc<ClientState>>,
    ) -> Result<(Arc<ClientState>, CacheOutcome), Box<CompletedUpdate>> {
        match next {
            Some(next) => Ok((next, cache.outcome)),
            None => {
                Err(Box::new(CompletedUpdate::without_source(Ok(self
                    .superseded_outcome(
                        reservation.generation,
                        cache.outcome,
                    )))))
            }
        }
    }

    fn reserve_update(&self) -> Result<UpdateReservation, StatsigError> {
        loop {
            let current = self.state.load_full();
            self.validate_update_allowed(current.as_ref())?;

            let generation = current.generation + 1;
            let (user, same_user) = self.target.resolve_for_state(current.as_ref());
            let preserved_current_values = same_user && current.snapshot.has_update_payload();
            let previous_snapshot = if preserved_current_values {
                Some(Arc::clone(&current.snapshot))
            } else {
                None
            };
            let next = if let Some(snapshot) = previous_snapshot.as_ref() {
                Arc::new(ClientState::loading_with_current_values(
                    Arc::clone(&user),
                    Arc::clone(snapshot),
                    generation,
                ))
            } else {
                Arc::new(ClientState::loading_for_user(Arc::clone(&user), generation))
            };
            let actual = self.state.compare_and_swap(&current, Arc::clone(&next));
            if !Arc::ptr_eq(&current, &actual) {
                continue;
            }

            let source = if preserved_current_values {
                None
            } else {
                Some(EvaluationsSource::NoValues)
            };
            self.emit_state_updated(current.as_ref(), next.as_ref(), source);
            Self::log_evaluations_snapshot_updated(next.snapshot.as_ref());
            let stable_id = self.stable_id.resolve(user.as_ref());

            return Ok(UpdateReservation {
                generation,
                preserved_current_values,
                previous_snapshot,
                stable_id,
                user,
            });
        }
    }

    fn finalize_failed_bootstrap_values(&self, reservation: &UpdateReservation) {
        if reservation.preserved_current_values {
            let _ = self.try_finalize_loading_for_generation(reservation.generation);
            return;
        }

        let _ = self.try_finalize_no_values_for_generation(reservation.generation);
    }

    fn validate_update_allowed(&self, current: &ClientState) -> Result<(), StatsigError> {
        if !trigger_rejects_existing_values(self.trigger) {
            return Ok(());
        }

        if current.loading_status == LoadingStatus::Loading {
            return Err(StatsigError::AlreadyInitializing);
        }

        if current.snapshot.has_update_payload() {
            return Err(StatsigError::AlreadyInitialized);
        }

        Ok(())
    }

    fn try_apply_loaded_data_for_generation(
        &self,
        reservation: &UpdateReservation,
        snapshot: Arc<EvaluationsSnapshot>,
        loading_status: LoadingStatus,
    ) -> Option<Arc<ClientState>> {
        let source = source_for_snapshot(snapshot.as_ref());

        self.publish_state_for_generation(reservation.generation, Some(source), move |_| {
            ClientState::with_user_and_loaded_data(
                Arc::clone(&reservation.user),
                Arc::clone(&snapshot),
                reservation.generation,
                loading_status,
            )
        })
    }

    fn try_update_source_for_generation(
        &self,
        reserved_generation: u64,
        source: EvaluationsSource,
    ) -> Option<Arc<ClientState>> {
        self.publish_state_for_generation(reserved_generation, Some(source), move |current| {
            ClientState::preserving_values_with_source(current, source)
        })
    }

    fn try_finalize_no_values_for_generation(
        &self,
        reserved_generation: u64,
    ) -> Option<Arc<ClientState>> {
        self.publish_state_for_generation(
            reserved_generation,
            Some(EvaluationsSource::NoValues),
            ClientState::finalized_no_values,
        )
    }

    fn try_finalize_loading_for_generation(
        &self,
        reserved_generation: u64,
    ) -> Option<Arc<ClientState>> {
        self.publish_state_for_generation(
            reserved_generation,
            None,
            ClientState::ready_with_current_snapshot,
        )
    }

    fn publish_state_for_generation<F>(
        &self,
        generation: u64,
        source: Option<EvaluationsSource>,
        mut build_next: F,
    ) -> Option<Arc<ClientState>>
    where
        F: FnMut(&ClientState) -> ClientState,
    {
        loop {
            let current = self.state.load_full();
            if current.generation != generation {
                debug!(
                    update_generation = generation,
                    current_generation = current.generation,
                    "discarded superseded Statsig state update"
                );
                return None;
            }

            let next = Arc::new(build_next(current.as_ref()));
            let actual = self.state.compare_and_swap(&current, Arc::clone(&next));
            if !Arc::ptr_eq(&current, &actual) {
                continue;
            }

            self.emit_state_updated(current.as_ref(), next.as_ref(), source);
            Self::log_evaluations_snapshot_updated(next.snapshot.as_ref());
            return Some(next);
        }
    }

    fn superseded_outcome(&self, generation: u64, cache: CacheOutcome) -> UpdateOutcome {
        UpdateOutcome {
            generation,
            cache,
            fresh: FreshOutcome::Superseded,
            published_source: current_published_source(&self.state),
        }
    }

    fn emit_state_updated(
        &self,
        previous: &ClientState,
        next: &ClientState,
        source: Option<EvaluationsSource>,
    ) {
        self.emitter
            .emit_state_updated(previous, next, self.trigger, source);
    }

    fn log_evaluations_snapshot_updated(snapshot: &EvaluationsSnapshot) {
        let gate_count = snapshot.gate_count();
        let source_info = snapshot.source_info();
        debug!(
            gate_count,
            source = ?source_info.source(),
            received_at = ?source_info.received_at(),
            "Statsig evaluations snapshot updated"
        );
    }
}

fn trigger_rejects_existing_values(trigger: EvaluationsUpdateTrigger) -> bool {
    matches!(
        trigger,
        EvaluationsUpdateTrigger::Initialize | EvaluationsUpdateTrigger::InitializeLocal
    )
}

impl_sdk_err_bindings!(EvaluationsUpdateOperation, inherit = evaluations_loader);

type UpdateTaskResult = (
    Result<UpdateOutcome, StatsigError>,
    Option<DiagnosticsTracker>,
);

async fn await_update_task_with_deadline(
    mut task: JoinHandle<UpdateTaskResult>,
    deadline: OperationDeadline,
    mut timeout_rx: tokio::sync::oneshot::Receiver<()>,
    cancel_signal: &OperationCancelSignal,
    cleanup: UpdateTimeoutCleanup<'_>,
) -> UpdateTaskResult {
    tokio::select! {
        result = &mut task => match result {
            Ok(result) => result,
            Err(_) => (Err(StatsigError::Mailbox), None),
        },
        _ = &mut timeout_rx => {
            cancel_signal.cancel();
            task.abort();
            finalize_cancelled_generation(
                cleanup.state,
                cleanup.emitter,
                cleanup.trigger,
                cleanup.generation,
            );
            (Err(deadline.timeout_error()), None)
        }
    }
}

fn check_cancelled(
    cancel_signal: &OperationCancelSignal,
    deadline: Option<OperationDeadline>,
) -> Result<(), StatsigError> {
    let Some(deadline) = deadline else {
        return Ok(());
    };

    cancel_signal.check(deadline)
}

fn finalize_cancelled_generation(
    state: &SharedClientState,
    emitter: &StatsigClientEmitter,
    trigger: EvaluationsUpdateTrigger,
    generation: u64,
) {
    loop {
        let current = state.load_full();
        if current.generation != generation || current.loading_status != LoadingStatus::Loading {
            return;
        }

        let source = if current.snapshot.has_update_payload() {
            None
        } else {
            Some(EvaluationsSource::NoValues)
        };
        let next = if current.snapshot.has_update_payload() {
            Arc::new(ClientState::ready_with_current_snapshot(current.as_ref()))
        } else {
            Arc::new(ClientState::finalized_no_values(current.as_ref()))
        };

        let actual = state.compare_and_swap(&current, Arc::clone(&next));
        if !Arc::ptr_eq(&current, &actual) {
            continue;
        }

        emitter.emit_state_updated(current.as_ref(), next.as_ref(), trigger, source);
        EvaluationsUpdateOperation::log_evaluations_snapshot_updated(next.snapshot.as_ref());
        return;
    }
}

fn log_update_result(
    sdk_err_context: &impl SdkErrBindings,
    trigger: EvaluationsUpdateTrigger,
    result: &Result<UpdateOutcome, StatsigError>,
) {
    match result {
        Ok(update_result) => {
            debug!(trigger = ?trigger, result = ?update_result, "{}", trigger.success_message());
        }
        Err(error @ StatsigError::OperationTimeout { operation, timeout }) => {
            sdk_err!(
                bind = sdk_err_context,
                statsig_error = error,
                extra = {
                    "marker" => "operation_timeout",
                    "operation" => *operation,
                    "timeoutMs" => timeout.as_millis(),
                };
                trigger = ?trigger,
                operation,
                timeout_ms = timeout.as_millis(),
                "{}",
                trigger.failure_message()
            );
        }
        Err(error) => {
            sdk_err!(
                bind = sdk_err_context,
                statsig_error = error;
                trigger = ?trigger,
                "{}",
                trigger.failure_message()
            );
        }
    }
}

fn source_for_snapshot(snapshot: &EvaluationsSnapshot) -> EvaluationsSource {
    if snapshot.has_update_payload() {
        snapshot.source_info().source()
    } else {
        EvaluationsSource::NoValues
    }
}

fn not_modified_source_for(source: EvaluationsSource) -> EvaluationsSource {
    match source {
        EvaluationsSource::Network => EvaluationsSource::NetworkNotModified,
        source => source,
    }
}

fn cache_outcome(cache_data: &CachedDataResult) -> CacheOutcome {
    match cache_data {
        CachedDataResult::Hit(_) => CacheOutcome::Hit,
        CachedDataResult::Miss => CacheOutcome::Miss,
        CachedDataResult::Rejected(reason) => CacheOutcome::Rejected(reason.clone()),
    }
}

fn bootstrap_validation_issue(
    response: &crate::evaluations::init_response::InitializeResponse,
    current_user: &StatsigUser,
    current_stable_id: &str,
    policy: BootstrapValidationPolicy,
) -> Result<Option<BootstrapValidationIssue>, StatsigError> {
    let crate::evaluations::init_response::InitializeResponse::Update(response) = response else {
        return Ok(None);
    };

    let Some(bootstrap_user) = response.user.as_ref() else {
        return apply_bootstrap_validation_policy(
            BootstrapValidationIssue::MissingUser,
            policy.missing_user,
        );
    };

    if !bootstrap_identity_anchors_match(current_user, bootstrap_user) {
        return Err(invalid_bootstrap(BootstrapValidationIssue::UserMismatch));
    }

    let stable_id_mismatch = bootstrap_stable_id(bootstrap_user) != Some(current_stable_id);
    let partial_user_match = !bootstrap_evaluation_fields_match(current_user, bootstrap_user);

    if stable_id_mismatch && policy.stable_id_mismatch == BootstrapValidationAction::Reject {
        return Err(invalid_bootstrap(
            BootstrapValidationIssue::StableIdMismatch,
        ));
    }

    if partial_user_match && policy.partial_user_match == BootstrapValidationAction::Reject {
        return Err(invalid_bootstrap(
            BootstrapValidationIssue::PartialUserMatch,
        ));
    }

    if stable_id_mismatch {
        return Ok(Some(BootstrapValidationIssue::StableIdMismatch));
    }

    if partial_user_match {
        return Ok(Some(BootstrapValidationIssue::PartialUserMatch));
    }

    Ok(None)
}

fn apply_bootstrap_validation_policy(
    issue: BootstrapValidationIssue,
    action: BootstrapValidationAction,
) -> Result<Option<BootstrapValidationIssue>, StatsigError> {
    match action {
        BootstrapValidationAction::Reject => Err(invalid_bootstrap(issue)),
        BootstrapValidationAction::Allow => Ok(Some(issue)),
    }
}

fn invalid_bootstrap(issue: BootstrapValidationIssue) -> StatsigError {
    StatsigError::InvalidBootstrap { issue }
}

fn bootstrap_identity_anchors_match(
    current_user: &StatsigUser,
    bootstrap_user: &StatsigUser,
) -> bool {
    current_user.user_id == bootstrap_user.user_id
        && custom_ids_match_without_stable_id(
            current_user.custom_ids.as_ref(),
            bootstrap_user.custom_ids.as_ref(),
        )
}

fn bootstrap_evaluation_fields_match(
    current_user: &StatsigUser,
    bootstrap_user: &StatsigUser,
) -> bool {
    current_user.user_id == bootstrap_user.user_id
        && custom_ids_match_without_stable_id(
            current_user.custom_ids.as_ref(),
            bootstrap_user.custom_ids.as_ref(),
        )
        && current_user.email == bootstrap_user.email
        && current_user.ip == bootstrap_user.ip
        && current_user.user_agent == bootstrap_user.user_agent
        && current_user.country == bootstrap_user.country
        && current_user.locale == bootstrap_user.locale
        && current_user.app_version == bootstrap_user.app_version
        && current_user.custom == bootstrap_user.custom
        && current_user.private_attributes == bootstrap_user.private_attributes
}

fn bootstrap_stable_id(user: &StatsigUser) -> Option<&str> {
    user.custom_ids
        .as_ref()
        .and_then(|custom_ids| custom_ids.get("stableID"))
        .map(String::as_str)
}

fn custom_ids_match_without_stable_id(
    current_custom_ids: Option<&StatsigUserCustomIds>,
    bootstrap_custom_ids: Option<&StatsigUserCustomIds>,
) -> bool {
    custom_id_count_without_stable_id(current_custom_ids)
        == custom_id_count_without_stable_id(bootstrap_custom_ids)
        && current_custom_ids.is_none_or(|custom_ids| {
            custom_ids
                .iter()
                .filter(|(key, _)| key.as_str() != "stableID")
                .all(|(key, value)| {
                    bootstrap_custom_ids.and_then(|custom_ids| custom_ids.get(key)) == Some(value)
                })
        })
}

fn custom_id_count_without_stable_id(custom_ids: Option<&StatsigUserCustomIds>) -> usize {
    custom_ids
        .map(|custom_ids| {
            custom_ids
                .keys()
                .filter(|key| key.as_str() != "stableID")
                .count()
        })
        .unwrap_or_default()
}

fn build_outcome_from_state(
    state: &ClientState,
    cache: CacheOutcome,
    fresh: FreshOutcome,
) -> UpdateOutcome {
    UpdateOutcome {
        generation: state.generation,
        cache,
        fresh,
        published_source: UpdateValuesSource::from_evaluations_source(
            state.snapshot.source_info().source(),
        ),
    }
}

fn current_published_source(state: &SharedClientState) -> UpdateValuesSource {
    UpdateValuesSource::from_evaluations_source(state.load().snapshot.source_info().source())
}

fn should_use_cache_snapshot_as_baseline(
    cache: &EvaluationsSnapshot,
    current: Option<&EvaluationsSnapshot>,
) -> bool {
    let current = match current {
        Some(current) => current,
        None => return true,
    };

    match (snapshot_since_time(cache), snapshot_since_time(current)) {
        (Some(cache_since_time), Some(current_since_time)) => {
            cache_since_time >= current_since_time
        }
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => true,
    }
}

fn snapshot_since_time(snapshot: &EvaluationsSnapshot) -> Option<u64> {
    snapshot
        .previous_evaluations_metadata()
        .map(|metadata| metadata.since_time)
}
