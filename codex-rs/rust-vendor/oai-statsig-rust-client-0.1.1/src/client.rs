use std::sync::Arc;

use tracing::debug;
use uuid::Uuid;

use crate::diagnostics::DiagnosticsTracker;
use crate::error::StatsigError;
use crate::evaluations::evaluations_loader::EvaluationsLoader;
use crate::evaluations::evaluations_store::{ClientState, EvaluationLookup, SharedClientState};
use crate::evaluations::evaluations_update::{
    EvaluationsUpdateOperation, EvaluationsUpdateTarget, EvaluationsUpdateTrigger,
};
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, LayerEvaluation, ParameterStoreConfig,
};
use crate::event::{ExposureTrigger, LogEvent, QueuedEvent};
use crate::events::event_logging::EventLogger;
use crate::internal::client_lifecycle::ClientLifecycle;
use crate::internal::client_runtime::ClientRuntime;
use crate::internal::error_observer::{impl_sdk_err_bindings, sdk_err};
use crate::internal::operation_timeout::{
    INITIALIZE_OPERATION, OperationDeadline, SHUTDOWN_OPERATION, UPDATE_USER_OPERATION,
};
use crate::internal::stable_id::StableIdResolver;
use crate::options::{
    DynamicConfigEvaluationOpts, ExperimentEvaluationOpts, ExposureLoggingMode,
    FeatureGateEvaluationOpts, InitializeOpts, LayerEvaluationOpts, ParameterStoreEvaluationOpts,
    RefreshMode, ShutdownOpts, StatsigOptions, UpdateStrategy, UpdateUserOpts,
};
use crate::sdk_event_emitter::StatsigClientEmitter;
use crate::statsig_name::StatsigName;
use crate::statsig_types::{
    DynamicConfig, EvaluationDetails, Experiment, FeatureGate, Layer, ParameterStore,
};
use crate::update::UpdateOutcome;
use crate::user::StatsigUser;
use crate::user_internal::StatsigUserInternal;

/// Statsig SDK client backed by an in-memory evaluations snapshot and event logger.
#[derive(Clone)]
pub struct StatsigClient {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    emitter: StatsigClientEmitter,
    logger: EventLogger,
    evaluations_loader: Arc<EvaluationsLoader>,
    lifecycle: Arc<ClientLifecycle>,
    options: Arc<StatsigOptions>,
    runtime: ClientRuntime,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    stable_id: Arc<StableIdResolver>,
    state: SharedClientState,
}

pub(crate) struct LayerLookup {
    pub(crate) lookup: EvaluationLookup<LayerEvaluation>,
    pub(crate) user: Arc<StatsigUserInternal>,
    pub(crate) opts: LayerEvaluationOpts,
}

impl_sdk_err_bindings!(
    ClientInner,
    sdk_key = sdk_key,
    session_id = session_id,
    options = options
);
impl_sdk_err_bindings!(StatsigClient, inherit = inner);

impl StatsigClient {
    /// Creates a client with the default Statsig endpoints and event logging settings.
    ///
    /// Construction does not fetch evaluations or start event logging work; call
    /// [`StatsigClient::initialize`] before relying on network values.
    pub fn new(sdk_key: impl Into<String>, user: StatsigUser) -> Result<Self, StatsigError> {
        Self::with_options(sdk_key, user, StatsigOptions::default())
    }

    /// Creates a client with custom endpoints and event logging options.
    ///
    /// Like [`StatsigClient::new`], this only constructs the client. Evaluation
    /// data and event logger background work start later through
    /// [`StatsigClient::initialize`] or [`StatsigClient::initialize_local`].
    /// When [`StatsigOptions::with_runtime_handle`] is used, that runtime is
    /// used after initialization starts; otherwise initialization starts a
    /// background thread with a current-thread Tokio runtime.
    pub fn with_options(
        sdk_key: impl Into<String>,
        user: StatsigUser,
        options: StatsigOptions,
    ) -> Result<Self, StatsigError> {
        let sdk_key = Arc::<str>::from(sdk_key.into());
        debug!("\n{}", options.log_summary());
        options.validate()?;

        let options = Arc::new(options);
        let session_id = Arc::<str>::from(Uuid::new_v4().to_string());
        let root_cache_directory = options.resolved_root_cache_directory(sdk_key.as_ref());

        let user = StatsigUserInternal::new_with_options(sdk_key.as_ref(), user, options.as_ref());
        let state = ClientState::shared(user);
        let emitter = StatsigClientEmitter::default();
        let lifecycle = Arc::new(ClientLifecycle::new());
        let stable_id = Arc::new(StableIdResolver::new(
            &sdk_key,
            options.stable_id_adapter(),
            root_cache_directory,
            Arc::clone(&options),
        ));
        let event_logger = EventLogger::new(
            &sdk_key,
            &session_id,
            &options,
            &state,
            &stable_id,
            &lifecycle,
        );
        let evaluations_loader = Arc::new(EvaluationsLoader::new(&sdk_key, &session_id, &options));
        let runtime = ClientRuntime::new(&sdk_key, &session_id, &options);
        debug!("Statsig client constructed");

        Ok(Self {
            inner: Arc::new(ClientInner {
                emitter,
                logger: event_logger,
                evaluations_loader,
                lifecycle,
                options,
                runtime,
                sdk_key,
                session_id,
                stable_id,
                state,
            }),
        })
    }

    /// Returns the SDK event subscription handle.
    ///
    /// Use `client.emitter().subscribe(...)` to observe evaluations, state
    /// changes, and shutdown events from this client.
    pub fn emitter(&self) -> &StatsigClientEmitter {
        &self.inner.emitter
    }

    /// Returns the current user and evaluation data snapshot.
    pub fn current_state(&self) -> ClientState {
        let inner = self.inner();
        inner
            .lifecycle
            .warn_after_shutdown("current_state", "returning cached state");
        inner.state.load().as_ref().clone()
    }

    /// Loads initial values for the current user from cache values when available and then
    /// from fresh sources.
    ///
    /// This is a one-time setup API. After values have been loaded, call
    /// [`StatsigClient::update_user`] with the current user to refresh them.
    pub async fn initialize(&self) -> Result<UpdateOutcome, StatsigError> {
        self.initialize_with_opts_impl(InitializeOpts::default(), "initialize")
            .await
    }

    /// Loads initial values with per-call initialize options.
    ///
    /// When a timeout is provided, it covers the full initialize call from
    /// entry to completion. If the timeout expires, the initialize task is
    /// cancelled on a best-effort basis, the client leaves `Loading`, and an
    /// [`StatsigError::OperationTimeout`] is returned.
    /// [`FreshValuePolicy`](crate::FreshValuePolicy) controls whether usable
    /// fallback values may satisfy the call when fresh loading fails.
    pub async fn initialize_with_opts(
        &self,
        opts: InitializeOpts,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.initialize_with_opts_impl(opts, "initialize_with_opts")
            .await
    }

    /// Loads initial values for the current user from a local source.
    ///
    /// [`UpdateStrategy::Cache`] loads cache values immediately and warms cache storage in the
    /// background. [`UpdateStrategy::Bootstrap`] applies strict caller-provided response bytes
    /// without a network request. Use the `WithOpts` variants to choose explicit refresh behavior.
    ///
    /// WARN: When used with [`RefreshMode::ReplaceCurrent`], evaluation results can change after
    /// this method returns as fresher values arrive in the background.
    pub fn initialize_local(
        &self,
        strategy: UpdateStrategy<'_>,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.reject_after_shutdown("initialize_local")?;
        let inner = self.inner();
        inner.runtime.start()?;
        inner.logger.start(&inner.runtime)?;
        let operation = EvaluationsUpdateOperation::new(
            &inner.evaluations_loader,
            &inner.stable_id,
            &inner.state,
            &inner.emitter,
            EvaluationsUpdateTarget::CurrentUser,
            EvaluationsUpdateTrigger::InitializeLocal,
        );

        match strategy {
            UpdateStrategy::Cache => {
                operation.exec_with_cache(&inner.runtime, RefreshMode::WarmCache)
            }
            UpdateStrategy::CacheWithOpts { refresh } => {
                operation.exec_with_cache(&inner.runtime, refresh)
            }
            UpdateStrategy::Bootstrap(values) => operation.exec_with_values(
                &inner.runtime,
                values,
                crate::BootstrapValuesOpts::default(),
                RefreshMode::None,
            ),
            UpdateStrategy::BootstrapWithOpts {
                values,
                opts,
                refresh,
            } => operation.exec_with_values(&inner.runtime, values, opts, refresh),
        }
    }

    /// Refreshes evaluation values for a user.
    ///
    /// When the user matches the current user, this refreshes values while preserving the
    /// current snapshot until cache or fresh values are available. When the user is different,
    /// this makes the replacement user current, applies any cache values for that user, and
    /// then refreshes from fresh sources.
    pub async fn update_user(&self, user: StatsigUser) -> Result<UpdateOutcome, StatsigError> {
        self.update_user_with_opts_impl(user, UpdateUserOpts::default(), "update_user")
            .await
    }

    /// Refreshes evaluation values for a user with per-call update options.
    ///
    /// When a timeout is provided, it covers the full user update call from
    /// entry to completion. If the timeout expires, the update task is
    /// cancelled on a best-effort basis, the client leaves `Loading`, and an
    /// [`StatsigError::OperationTimeout`] is returned.
    /// [`FreshValuePolicy`](crate::FreshValuePolicy) controls whether usable
    /// fallback values may satisfy the call when fresh loading fails.
    pub async fn update_user_with_opts(
        &self,
        user: StatsigUser,
        opts: UpdateUserOpts,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.update_user_with_opts_impl(user, opts, "update_user_with_opts")
            .await
    }

    /// Replaces the current user and loads evaluation values from a local source.
    ///
    /// [`UpdateStrategy::Cache`] loads cache values immediately and warms cache storage in the
    /// background. [`UpdateStrategy::Bootstrap`] applies strict caller-provided response bytes
    /// without a network request. Use the `WithOpts` variants to choose explicit refresh behavior.
    ///
    /// WARN: When used with [`RefreshMode::ReplaceCurrent`], evaluation results can change after
    /// this method returns as fresher values arrive in the background.
    pub fn update_user_local(
        &self,
        user: StatsigUser,
        strategy: UpdateStrategy<'_>,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.reject_after_shutdown("update_user_local")?;
        let inner = self.inner();
        inner.runtime.start()?;
        inner.logger.start(&inner.runtime)?;
        let target =
            EvaluationsUpdateTarget::user(Arc::new(StatsigUserInternal::new_with_options(
                inner.sdk_key.as_ref(),
                user,
                inner.options.as_ref(),
            )));
        let operation = EvaluationsUpdateOperation::new(
            &inner.evaluations_loader,
            &inner.stable_id,
            &inner.state,
            &inner.emitter,
            target,
            EvaluationsUpdateTrigger::UpdateUserLocal,
        );

        match strategy {
            UpdateStrategy::Cache => {
                operation.exec_with_cache(&inner.runtime, RefreshMode::WarmCache)
            }
            UpdateStrategy::CacheWithOpts { refresh } => {
                operation.exec_with_cache(&inner.runtime, refresh)
            }
            UpdateStrategy::Bootstrap(values) => operation.exec_with_values(
                &inner.runtime,
                values,
                crate::BootstrapValuesOpts::default(),
                RefreshMode::None,
            ),
            UpdateStrategy::BootstrapWithOpts {
                values,
                opts,
                refresh,
            } => operation.exec_with_values(&inner.runtime, values, opts, refresh),
        }
    }

    /// Manually flushes queued events and returns the number successfully sent.
    ///
    /// Failed flushes are surfaced as errors after the event logger applies its
    /// retry and requeue policy.
    pub async fn flush_events(&self) -> Result<usize, StatsigError> {
        self.reject_after_shutdown("flush_events")?;
        let inner = self.inner();
        debug!("flushing Statsig events");
        match inner.logger.flush().await {
            Ok(event_count) => {
                debug!(event_count, "Statsig events flushed");
                Ok(event_count)
            }
            Err(error) => {
                sdk_err!(
                    bind = self,
                    statsig_error = error;
                    "Statsig event flush failed"
                );
                Err(error)
            }
        }
    }

    /// Queues a custom event to be included in a later event flush.
    ///
    /// Use [`StatsigClient::flush_events`] to force delivery before the next
    /// scheduled or size-triggered flush.
    pub fn log_event(&self, event: impl Into<LogEvent>) {
        if self.should_skip_event_after_shutdown("log_event") {
            return;
        }

        let inner = self.inner();
        let state = inner.state.load();
        inner
            .logger
            .enqueue(QueuedEvent::from_log_event(&state.user, event.into()));
    }

    /// Shuts down the client and waits for the configured shutdown strategy to complete.
    ///
    /// The shutdown behavior is configured through [`crate::ShutdownStrategy`]
    /// on [`crate::EventLoggingOptions`]. Calls made after shutdown emit a warning.
    pub async fn shutdown(&self) -> Result<(), StatsigError> {
        self.shutdown_with_opts(ShutdownOpts::default()).await
    }

    /// Shuts down the client with per-call shutdown options.
    ///
    /// When a timeout is provided, it covers the full shutdown call from entry
    /// to completion. If the timeout expires, remaining shutdown work is
    /// abandoned on a best-effort basis and [`StatsigError::OperationTimeout`]
    /// is returned.
    pub async fn shutdown_with_opts(&self, opts: ShutdownOpts) -> Result<(), StatsigError> {
        let inner = self.inner();
        let deadline = opts
            .timeout
            .map(|timeout| OperationDeadline::new(SHUTDOWN_OPERATION, timeout));
        debug!("shutting down Statsig client");
        if inner.logger.begin_shutdown() {
            inner.emitter.emit_pre_shutdown();
        }

        if !inner.logger.has_started() {
            let shutdown_result = inner.logger.shutdown().await;
            inner.runtime.shutdown();
            return shutdown_result;
        }

        let shutdown_result = match deadline {
            Some(deadline) => {
                let mut timeout_rx = inner.runtime.timeout_at(deadline.instant())?;
                match tokio::select! {
                    result = inner.logger.shutdown() => Some(result),
                    _ = &mut timeout_rx => None,
                } {
                    Some(result) => result,
                    None => {
                        let operation = deadline.operation();
                        let timeout = deadline.timeout();
                        let error = deadline.timeout_error();
                        sdk_err!(
                            bind = self,
                            statsig_error = error,
                            extra = {
                                "marker" => "operation_timeout",
                                "operation" => operation,
                                "timeoutMs" => timeout.as_millis(),
                            };
                            operation,
                            timeout_ms = timeout.as_millis(),
                            "Statsig shutdown timed out"
                        );
                        inner.logger.abandon();
                        inner.runtime.abandon();
                        return Err(error);
                    }
                }
            }
            None => inner.logger.shutdown().await,
        };
        inner.runtime.shutdown();
        shutdown_result
    }

    /// Checks a feature gate from the latest in-memory evaluations.
    ///
    /// Pass `"gate_name"` for static names, `Arc::clone(&name)` for shared
    /// runtime names, or `String` / `Arc<String>` to retain owned names without
    /// copying their contents.
    ///
    /// Missing gates and uninitialized clients return `false`. Successful calls
    /// log a gate exposure unless exposure logging is disabled globally.
    pub fn check_gate(&self, name: impl Into<StatsigName>) -> bool {
        let name = name.into();
        let lookup =
            self.lookup_feature_gate(&name, FeatureGateEvaluationOpts::default(), "check_gate");

        lookup
            .evaluation
            .as_ref()
            .is_some_and(|evaluation| evaluation.value)
    }

    /// Checks a feature gate with per-call exposure logging control.
    ///
    /// Pass `"gate_name"` for static names, `Arc::clone(&name)` for shared
    /// runtime names, or `String` / `Arc<String>` to retain owned names without
    /// copying their contents.
    ///
    /// Use this when a call should evaluate a gate without queuing an exposure,
    /// such as prefetching or diagnostic reads. When event logging remains
    /// enabled, names checked without exposures are still reported in aggregated
    /// `statsig::non_exposed_checks` events.
    pub fn check_gate_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: FeatureGateEvaluationOpts,
    ) -> bool {
        let name = name.into();
        let lookup = self.lookup_feature_gate(&name, opts, "check_gate_with_opts");

        lookup
            .evaluation
            .as_ref()
            .is_some_and(|evaluation| evaluation.value)
    }

    /// Gets a feature gate snapshot from the latest in-memory evaluations.
    ///
    /// The requested name is retained by the returned snapshot. Pass
    /// `"gate_name"` for static names, `Arc::clone(&name)` for shared runtime
    /// names, or `String` / `Arc<String>` to retain owned names without copying
    /// their contents.
    ///
    /// Missing gates return a `false` value and preserve source details for
    /// debugging whether the lookup used network, bootstrap, cache, or no values.
    pub fn get_feature_gate(&self, name: impl Into<StatsigName>) -> FeatureGate {
        let name = name.into();
        let lookup = self.lookup_feature_gate(
            &name,
            FeatureGateEvaluationOpts::default(),
            "get_feature_gate",
        );

        FeatureGate::from(name, lookup)
    }

    /// Gets a feature gate snapshot with per-call exposure logging control.
    ///
    /// Use this when a call should evaluate a gate without queuing an exposure,
    /// such as prefetching or diagnostic reads. When event logging remains
    /// enabled, names checked without exposures are still reported in aggregated
    /// `statsig::non_exposed_checks` events.
    pub fn get_feature_gate_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: FeatureGateEvaluationOpts,
    ) -> FeatureGate {
        let name = name.into();
        let lookup = self.lookup_feature_gate(&name, opts, "get_feature_gate_with_opts");

        FeatureGate::from(name, lookup)
    }

    /// Gets a dynamic config snapshot from the latest in-memory evaluations.
    ///
    /// The requested name is retained by the returned snapshot. Pass
    /// `"config_name"` for static names, `Arc::clone(&name)` for shared runtime
    /// names, or `String` / `Arc<String>` to retain owned names without copying
    /// their contents.
    ///
    /// Missing configs return an empty snapshot whose details explain the source
    /// used to determine that the config was unrecognized.
    pub fn get_dynamic_config(&self, name: impl Into<StatsigName>) -> DynamicConfig {
        let name = name.into();
        let lookup = self.lookup_dynamic_config(
            &name,
            DynamicConfigEvaluationOpts::default(),
            "get_dynamic_config",
        );

        DynamicConfig::from(name, lookup)
    }

    /// Gets a dynamic config snapshot with per-call exposure logging control.
    ///
    /// Use this when a call should evaluate a dynamic config without queuing an
    /// exposure, such as prefetching or diagnostic reads. When event logging
    /// remains enabled, names checked without exposures are still reported in aggregated
    /// `statsig::non_exposed_checks` events.
    pub fn get_dynamic_config_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: DynamicConfigEvaluationOpts,
    ) -> DynamicConfig {
        let name = name.into();
        let lookup = self.lookup_dynamic_config(&name, opts, "get_dynamic_config_with_opts");

        DynamicConfig::from(name, lookup)
    }

    /// Gets an experiment snapshot from dynamic config evaluations.
    ///
    /// The requested name is retained by the returned snapshot. Pass
    /// `"experiment_name"` for static names, `Arc::clone(&name)` for shared
    /// runtime names, or `String` / `Arc<String>` to retain owned names without
    /// copying their contents.
    ///
    /// Missing experiments return an empty snapshot and preserve source details
    /// for debugging whether the lookup used network, bootstrap, cache, or no values.
    pub fn get_experiment(&self, name: impl Into<StatsigName>) -> Experiment {
        let name = name.into();
        let lookup =
            self.lookup_experiment(&name, ExperimentEvaluationOpts::default(), "get_experiment");

        Experiment::from(name, lookup)
    }

    /// Gets an experiment snapshot with per-call exposure logging control.
    ///
    /// Use this when a call should evaluate an experiment without queuing an
    /// exposure, such as prefetching or diagnostic reads. When event logging
    /// remains enabled, names checked without exposures are still reported in aggregated
    /// `statsig::non_exposed_checks` events.
    pub fn get_experiment_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: ExperimentEvaluationOpts,
    ) -> Experiment {
        let name = name.into();
        let lookup = self.lookup_experiment(&name, opts, "get_experiment_with_opts");

        Experiment::from(name, lookup)
    }

    /// Gets a layer snapshot from the latest in-memory evaluations.
    ///
    /// The requested name is retained by the returned snapshot. Pass
    /// `"layer_name"` for static names, `Arc::clone(&name)` for shared runtime
    /// names, or `String` / `Arc<String>` to retain owned names without copying
    /// their contents.
    ///
    /// Missing layers return an empty snapshot with no explicit parameters or
    /// allocated experiment metadata.
    pub fn get_layer(&self, name: impl Into<StatsigName>) -> Layer {
        let name = name.into();
        let LayerLookup { lookup, user, opts } =
            self.lookup_layer(&name, LayerEvaluationOpts::default(), "get_layer");

        Layer::from(name, lookup, self.clone(), user, opts)
    }

    /// Gets a layer snapshot with per-call exposure logging control.
    ///
    /// Disabled exposure logging reports the layer lookup name in aggregated
    /// `statsig::non_exposed_checks` events when event logging remains enabled.
    /// Default exposure logging queues layer exposure events only when a
    /// parameter is successfully read from the returned layer.
    pub fn get_layer_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: LayerEvaluationOpts,
    ) -> Layer {
        let name = name.into();
        let LayerLookup { lookup, user, opts } =
            self.lookup_layer(&name, opts, "get_layer_with_opts");

        Layer::from(name, lookup, self.clone(), user, opts)
    }

    /// Manually logs a feature gate exposure for the current user.
    ///
    /// This uses the latest in-memory evaluation snapshot and queues an exposure
    /// event marked with `isManualExposure`. Use this after evaluating the gate
    /// with exposure logging disabled and later deciding the user was actually
    /// exposed.
    pub fn manually_log_gate_exposure(&self, name: impl Into<StatsigName>) {
        let name = name.into();
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.gate(name.as_str()));

        inner.logger.try_record_gate_expo(
            "manually_log_gate_exposure",
            &state.user,
            &name,
            &lookup,
            ExposureTrigger::Manual,
        );
    }

    /// Manually logs a dynamic config exposure for the current user.
    ///
    /// This uses the latest in-memory evaluation snapshot and queues an exposure
    /// event marked with `isManualExposure`.
    pub fn manually_log_dynamic_config_exposure(&self, name: impl Into<StatsigName>) {
        let name = name.into();
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.dynamic_config(name.as_str()));

        inner.logger.try_record_dynamic_config_expo(
            "manually_log_dynamic_config_exposure",
            &state.user,
            &name,
            &lookup,
            ExposureTrigger::Manual,
        );
    }

    /// Manually logs an experiment exposure for the current user.
    ///
    /// Experiments share the Statsig config exposure event shape, with metadata
    /// marked as `isManualExposure`.
    pub fn manually_log_experiment_exposure(&self, name: impl Into<StatsigName>) {
        let name = name.into();
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.dynamic_config(name.as_str()));

        inner.logger.try_record_experiment_expo(
            "manually_log_experiment_exposure",
            &state.user,
            &name,
            &lookup,
            ExposureTrigger::Manual,
        );
    }

    /// Manually logs a layer parameter exposure for the current user.
    ///
    /// This uses the latest in-memory layer snapshot and includes the same
    /// parameter metadata as an automatic successful layer parameter read.
    pub fn manually_log_layer_parameter_exposure(
        &self,
        name: impl Into<StatsigName>,
        parameter_name: impl Into<StatsigName>,
    ) {
        let name = name.into();
        let parameter_name = parameter_name.into();
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.layer(name.as_str()));

        inner.logger.try_record_layer_param_expo(
            "manually_log_layer_parameter_exposure",
            &state.user,
            &name,
            &lookup,
            &parameter_name,
            ExposureTrigger::Manual,
        );
    }

    /// Gets a parameter store snapshot from the latest in-memory evaluations.
    ///
    /// The returned store retains the parameter mapping from this lookup. Static
    /// parameters stay fixed on the returned store, while mapped parameters
    /// resolve through the live client when each parameter is read.
    ///
    /// Parameter store lookup names are reported in aggregated
    /// `statsig::non_exposed_checks` events when event logging remains enabled.
    pub fn get_parameter_store(&self, name: impl Into<StatsigName>) -> ParameterStore {
        let name = name.into();
        let opts = ParameterStoreEvaluationOpts::default();
        let lookup = self.lookup_parameter_store(&name, "get_parameter_store");

        ParameterStore::from(name, lookup, self.clone(), opts)
    }

    /// Gets a parameter store snapshot with per-call exposure logging control.
    ///
    /// The option controls whether mapped gate, config, experiment, or layer
    /// parameter reads queue underlying exposure events. The parameter store
    /// lookup name itself is still reported in aggregated
    /// `statsig::non_exposed_checks` events when event logging remains enabled.
    pub fn get_parameter_store_with_opts(
        &self,
        name: impl Into<StatsigName>,
        opts: ParameterStoreEvaluationOpts,
    ) -> ParameterStore {
        let name = name.into();
        let lookup = self.lookup_parameter_store(&name, "get_parameter_store_with_opts");

        ParameterStore::from(name, lookup, self.clone(), opts)
    }

    pub(crate) fn lookup_feature_gate(
        &self,
        name: &StatsigName,
        opts: FeatureGateEvaluationOpts,
        operation: &'static str,
    ) -> EvaluationLookup<FeatureGateEvaluation> {
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.gate(name.as_str()));

        inner.logger.try_record_gate_expo(
            operation,
            &state.user,
            name,
            &lookup,
            ExposureTrigger::Auto(opts.exposure_logging_mode),
        );
        inner.emitter.try_emit_gate_evaluation(name, &lookup);

        lookup
    }

    pub(crate) fn lookup_dynamic_config(
        &self,
        name: &StatsigName,
        opts: DynamicConfigEvaluationOpts,
        operation: &'static str,
    ) -> EvaluationLookup<DynamicConfigEvaluation> {
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.dynamic_config(name.as_str()));

        inner.logger.try_record_dynamic_config_expo(
            operation,
            &state.user,
            name,
            &lookup,
            ExposureTrigger::Auto(opts.exposure_logging_mode),
        );
        inner
            .emitter
            .try_emit_dynamic_config_evaluation(name, &lookup);

        lookup
    }

    pub(crate) fn lookup_experiment(
        &self,
        name: &StatsigName,
        opts: ExperimentEvaluationOpts,
        operation: &'static str,
    ) -> EvaluationLookup<DynamicConfigEvaluation> {
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.dynamic_config(name.as_str()));

        inner.logger.try_record_experiment_expo(
            operation,
            &state.user,
            name,
            &lookup,
            ExposureTrigger::Auto(opts.exposure_logging_mode),
        );
        inner.emitter.try_emit_experiment_evaluation(name, &lookup);

        lookup
    }

    pub(crate) fn lookup_layer(
        &self,
        name: &StatsigName,
        opts: LayerEvaluationOpts,
        operation: &'static str,
    ) -> LayerLookup {
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.layer(name.as_str()));

        if opts.exposure_logging_mode == ExposureLoggingMode::Disabled {
            inner
                .logger
                .try_record_layer_non_exposed_check(operation, name);
        }
        let user = Arc::clone(&state.user);

        inner.emitter.try_emit_layer_evaluation(name, &lookup);

        LayerLookup { lookup, user, opts }
    }

    pub(crate) fn expose_layer_parameter(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<LayerEvaluation>,
        parameter_name: &StatsigName,
        opts: LayerEvaluationOpts,
    ) {
        self.inner().logger.try_record_layer_param_expo(
            "layer_parameter",
            user,
            name,
            lookup,
            parameter_name,
            ExposureTrigger::Auto(opts.exposure_logging_mode),
        );
    }

    fn inner(&self) -> &ClientInner {
        self.inner.as_ref()
    }

    fn reject_after_shutdown(&self, operation: &'static str) -> Result<(), StatsigError> {
        if self
            .inner()
            .lifecycle
            .warn_after_shutdown(operation, "rejecting call")
        {
            return Err(StatsigError::ClientShutdown);
        }

        Ok(())
    }

    fn should_skip_event_after_shutdown(&self, operation: &'static str) -> bool {
        self.inner()
            .lifecycle
            .warn_after_shutdown(operation, "dropping event")
    }

    async fn initialize_with_opts_impl(
        &self,
        opts: InitializeOpts,
        operation: &'static str,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.reject_after_shutdown(operation)?;
        let inner = self.inner();
        let deadline = opts
            .timeout
            .map(|timeout| OperationDeadline::new(INITIALIZE_OPERATION, timeout));
        let diagnostics = Some(DiagnosticsTracker::for_initialize(
            Arc::clone(&inner.options),
            Arc::clone(&inner.state.load().user),
        ));
        inner.runtime.start()?;
        inner.logger.start(&inner.runtime)?;
        EvaluationsUpdateOperation::new(
            &inner.evaluations_loader,
            &inner.stable_id,
            &inner.state,
            &inner.emitter,
            EvaluationsUpdateTarget::CurrentUser,
            EvaluationsUpdateTrigger::Initialize,
        )
        .exec_with_deadline(
            &inner.runtime,
            &inner.logger,
            diagnostics,
            deadline,
            opts.fresh_value_policy,
        )
        .await
    }

    async fn update_user_with_opts_impl(
        &self,
        user: StatsigUser,
        opts: UpdateUserOpts,
        operation: &'static str,
    ) -> Result<UpdateOutcome, StatsigError> {
        self.reject_after_shutdown(operation)?;
        let inner = self.inner();
        let deadline = opts
            .timeout
            .map(|timeout| OperationDeadline::new(UPDATE_USER_OPERATION, timeout));
        let user = Arc::new(StatsigUserInternal::new_with_options(
            inner.sdk_key.as_ref(),
            user,
            inner.options.as_ref(),
        ));
        let diagnostics = Some(DiagnosticsTracker::for_initialize(
            Arc::clone(&inner.options),
            Arc::clone(&user),
        ));
        inner.runtime.start()?;
        inner.logger.start(&inner.runtime)?;
        let target = EvaluationsUpdateTarget::user(user);
        EvaluationsUpdateOperation::new(
            &inner.evaluations_loader,
            &inner.stable_id,
            &inner.state,
            &inner.emitter,
            target,
            EvaluationsUpdateTrigger::UpdateUser,
        )
        .exec_with_deadline(
            &inner.runtime,
            &inner.logger,
            diagnostics,
            deadline,
            opts.fresh_value_policy,
        )
        .await
    }

    fn lookup_parameter_store(
        &self,
        name: &StatsigName,
        operation: &'static str,
    ) -> EvaluationLookup<ParameterStoreConfig> {
        let inner = self.inner();
        let state = inner.state.load();
        let state = state.as_ref();
        let lookup = self.lookup_with_details(state, state.snapshot.parameter_store(name.as_str()));

        inner.logger.try_record_non_exposed_check(operation, name);

        lookup
    }

    fn lookup_with_details<T>(
        &self,
        state: &ClientState,
        lookup: EvaluationLookup<T>,
    ) -> EvaluationLookup<T> {
        let details = EvaluationDetails::from(
            state.loading_status(),
            &lookup.source_info,
            lookup.evaluation.as_ref(),
        );

        lookup.with_details(details)
    }
}

#[cfg(test)]
impl StatsigClient {
    pub(crate) fn start_event_logger_for_test(&self) -> Result<(), StatsigError> {
        let inner = self.inner();
        inner.runtime.start()?;
        inner.logger.start(&inner.runtime)
    }
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        debug!("shutting down Statsig client");
        if self.logger.begin_shutdown() {
            self.emitter.emit_pre_shutdown();
        }

        self.logger.shutdown_in_background();
        if self.runtime.is_owned() {
            self.logger.wait_for_completion();
        }
        self.runtime.shutdown();
    }
}
