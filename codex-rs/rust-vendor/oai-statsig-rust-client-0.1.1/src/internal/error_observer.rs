use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tracing::debug;

use crate::adapters::SdkExceptionReportRequest;
use crate::error::StatsigError;
use crate::internal::hashing::djb2;
use crate::options::StatsigOptions;

pub(crate) struct ErrorObserver;

pub(crate) trait SdkErrBindings {
    fn sdk_err_sdk_key(&self) -> &str;

    fn sdk_err_session_id(&self) -> &str;

    fn sdk_err_options(&self) -> Arc<StatsigOptions>;
}

impl<T> SdkErrBindings for &T
where
    T: SdkErrBindings + ?Sized,
{
    fn sdk_err_sdk_key(&self) -> &str {
        (*self).sdk_err_sdk_key()
    }

    fn sdk_err_session_id(&self) -> &str {
        (*self).sdk_err_session_id()
    }

    fn sdk_err_options(&self) -> Arc<StatsigOptions> {
        (*self).sdk_err_options()
    }
}

impl<T> SdkErrBindings for &mut T
where
    T: SdkErrBindings + ?Sized,
{
    fn sdk_err_sdk_key(&self) -> &str {
        (**self).sdk_err_sdk_key()
    }

    fn sdk_err_session_id(&self) -> &str {
        (**self).sdk_err_session_id()
    }

    fn sdk_err_options(&self) -> Arc<StatsigOptions> {
        (**self).sdk_err_options()
    }
}

impl<T> SdkErrBindings for Arc<T>
where
    T: SdkErrBindings + ?Sized,
{
    fn sdk_err_sdk_key(&self) -> &str {
        self.as_ref().sdk_err_sdk_key()
    }

    fn sdk_err_session_id(&self) -> &str {
        self.as_ref().sdk_err_session_id()
    }

    fn sdk_err_options(&self) -> Arc<StatsigOptions> {
        self.as_ref().sdk_err_options()
    }
}

#[derive(Default)]
pub(crate) struct ObservedErrorStore {
    errors: DashMap<ObservedErrorKey, ObservedErrorEntry>,
}

struct RegisteredSdkErrContext {
    options: Arc<StatsigOptions>,
    runtime: Handle,
    sdk_key: Arc<str>,
    session_id: Arc<str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ObservedError {
    sdk_key: Option<Arc<str>>,
    session_id: Option<Arc<str>>,
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
    exception: &'static str,
    message: Option<String>,
    extra: Vec<ObservedErrorExtra>,
    unassigned: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ObservedErrorExtra {
    key: &'static str,
    value: String,
}

#[derive(Clone, Debug)]
struct ObservedErrorEntry {
    observation: ObservedError,
    count: u64,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ObservedErrorKey {
    sdk_key_hash: Option<String>,
    target: &'static str,
    file: &'static str,
    line: u32,
    exception: &'static str,
    unassigned: bool,
}

static OBSERVED_ERRORS: OnceLock<ObservedErrorStore> = OnceLock::new();
static PENDING_UNASSIGNED_FLUSH_STARTED: AtomicBool = AtomicBool::new(false);
static FIRST_SDK_ERR_CONTEXT: OnceLock<Arc<RegisteredSdkErrContext>> = OnceLock::new();

impl ErrorObserver {
    pub(crate) fn observe_unassigned(observation: ObservedError) {
        let observation = observation.with_unassigned();
        if !observed_errors().observe(&observation) {
            return;
        }

        if let Some(context) = first_sdk_err_context() {
            post_unassigned_sdk_exception(observation, context);
        }
    }

    pub(crate) fn observe_with_bindings<B>(observation: ObservedError, bindings: &B)
    where
        B: SdkErrBindings + ?Sized,
    {
        let observation = observation
            .with_sdk_key(bindings.sdk_err_sdk_key())
            .with_session_id(bindings.sdk_err_session_id());
        if observed_errors().observe(&observation) {
            post_sdk_exception_best_effort(observation, bindings.sdk_err_options());
        }
    }

    pub(crate) fn register_sdk_err_context(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
        runtime: Handle,
    ) {
        if options.disable_all_logging {
            debug!(
                "skipping Statsig SDK exception context registration because reporting is disabled"
            );
            return;
        }

        let context = Arc::new(RegisteredSdkErrContext {
            options: Arc::clone(options),
            runtime,
            sdk_key: Arc::clone(sdk_key),
            session_id: Arc::clone(session_id),
        });
        set_first_sdk_err_context(context);
    }

    pub(crate) fn flush_pending_unassigned_sdk_errors() {
        let Some(context) = first_sdk_err_context() else {
            return;
        };

        if PENDING_UNASSIGNED_FLUSH_STARTED
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        for observation in observed_errors().unassigned_observations() {
            post_unassigned_sdk_exception(observation, Arc::clone(&context));
        }
    }
}

impl ObservedErrorStore {
    pub(crate) fn observe(&self, observation: &ObservedError) -> bool {
        match self.errors.entry(observation.key()) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                let entry = entry.get_mut();
                entry.count = entry.count.saturating_add(1);
                false
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(ObservedErrorEntry {
                    observation: observation.clone(),
                    count: 1,
                });
                true
            }
        }
    }

    fn unassigned_observations(&self) -> Vec<ObservedError> {
        self.errors
            .iter()
            .filter_map(|entry| {
                let observation = &entry.value().observation;
                if observation.is_unassigned() && observation.sdk_key().is_none() {
                    Some(observation.clone())
                } else {
                    None
                }
            })
            .collect()
    }
}

impl ObservedError {
    pub(crate) fn new(
        target: &'static str,
        file: &'static str,
        line: u32,
        signature: &'static str,
    ) -> Self {
        Self {
            sdk_key: None,
            session_id: None,
            target,
            file,
            line,
            signature,
            exception: signature,
            message: None,
            extra: Vec::new(),
            unassigned: false,
        }
    }

    pub(crate) fn from_statsig_error(
        target: &'static str,
        file: &'static str,
        line: u32,
        signature: &'static str,
        error: &StatsigError,
        extra: Vec<ObservedErrorExtra>,
    ) -> Self {
        Self {
            sdk_key: None,
            session_id: None,
            target,
            file,
            line,
            signature,
            exception: error.name(),
            message: Some(error.to_string()),
            extra,
            unassigned: false,
        }
    }

    pub(crate) fn from_error<T>(
        target: &'static str,
        file: &'static str,
        line: u32,
        signature: &'static str,
        error: &T,
        extra: Vec<ObservedErrorExtra>,
    ) -> Self
    where
        T: Display + ?Sized,
    {
        Self {
            sdk_key: None,
            session_id: None,
            target,
            file,
            line,
            signature,
            exception: std::any::type_name::<T>(),
            message: Some(error.to_string()),
            extra,
            unassigned: false,
        }
    }

    pub(crate) fn key(&self) -> ObservedErrorKey {
        ObservedErrorKey {
            sdk_key_hash: self.sdk_key_hash(),
            target: self.target,
            file: self.file,
            line: self.line,
            exception: self.exception,
            unassigned: self.unassigned,
        }
    }

    pub(crate) fn target(&self) -> &str {
        self.target
    }

    pub(crate) fn sdk_key(&self) -> Option<&str> {
        self.sdk_key.as_deref()
    }

    pub(crate) fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    pub(crate) fn file(&self) -> &str {
        self.file
    }

    pub(crate) fn line(&self) -> u32 {
        self.line
    }

    pub(crate) fn signature(&self) -> &str {
        self.signature
    }

    pub(crate) fn exception(&self) -> &str {
        self.exception
    }

    pub(crate) fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    pub(crate) fn extra(&self) -> &[ObservedErrorExtra] {
        &self.extra
    }

    pub(crate) fn is_unassigned(&self) -> bool {
        self.unassigned
    }

    fn with_sdk_key(mut self, sdk_key: &str) -> Self {
        self.sdk_key = Some(Arc::from(sdk_key));
        self
    }

    fn with_session_id(mut self, session_id: &str) -> Self {
        self.session_id = Some(Arc::from(session_id));
        self
    }

    fn with_unassigned(mut self) -> Self {
        self.unassigned = true;
        self
    }

    fn sdk_key_hash(&self) -> Option<String> {
        self.sdk_key().map(djb2)
    }
}

impl ObservedErrorExtra {
    pub(crate) fn new(key: &'static str, value: impl ToString) -> Self {
        Self {
            key,
            value: value.to_string(),
        }
    }

    pub(crate) fn key(&self) -> &str {
        self.key
    }

    pub(crate) fn value(&self) -> &str {
        &self.value
    }
}

pub(crate) fn observe_unassigned_statsig_error(
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
    error: &StatsigError,
    extra: Vec<ObservedErrorExtra>,
) {
    ErrorObserver::observe_unassigned(ObservedError::from_statsig_error(
        target, file, line, signature, error, extra,
    ));
}

pub(crate) fn observe_statsig_error_with_bindings<B>(
    bindings: &B,
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
    error: &StatsigError,
    extra: Vec<ObservedErrorExtra>,
) where
    B: SdkErrBindings + ?Sized,
{
    ErrorObserver::observe_with_bindings(
        ObservedError::from_statsig_error(target, file, line, signature, error, extra),
        bindings,
    );
}

pub(crate) fn observe_unassigned_error<T>(
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
    error: &T,
    extra: Vec<ObservedErrorExtra>,
) where
    T: Display + ?Sized,
{
    ErrorObserver::observe_unassigned(ObservedError::from_error(
        target, file, line, signature, error, extra,
    ));
}

pub(crate) fn observe_error_with_bindings<B, T>(
    bindings: &B,
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
    error: &T,
    extra: Vec<ObservedErrorExtra>,
) where
    B: SdkErrBindings + ?Sized,
    T: Display + ?Sized,
{
    ErrorObserver::observe_with_bindings(
        ObservedError::from_error(target, file, line, signature, error, extra),
        bindings,
    );
}

pub(crate) fn observe_unassigned_callsite(
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
) {
    ErrorObserver::observe_unassigned(ObservedError::new(target, file, line, signature));
}

pub(crate) fn observe_callsite_with_bindings<B>(
    bindings: &B,
    target: &'static str,
    file: &'static str,
    line: u32,
    signature: &'static str,
) where
    B: SdkErrBindings + ?Sized,
{
    ErrorObserver::observe_with_bindings(
        ObservedError::new(target, file, line, signature),
        bindings,
    );
}

fn observed_errors() -> &'static ObservedErrorStore {
    OBSERVED_ERRORS.get_or_init(ObservedErrorStore::default)
}

#[cfg(test)]
impl ErrorObserver {
    pub(crate) fn observe(observation: ObservedError) {
        let _ = observed_errors().observe(&observation);
    }

    pub(crate) fn snapshot_for_test() -> Vec<(ObservedError, u64)> {
        observed_errors().snapshot()
    }

    pub(crate) fn drain() -> Vec<(ObservedError, u64)> {
        observed_errors().drain()
    }
}

#[cfg(test)]
impl ObservedErrorStore {
    pub(crate) fn snapshot(&self) -> Vec<(ObservedError, u64)> {
        self.errors
            .iter()
            .map(|entry| (entry.value().observation.clone(), entry.value().count))
            .collect()
    }

    pub(crate) fn drain(&self) -> Vec<(ObservedError, u64)> {
        let errors = self.snapshot();
        self.errors.clear();
        errors
    }
}

fn first_sdk_err_context() -> Option<Arc<RegisteredSdkErrContext>> {
    FIRST_SDK_ERR_CONTEXT.get().cloned()
}

fn set_first_sdk_err_context(context: Arc<RegisteredSdkErrContext>) {
    let _ = FIRST_SDK_ERR_CONTEXT.set(context);
}

fn post_sdk_exception_best_effort(observation: ObservedError, options: Arc<StatsigOptions>) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        debug!("skipping Statsig SDK exception report because no Tokio runtime is active");
        return;
    };

    post_sdk_exception_on_runtime(observation, options, runtime);
}

fn post_unassigned_sdk_exception(
    observation: ObservedError,
    context: Arc<RegisteredSdkErrContext>,
) {
    let observation = observation
        .with_sdk_key(context.sdk_key.as_ref())
        .with_session_id(context.session_id.as_ref());
    post_sdk_exception_on_runtime(
        observation,
        Arc::clone(&context.options),
        context.runtime.clone(),
    );
}

fn post_sdk_exception_on_runtime(
    observation: ObservedError,
    options: Arc<StatsigOptions>,
    runtime: Handle,
) {
    if options.disable_all_logging {
        debug!("skipping Statsig SDK exception report because reporting is disabled");
        return;
    }
    let Some(options) = options_for_sdk_exception_report(&observation, options) else {
        return;
    };

    drop(runtime.spawn(async move {
        post_sdk_exception(observation, options).await;
    }));
}

async fn post_sdk_exception(observation: ObservedError, options: Arc<StatsigOptions>) {
    let Some(sdk_key) = observation.sdk_key() else {
        debug!("skipping Statsig SDK exception report because no SDK key is bound");
        return;
    };
    let Some(session_id) = observation.session_id() else {
        debug!("skipping Statsig SDK exception report because no session ID is bound");
        return;
    };
    let adapter = options.sdk_exception_adapter();
    let root_cache_directory = options.resolved_root_cache_directory(sdk_key);
    let dedupe_key = observation.dedupe_key();
    let info = sdk_exception_info(&observation);
    let extra = sdk_exception_extra(&observation);
    let request = SdkExceptionReportRequest {
        sdk_key,
        session_id,
        cache_root: root_cache_directory.as_deref(),
        options: options.as_ref(),
        tag: observation.target(),
        exception: observation.exception(),
        dedupe_key: &dedupe_key,
        bypass_dedupe: false,
        info: &info,
        extra: &extra,
    };

    if let Err(error) = adapter.report_exception(request).await {
        debug!(error = %error, "Statsig SDK exception adapter failed");
    }
}

#[cfg(not(test))]
fn options_for_sdk_exception_report(
    _: &ObservedError,
    options: Arc<StatsigOptions>,
) -> Option<Arc<StatsigOptions>> {
    Some(options)
}

#[cfg(test)]
fn options_for_sdk_exception_report(
    _: &ObservedError,
    options: Arc<StatsigOptions>,
) -> Option<Arc<StatsigOptions>> {
    if options.sdk_exception.sdk_exception_url == crate::options::DEFAULT_SDK_EXCEPTION_URL
        && options.sdk_exception.adapter.kind() == crate::adapters::SdkExceptionAdapterKind::Adapter
    {
        return None;
    }

    Some(options)
}

impl ObservedError {
    fn dedupe_key(&self) -> String {
        match self.sdk_key_hash() {
            Some(sdk_key_hash) => format!(
                "{}:{}:{}:{}:{}",
                sdk_key_hash,
                self.target(),
                self.file(),
                self.line(),
                self.exception(),
            ),
            None => format!(
                "{}:{}:{}:{}",
                self.target(),
                self.file(),
                self.line(),
                self.exception(),
            ),
        }
    }
}

fn sdk_exception_info(observation: &ObservedError) -> Value {
    let mut info = Map::from_iter([
        (
            "file".to_string(),
            Value::String(observation.file().to_string()),
        ),
        ("line".to_string(), Value::from(observation.line())),
        ("count".to_string(), Value::from(1)),
        (
            "exception".to_string(),
            Value::String(observation.exception().to_string()),
        ),
        (
            "signature".to_string(),
            Value::String(observation.signature().to_string()),
        ),
    ]);

    if let Some(message) = observation.message() {
        info.insert("message".to_string(), Value::String(message.to_string()));
    }

    Value::Object(info)
}

fn sdk_exception_extra(observation: &ObservedError) -> Value {
    let mut extra = Map::from_iter([
        (
            "file".to_string(),
            Value::String(observation.file().to_string()),
        ),
        (
            "line".to_string(),
            Value::String(observation.line().to_string()),
        ),
        ("count".to_string(), Value::String("1".to_string())),
    ]);

    for metadata in observation.extra() {
        extra.insert(
            metadata.key().to_string(),
            Value::String(metadata.value().to_string()),
        );
    }

    if observation.is_unassigned() {
        extra.insert("unassigned".to_string(), Value::Bool(true));
    }

    Value::Object(extra)
}

macro_rules! impl_sdk_err_bindings {
    ($ty:ty, sdk_key = $sdk_key:ident, session_id = $session_id:ident, options = $options:ident) => {
        impl $crate::internal::error_observer::SdkErrBindings for $ty {
            fn sdk_err_sdk_key(&self) -> &str {
                self.$sdk_key.as_ref()
            }

            fn sdk_err_session_id(&self) -> &str {
                self.$session_id.as_ref()
            }

            fn sdk_err_options(&self) -> std::sync::Arc<$crate::options::StatsigOptions> {
                std::sync::Arc::clone(&self.$options)
            }
        }
    };
    ($ty:ty, sdk_key = $($sdk_key:ident).+, session_id = $($session_id:ident).+, options = $($options:ident).+) => {
        impl $crate::internal::error_observer::SdkErrBindings for $ty {
            fn sdk_err_sdk_key(&self) -> &str {
                self.$($sdk_key).+.as_ref()
            }

            fn sdk_err_session_id(&self) -> &str {
                self.$($session_id).+.as_ref()
            }

            fn sdk_err_options(&self) -> std::sync::Arc<$crate::options::StatsigOptions> {
                std::sync::Arc::clone(&self.$($options).+)
            }
        }
    };
    ($ty:ty, sdk_key_ref = $sdk_key:ident, session_id_ref = $session_id:ident, options_ref = $options:ident) => {
        impl $crate::internal::error_observer::SdkErrBindings for $ty {
            fn sdk_err_sdk_key(&self) -> &str {
                self.$sdk_key
            }

            fn sdk_err_session_id(&self) -> &str {
                self.$session_id
            }

            fn sdk_err_options(&self) -> std::sync::Arc<$crate::options::StatsigOptions> {
                std::sync::Arc::clone(self.$options)
            }
        }
    };
    ($ty:ty, inherit = $($bindings:ident).+) => {
        impl $crate::internal::error_observer::SdkErrBindings for $ty {
            fn sdk_err_sdk_key(&self) -> &str {
                self.$($bindings).+.sdk_err_sdk_key()
            }

            fn sdk_err_session_id(&self) -> &str {
                self.$($bindings).+.sdk_err_session_id()
            }

            fn sdk_err_options(&self) -> std::sync::Arc<$crate::options::StatsigOptions> {
                self.$($bindings).+.sdk_err_options()
            }
        }
    };
}

macro_rules! sdk_err_extra {
    () => {
        Vec::new()
    };
    ($($extra_key:literal => $extra_value:expr),* $(,)?) => {
        vec![
            $(
                $crate::internal::error_observer::ObservedErrorExtra::new(
                    $extra_key,
                    $extra_value,
                )
            ),*
        ]
    };
}

/// Logs an SDK error and reports the callsite to `/v1/sdk_exception`.
///
/// Use `statsig_error = error` for [`StatsigError`] values so the SDK exception
/// name is the variant name. Use `error = error` for other displayable errors so
/// the SDK exception name is the Rust type name. Optional `extra` entries are
/// stringified into the SDK exception metadata, while tracing fields stay after
/// the semicolon. Remote reports require `bind = value`, where `value`
/// implements [`SdkErrBindings`].
///
/// ```ignore
/// sdk_err!(
///     bind = self,
///     statsig_error = error,
///     extra = { "eventCount" => event_count };
///     event_count,
///     "failed to flush Statsig events"
/// );
/// sdk_err!(bind = request, error = error; "Statsig network request failed");
/// ```
macro_rules! sdk_err {
    (bind = $bindings:expr, statsig_error = $error:expr $(, extra = { $($extra_key:literal => $extra_value:expr),* $(,)? })?; $($tokens:tt)+) => {{
        let __statsig_sdk_err_bindings = &$bindings;
        let __statsig_sdk_err_error = &$error;
        $crate::internal::error_observer::observe_statsig_error_with_bindings(
            __statsig_sdk_err_bindings,
            module_path!(),
            file!(),
            line!(),
            stringify!(statsig_error = $error, $($tokens)+),
            __statsig_sdk_err_error,
            $crate::internal::error_observer::sdk_err_extra!(
                $($($extra_key => $extra_value),*)?
            ),
        );
        tracing::error!(error = %__statsig_sdk_err_error, $($tokens)+);
    }};
    (bind = $bindings:expr, error = $error:expr $(, extra = { $($extra_key:literal => $extra_value:expr),* $(,)? })?; $($tokens:tt)+) => {{
        let __statsig_sdk_err_bindings = &$bindings;
        let __statsig_sdk_err_error = &$error;
        $crate::internal::error_observer::observe_error_with_bindings(
            __statsig_sdk_err_bindings,
            module_path!(),
            file!(),
            line!(),
            stringify!(error = $error, $($tokens)+),
            __statsig_sdk_err_error,
            $crate::internal::error_observer::sdk_err_extra!(
                $($($extra_key => $extra_value),*)?
            ),
        );
        tracing::error!(error = %__statsig_sdk_err_error, $($tokens)+);
    }};
    (bind = $bindings:expr, $($tokens:tt)+) => {{
        let __statsig_sdk_err_bindings = &$bindings;
        $crate::internal::error_observer::observe_callsite_with_bindings(
            __statsig_sdk_err_bindings,
            module_path!(),
            file!(),
            line!(),
            stringify!($($tokens)+),
        );
        tracing::error!($($tokens)+);
    }};
}

/// Logs an SDK error without strong client attribution.
///
/// Unassigned errors are queued until the first SDK exception reporting context
/// is registered, then posted once with `extra.unassigned = true`.
macro_rules! sdk_error_unassigned {
    (statsig_error = $error:expr $(, extra = { $($extra_key:literal => $extra_value:expr),* $(,)? })?; $($tokens:tt)+) => {{
        let __statsig_sdk_err_error = &$error;
        $crate::internal::error_observer::observe_unassigned_statsig_error(
            module_path!(),
            file!(),
            line!(),
            stringify!(statsig_error = $error, $($tokens)+),
            __statsig_sdk_err_error,
            $crate::internal::error_observer::sdk_err_extra!(
                $($($extra_key => $extra_value),*)?
            ),
        );
        tracing::error!(error = %__statsig_sdk_err_error, $($tokens)+);
    }};
    (error = $error:expr $(, extra = { $($extra_key:literal => $extra_value:expr),* $(,)? })?; $($tokens:tt)+) => {{
        let __statsig_sdk_err_error = &$error;
        $crate::internal::error_observer::observe_unassigned_error(
            module_path!(),
            file!(),
            line!(),
            stringify!(error = $error, $($tokens)+),
            __statsig_sdk_err_error,
            $crate::internal::error_observer::sdk_err_extra!(
                $($($extra_key => $extra_value),*)?
            ),
        );
        tracing::error!(error = %__statsig_sdk_err_error, $($tokens)+);
    }};
    ($($tokens:tt)+) => {{
        $crate::internal::error_observer::observe_unassigned_callsite(
            module_path!(),
            file!(),
            line!(),
            stringify!($($tokens)+),
        );
        tracing::error!($($tokens)+);
    }};
}

pub(crate) use impl_sdk_err_bindings;
pub(crate) use sdk_err;
pub(crate) use sdk_err_extra;
pub(crate) use sdk_error_unassigned;
