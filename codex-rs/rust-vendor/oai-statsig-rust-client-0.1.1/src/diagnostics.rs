use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use crate::adapters::{
    CompressionConfig, EvaluationsAdapterKind, EventLoggingAdapterKind, FreshEvaluationsData,
    SdkExceptionAdapterKind, StableIdAdapterKind,
};
use crate::error::StatsigError;
use crate::evaluations::source_info::{EvaluationsSource, SourceInfo};
use crate::event::QueuedEvent;
use crate::events::event_logging::EventLogger;
use crate::options::{ShutdownStrategy, StatsigEnvironment, StatsigOptions};
use crate::update::{FreshOutcome, UpdateOutcome, UpdateValuesSource};
#[cfg(test)]
use crate::user::StatsigUser;
use crate::user_internal::StatsigUserInternal;

const MAX_DIAGNOSTICS_MARKERS: usize = 32;
const MAX_DIAGNOSTICS_ERROR_MESSAGE_CHARS: usize = 2048;
const DIAGNOSTICS_STEP_NETWORK_REQUEST: &str = "network_request";
const DIAGNOSTICS_STEP_PROCESS: &str = "process";

pub(crate) struct DiagnosticsTracker {
    markers: Vec<DiagnosticsMarker>,
    options: Arc<StatsigOptions>,
    source_info: Option<SourceInfo>,
    fresh_failure: Option<DiagnosticsError>,
    dropped_marker_count: usize,
    user: Arc<StatsigUserInternal>,
}

pub(crate) fn try_mark_initialize_fresh_request_start(
    diagnostics: &mut Option<DiagnosticsTracker>,
    attempt: usize,
) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.mark_initialize_fresh_request_start(attempt);
}

pub(crate) fn try_mark_initialize_fresh_request_end(
    diagnostics: &mut Option<DiagnosticsTracker>,
    attempt: usize,
    result: &Result<FreshEvaluationsData, StatsigError>,
) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.mark_initialize_fresh_request_end(attempt, result);
}

pub(crate) fn try_mark_initialize_process_start(diagnostics: &mut Option<DiagnosticsTracker>) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.mark_initialize_process_start();
}

pub(crate) fn try_mark_initialize_process_end(
    diagnostics: &mut Option<DiagnosticsTracker>,
    success: bool,
) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.mark_initialize_process_end(success);
}

pub(crate) fn try_set_initialize_source_info(
    diagnostics: &mut Option<DiagnosticsTracker>,
    source_info: &SourceInfo,
) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.source_info = Some(source_info.clone());
}

pub(crate) fn try_set_initialize_fresh_failure(
    diagnostics: &mut Option<DiagnosticsTracker>,
    error: &StatsigError,
) {
    let diagnostics = match diagnostics.as_mut() {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.fresh_failure = Some(error_value(error));
}

pub(crate) fn try_enqueue_initialize_event(
    diagnostics: Option<DiagnosticsTracker>,
    event_logger: &EventLogger,
    result: &Result<UpdateOutcome, StatsigError>,
) {
    let diagnostics = match diagnostics {
        Some(diagnostics) => diagnostics,
        None => return,
    };

    diagnostics.try_enqueue_event(event_logger, result);
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsMarker {
    key: &'static str,
    action: &'static str,
    timestamp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    success: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_code: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sdk_region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<DiagnosticsError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_delta: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    evaluation_details: Option<DiagnosticsEvaluationDetails>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsEvaluationDetails {
    reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    received_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lcut: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DiagnosticsMetadata {
    context: &'static str,
    markers: Vec<DiagnosticsMarker>,
    #[serde(rename = "statsigOptions")]
    statsig_options: DiagnosticsStatsigOptions,
    #[serde(skip_serializing_if = "is_zero")]
    dropped_marker_count: usize,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsStatsigOptions {
    disable_all_caching: bool,
    disable_all_logging: bool,
    disable_all_network_traffic: bool,
    environment: Option<Arc<StatsigEnvironment>>,
    initialization: DiagnosticsInitializationOptions,
    network: DiagnosticsNetworkOptions,
    event_logging: DiagnosticsEventLoggingOptions,
    sdk_exception: DiagnosticsSdkExceptionOptions,
    #[serde(rename = "stableID")]
    stable_id: DiagnosticsStableIdOptions,
    runtime_handle: RuntimeHandleValue,
    log_event_worker_channel_capacity: usize,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsInitializationOptions {
    initialize_url: String,
    request_attempts: usize,
    retry_backoff_ms: u64,
    adapter: DebugString<EvaluationsAdapterKind>,
    cache_max_entries: usize,
    cache_compression: CompressionValue,
    cache_key_generator: CustomSettingValue,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsNetworkOptions {
    timeout_ms: u64,
    request_body_byte_limit: Option<usize>,
    response_body_byte_limit: Option<usize>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsEventLoggingOptions {
    log_event_url: String,
    disable_fast_flush: bool,
    batch_size: usize,
    max_pending_batches: usize,
    max_in_flight_requests: usize,
    shutdown_strategy: ShutdownStrategyValue,
    adapter: DebugString<EventLoggingAdapterKind>,
    compression: CompressionValue,
    cache_max_events: usize,
    cache_compression: CompressionValue,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsSdkExceptionOptions {
    sdk_exception_url: String,
    adapter: DebugString<SdkExceptionAdapterKind>,
}

#[derive(Clone, Debug, Serialize)]
struct DiagnosticsStableIdOptions {
    adapter: DebugString<StableIdAdapterKind>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticsError {
    name: &'static str,
    message: String,
    #[serde(skip_serializing_if = "is_false")]
    message_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<DiagnosticsErrorCode>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
enum DiagnosticsErrorCode {
    Text(&'static str),
    Number(u64),
}

#[derive(Clone, Copy, Debug)]
struct CustomSettingValue(bool);

#[derive(Clone, Copy, Debug)]
struct RuntimeHandleValue(bool);

#[derive(Clone, Copy, Debug)]
struct ShutdownStrategyValue(ShutdownStrategy);

#[derive(Clone, Copy, Debug)]
struct CompressionValue(CompressionConfig);

#[derive(Clone, Debug)]
struct DebugString<T>(T);

impl DiagnosticsTracker {
    pub(crate) fn for_initialize(
        options: Arc<StatsigOptions>,
        user: Arc<StatsigUserInternal>,
    ) -> Self {
        let mut diagnostics = Self {
            markers: Vec::new(),
            options,
            source_info: None,
            fresh_failure: None,
            dropped_marker_count: 0,
            user,
        };
        diagnostics.mark_initialize_overall_start();
        diagnostics
    }

    fn mark_initialize_overall_start(&mut self) {
        self.push_marker(DiagnosticsMarker::new("overall", "start"));
    }

    fn mark_initialize_overall_end(
        &mut self,
        success: bool,
        source_info: &SourceInfo,
        error: Option<DiagnosticsError>,
    ) {
        let mut marker = DiagnosticsMarker::new("overall", "end");
        marker.success = Some(success);
        marker.evaluation_details =
            Some(DiagnosticsEvaluationDetails::from_source_info(source_info));
        marker.error = error;

        self.push_marker(marker);
    }

    fn mark_initialize_fresh_request_start(&mut self, attempt: usize) {
        let mut marker = DiagnosticsMarker::new("initialize", "start")
            .with_step(DIAGNOSTICS_STEP_NETWORK_REQUEST);
        marker.attempt = Some(attempt);
        self.push_marker(marker);
    }

    fn mark_initialize_fresh_request_end(
        &mut self,
        attempt: usize,
        result: &Result<FreshEvaluationsData, StatsigError>,
    ) {
        let mut marker =
            DiagnosticsMarker::new("initialize", "end").with_step(DIAGNOSTICS_STEP_NETWORK_REQUEST);
        marker.attempt = Some(attempt);

        match result {
            Ok(body) => {
                marker.success = Some(true);
                marker.status_code = body.status_code;
                marker.sdk_region = body.sdk_region.clone();
                marker.is_delta = body_contains_delta_marker(body.raw_evaluations.as_ref());
            }
            Err(error) => {
                marker.success = Some(false);
                marker.status_code = status_code(error);
                marker.sdk_region = sdk_region(error).map(str::to_string);
                marker.error = Some(error_value(error));
            }
        }

        self.push_marker(marker);
    }

    fn mark_initialize_process_start(&mut self) {
        self.push_marker(
            DiagnosticsMarker::new("initialize", "start").with_step(DIAGNOSTICS_STEP_PROCESS),
        );
    }

    fn mark_initialize_process_end(&mut self, success: bool) {
        let mut marker =
            DiagnosticsMarker::new("initialize", "end").with_step(DIAGNOSTICS_STEP_PROCESS);
        marker.success = Some(success);
        self.push_marker(marker);
    }

    fn into_metadata(self, options: &StatsigOptions) -> DiagnosticsMetadata {
        DiagnosticsMetadata {
            context: "initialize",
            markers: self.markers,
            statsig_options: DiagnosticsStatsigOptions::from_options(options),
            dropped_marker_count: self.dropped_marker_count,
        }
    }

    fn push_marker(&mut self, marker: DiagnosticsMarker) {
        if self.markers.len() >= MAX_DIAGNOSTICS_MARKERS {
            self.dropped_marker_count = self.dropped_marker_count.saturating_add(1);
            return;
        }

        self.markers.push(marker);
    }

    fn try_enqueue_event(
        mut self,
        event_logger: &EventLogger,
        result: &Result<UpdateOutcome, StatsigError>,
    ) {
        if self.options.disable_all_logging {
            return;
        }
        if result
            .as_ref()
            .is_ok_and(|outcome| outcome.fresh == FreshOutcome::Superseded)
        {
            return;
        }

        let source_info = match self.source_info.take() {
            Some(source_info) => source_info,
            None => return,
        };
        let options = Arc::clone(&self.options);
        let user = Arc::clone(&self.user);
        let success = result.as_ref().is_ok_and(update_succeeded);
        let error = self
            .fresh_failure
            .take()
            .or_else(|| result.as_ref().err().map(error_value));
        self.mark_initialize_overall_end(success, &source_info, error);
        let metadata = self.into_metadata(options.as_ref());
        event_logger.enqueue(QueuedEvent::from_diagnostics(&user, metadata));
    }
}

#[cfg(test)]
impl DiagnosticsTracker {
    fn new() -> Self {
        Self {
            markers: Vec::new(),
            options: Arc::new(StatsigOptions::new()),
            source_info: None,
            fresh_failure: None,
            dropped_marker_count: 0,
            user: Arc::new(StatsigUserInternal::new("", StatsigUser::new(""), None)),
        }
    }
}

impl DiagnosticsMarker {
    fn new(key: &'static str, action: &'static str) -> Self {
        Self {
            key,
            action,
            timestamp: current_time_ms(),
            step: None,
            success: None,
            status_code: None,
            sdk_region: None,
            attempt: None,
            error: None,
            is_delta: None,
            evaluation_details: None,
        }
    }

    fn with_step(mut self, step: &'static str) -> Self {
        self.step = Some(step);
        self
    }
}

impl DiagnosticsEvaluationDetails {
    fn from_source_info(source_info: &SourceInfo) -> Self {
        Self {
            reason: diagnostics_reason_for(source_info.source()),
            received_at: source_info.received_at(),
            lcut: source_info.lcut(),
        }
    }
}

fn diagnostics_reason_for(source: EvaluationsSource) -> &'static str {
    match source {
        EvaluationsSource::Network => "Network",
        EvaluationsSource::NetworkNotModified => "NetworkNotModified",
        EvaluationsSource::Cache => "Cache",
        EvaluationsSource::ClusterLeader => "ClusterLeader",
        EvaluationsSource::Bootstrap => "Bootstrap",
        EvaluationsSource::Custom(source) => source,
        EvaluationsSource::NoValues => "NoValues",
        EvaluationsSource::Uninitialized => "Uninitialized",
    }
}

fn update_succeeded(outcome: &UpdateOutcome) -> bool {
    if matches!(outcome.fresh, FreshOutcome::Failed(_)) {
        return false;
    }

    matches!(
        &outcome.published_source,
        UpdateValuesSource::Bootstrap
            | UpdateValuesSource::Cache
            | UpdateValuesSource::ClusterLeader
            | UpdateValuesSource::Custom(_)
            | UpdateValuesSource::Network
            | UpdateValuesSource::NetworkNotModified
    )
}

impl DiagnosticsStatsigOptions {
    fn from_options(options: &StatsigOptions) -> Self {
        Self {
            disable_all_caching: options.disable_all_caching,
            disable_all_logging: options.disable_all_logging,
            disable_all_network_traffic: options.disable_all_network_traffic,
            environment: options.statsig_environment_arc(),
            initialization: DiagnosticsInitializationOptions {
                initialize_url: options.initialize_url(),
                request_attempts: options.initialization_request_attempts(),
                retry_backoff_ms: options.initialization_retry_backoff().as_millis() as u64,
                adapter: DebugString(options.initialization.adapter.kind()),
                cache_max_entries: options.initialization.cache_max_entries,
                cache_compression: CompressionValue(options.initialization.cache_compression),
                cache_key_generator: CustomSettingValue(
                    options.initialization.cache_key_generator.is_some(),
                ),
            },
            network: DiagnosticsNetworkOptions {
                timeout_ms: options.network.timeout.as_millis() as u64,
                request_body_byte_limit: options.network.request_body_byte_limit,
                response_body_byte_limit: options.network.response_body_byte_limit,
            },
            event_logging: DiagnosticsEventLoggingOptions {
                log_event_url: options.log_event_url(),
                disable_fast_flush: options.event_logging.disable_fast_flush,
                batch_size: options.event_logging.batch_size,
                max_pending_batches: options.event_logging.max_pending_batches,
                max_in_flight_requests: options.max_in_flight_event_requests(),
                shutdown_strategy: ShutdownStrategyValue(options.event_logging.shutdown_strategy),
                adapter: DebugString(options.event_logging.adapter.kind()),
                compression: CompressionValue(options.event_logging.compression),
                cache_max_events: options.event_logging.cache_max_events,
                cache_compression: CompressionValue(options.event_logging.cache_compression),
            },
            sdk_exception: DiagnosticsSdkExceptionOptions {
                sdk_exception_url: options.sdk_exception_url(),
                adapter: DebugString(options.sdk_exception.adapter.kind()),
            },
            stable_id: DiagnosticsStableIdOptions {
                adapter: DebugString(options.stable_id.adapter.kind()),
            },
            runtime_handle: RuntimeHandleValue(options.runtime_handle.is_some()),
            log_event_worker_channel_capacity: options.log_event_worker_channel_capacity(),
        }
    }
}

fn body_contains_delta_marker(body: &[u8]) -> Option<bool> {
    let body = std::str::from_utf8(body).ok()?;
    if body.contains("\"is_delta\":true") || body.contains("\"isDelta\":true") {
        return Some(true);
    }

    None
}

fn status_code(error: &StatsigError) -> Option<u16> {
    match error {
        StatsigError::Http { status, .. } => Some(*status),
        _ => None,
    }
}

fn sdk_region(error: &StatsigError) -> Option<&str> {
    match error {
        StatsigError::Http { sdk_region, .. } => sdk_region.as_deref(),
        _ => None,
    }
}

fn error_value(error: &StatsigError) -> DiagnosticsError {
    let (message, message_truncated) =
        truncate_diagnostics_string(error.to_string(), MAX_DIAGNOSTICS_ERROR_MESSAGE_CHARS);
    DiagnosticsError {
        name: error.name(),
        message,
        message_truncated,
        code: error_code(error),
    }
}

fn error_code(error: &StatsigError) -> Option<DiagnosticsErrorCode> {
    match error {
        StatsigError::InvalidOption { field, .. } => Some(DiagnosticsErrorCode::Text(field)),
        StatsigError::EventFlushQueueFull { capacity } => {
            Some(DiagnosticsErrorCode::Number(*capacity as u64))
        }
        _ => None,
    }
}

fn truncate_diagnostics_string(value: String, max_chars: usize) -> (String, bool) {
    let mut cutoff = value.len();

    for (char_count, (index, _)) in value.char_indices().enumerate() {
        if char_count == max_chars {
            cutoff = index;
            break;
        }
    }

    if cutoff == value.len() {
        return (value, false);
    }

    (value[..cutoff].to_string(), true)
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

impl Serialize for CustomSettingValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(if self.0 { "custom" } else { "default" })
    }
}

impl Serialize for RuntimeHandleValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(if self.0 { "provided" } else { "owned" })
    }
}

impl Serialize for ShutdownStrategyValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(match self.0 {
            ShutdownStrategy::AttemptFlush => "attempt_flush",
            ShutdownStrategy::Store => "store",
            ShutdownStrategy::DropEvents => "drop_events",
        })
    }
}

impl Serialize for CompressionValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self.0 {
            CompressionConfig::Disabled => serializer.serialize_str("disabled"),
            CompressionConfig::Gzip(options) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "gzip")?;
                map.serialize_entry("level", &options.level)?;
                map.end()
            }
            CompressionConfig::Brotli(options) => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("type", "brotli")?;
                map.serialize_entry("quality", &options.quality)?;
                map.serialize_entry("windowSize", &options.window_size)?;
                map.end()
            }
            CompressionConfig::Zstd(options) => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("type", "zstd")?;
                map.serialize_entry("level", &options.level)?;
                map.serialize_entry("includeChecksum", &options.include_checksum)?;
                map.end()
            }
        }
    }
}

impl<T> Serialize for DebugString<T>
where
    T: fmt::Debug,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(&DebugDisplay(&self.0))
    }
}

struct DebugDisplay<'a, T>(&'a T);

impl<T> fmt::Display for DebugDisplay<'_, T>
where
    T: fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.0)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

#[cfg(test)]
impl DiagnosticsMetadata {
    pub(crate) fn new_for_test() -> Self {
        let mut end = DiagnosticsMarker::new("overall", "end");
        end.success = Some(true);

        Self {
            context: "initialize",
            markers: vec![DiagnosticsMarker::new("overall", "start"), end],
            statsig_options: DiagnosticsStatsigOptions::from_options(&StatsigOptions::new()),
            dropped_marker_count: 0,
        }
    }
}

#[cfg(test)]
#[path = "__tests__/diagnostics_tests.rs"]
mod diagnostics_tests;
