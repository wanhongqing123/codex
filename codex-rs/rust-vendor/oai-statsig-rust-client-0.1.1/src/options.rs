use std::fmt;
use std::iter::FromIterator;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashMap;
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use url::Url;

use crate::HttpClient;
use crate::adapters::{
    CompressionConfig, EvaluationsAdapter, EventLoggingAdapter, SdkExceptionAdapter,
    StableIdAdapter, evaluations, event_logging, sdk_exception, stable_id,
};
use crate::error::StatsigError;
use crate::internal::cache::{
    DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_EVENTS, DEFAULT_USER_CACHE_MAX_ENTRIES,
};
use crate::internal::disk_cache::DiskCacheStore;
use crate::user::StatsigUser;

const DEFAULT_INITIALIZE_URL: &str = "https://featureassets.org/v1/initialize";
const DEFAULT_LOG_EVENT_URL: &str = "https://prodregistryv2.org/v1/rgstr";
pub(crate) const DEFAULT_SDK_EXCEPTION_URL: &str = "https://statsigapi.net/v1/sdk_exception";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_NETWORK_REQUEST_BODY_BYTE_LIMIT: usize = 16 * 1024 * 1024;
const DEFAULT_NETWORK_RESPONSE_BODY_BYTE_LIMIT: usize = 16 * 1024 * 1024;
const DEFAULT_EVENT_LOGGING_FLUSH_BATCH_SIZE: usize = 100;
const DEFAULT_EVENT_LOGGING_MAX_PENDING_BATCHES: usize = 20;
const DEFAULT_EVENT_LOGGING_MAX_IN_FLIGHT_REQUESTS: usize = 3;
const DEFAULT_INITIALIZATION_REQUEST_ATTEMPTS: usize = 1;
const DEFAULT_INITIALIZATION_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const DEFAULT_LOG_EVENT_WORKER_CHANNEL_CAPACITY: usize = 32;
const MIN_NETWORK_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_NETWORK_TIMEOUT: Duration = Duration::from_secs(60);
const MIN_INITIALIZATION_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const MAX_INITIALIZATION_RETRY_BACKOFF: Duration = Duration::from_millis(1000);
const MIN_EVENT_LOGGING_FLUSH_BATCH_SIZE: usize = 10;
const MAX_EVENT_LOGGING_FLUSH_BATCH_SIZE: usize = 500;
const MIN_EVENT_LOGGING_MAX_PENDING_BATCHES: usize = 2;
const MAX_EVENT_LOGGING_MAX_PENDING_BATCHES: usize = 20;
const MIN_CACHE_MAX_ENTRIES: usize = 1;
const MAX_CACHE_MAX_ENTRIES: usize = 20;
const MIN_FAILED_EVENT_CACHE_MAX_EVENTS: usize = 1;
const MAX_FAILED_EVENT_CACHE_MAX_EVENTS: usize = 10_000;
const MIN_BACKGROUND_MAX_IN_FLIGHT_REQUESTS: usize = 1;
const MAX_BACKGROUND_MAX_IN_FLIGHT_REQUESTS: usize = 5;
const MIN_LOG_EVENT_WORKER_CHANNEL_CAPACITY: usize = 1;
const MAX_LOG_EVENT_WORKER_CHANNEL_CAPACITY: usize = 1024;
const MIN_INITIALIZATION_REQUEST_ATTEMPTS: usize = 1;
const MAX_INITIALIZATION_REQUEST_ATTEMPTS: usize = 5;

/// Configuration grouped by environment, initialization, network, event logging,
/// SDK exception, and caching behavior.
///
/// The default configuration uses production Statsig endpoints, automatic HTTP
/// protocol selection, a 10-second network timeout, 16 MiB request and response
/// body byte limits, one initialize request attempt with a 100-millisecond retry
/// backoff, all logging enabled,
/// event batches of 100, up to 20 pending batches, the
/// default HTTP evaluation adapter, event logging adapter, and SDK exception adapter,
/// disabled event payload compression,
/// file-backed caching for initialize payloads, StableID
/// metadata, and failed shutdown events with up to 10 user-scoped initialize
/// entries and 1000 failed shutdown events retained, plain JSON file-cache entries, fast flush enabled,
/// an event logger channel capacity of 32, a lazily-created self-owned
/// background Tokio runtime for event logging, and network traffic enabled.
#[derive(Clone, Debug)]
pub struct StatsigOptions {
    /// Environment variables applied to every user in this client session.
    ///
    /// Default: `None`. When set, the SDK sends these values as
    /// `statsigEnvironment` on initialize and event logging user payloads.
    pub environment: Option<Arc<StatsigEnvironment>>,
    /// Globally disables every SDK-managed disk cache.
    ///
    /// Default: `false`. When `true`, initialization, event logging, SDK exception,
    /// and StableID cache reads and writes are skipped before adapter cache stages run.
    pub disable_all_caching: bool,
    /// Globally disables telemetry emitted by event logging and SDK exception reporting.
    ///
    /// Default: `false`. When `true`, exposure events, custom events, diagnostics,
    /// SDK exception reports, and retained logging backlogs are dropped instead
    /// of being delivered.
    pub disable_all_logging: bool,
    /// Globally disables built-in HTTP access through the default or custom HTTP sender.
    ///
    /// Default: `false`. When `true`, calls through the built-in HTTP
    /// evaluation source, built-in HTTP event delivery sink, and built-in HTTP
    /// SDK exception delivery sink fail before building or sending an HTTP
    /// request. This does not sandbox caller-provided custom sources, sinks,
    /// or adapters.
    pub disable_all_network_traffic: bool,
    /// Controls the network initialize endpoint.
    ///
    /// Default: production initialize endpoint.
    pub initialization: InitializationOptions,
    /// Controls outbound request timeout and byte limits.
    ///
    /// Default: 10-second timeout with 16 MiB request and response body byte limits.
    pub network: NetworkOptions,
    /// Sender used by the built-in evaluation, event, and SDK exception HTTP adapters.
    ///
    /// Default: `None`, using the shared reqwest client when that feature is enabled.
    /// Without the `reqwest` feature, HTTP requests require a caller-provided sender.
    /// The network-disable option and SDK timeout still apply to this sender.
    pub http_client: Option<Arc<dyn HttpClient>>,
    /// Controls queued exposure/custom event delivery.
    ///
    /// Default: event logging enabled, fast flush enabled, production event
    /// endpoint, batch size 100, maximum 20 pending batches, and the default
    /// event logging adapter.
    pub event_logging: EventLoggingOptions,
    /// Controls SDK exception report delivery.
    ///
    /// Default: SDK exception logging enabled, production SDK exception
    /// endpoint, and the default SDK exception adapter.
    pub sdk_exception: SdkExceptionOptions,
    /// Controls StableID resolution and persistence.
    ///
    /// Default: persistent StableID caching is enabled with the default adapter.
    pub stable_id: StableIdOptions,
    /// Controls the root cache directory used by SDK-provided disk cache adapters.
    ///
    /// Default: platform cache directory scoped by environment tier and SDK key
    /// prefix, such as `production_123123`.
    pub root_cache_directory: RootCacheDirectory,
    /// Runs the SDK event logger worker on a caller-provided Tokio runtime.
    ///
    /// Default: `None`, which creates a dedicated background thread with a
    /// current-thread Tokio runtime when initialization or update work starts.
    pub runtime_handle: Option<Handle>,
    /// Capacity used by the SDK's bounded event logger channels.
    ///
    /// This applies to the public command channel and the worker's internal
    /// completion channels.
    ///
    /// Default: `32`. Valid range: 1 to 1024.
    pub log_event_worker_channel_capacity: usize,
}

/// Environment values that apply to every user in a client session.
///
/// The common `tier` key can be set with [`StatsigEnvironment::with_tier`].
/// Additional environment fields can be added with [`StatsigEnvironment::with`].
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct StatsigEnvironment {
    values: AHashMap<String, String>,
}

/// Root cache directory configuration used by SDK-provided disk cache adapters.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum RootCacheDirectory {
    /// Do not provide a root cache directory.
    ///
    /// The SDK passes no cache root in adapter requests, so adapters decide
    /// their own cache paths.
    None,
    /// Use the platform cache directory scoped by environment tier and SDK key prefix.
    ///
    /// Default.
    #[default]
    Default,
    /// Use the provided directory directly as the cache root.
    Custom(PathBuf),
}

impl StatsigEnvironment {
    /// Creates an empty environment.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds or replaces the standard environment tier.
    pub fn with_tier(mut self, tier: impl Into<String>) -> Self {
        self.values.insert("tier".to_string(), tier.into());
        self
    }

    /// Adds or replaces an environment field.
    pub fn with(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.values.insert(key.into(), value.into());
        self
    }

    /// Returns the value for an environment field.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    /// Returns true when no environment fields are set.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Iterates over environment fields in unspecified order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.values
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }
}

impl<K, V> FromIterator<(K, V)> for StatsigEnvironment
where
    K: Into<String>,
    V: Into<String>,
{
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        Self {
            values: AHashMap::from_iter(
                iter.into_iter()
                    .map(|(key, value)| (key.into(), value.into())),
            ),
        }
    }
}

/// Per-call options for [`crate::StatsigClient::initialize_with_opts`].
#[derive(Clone, Copy, Debug, Default)]
pub struct InitializeOpts {
    /// Maximum wall-clock time allowed for the full initialize operation.
    ///
    /// Default: `None`, which allows initialize to run until it succeeds or
    /// returns an underlying error. When set, the timeout covers cache lookup,
    /// network attempts, retry backoff, response processing, diagnostics, and
    /// state finalization from the moment the public call begins.
    pub timeout: Option<Duration>,
    /// Controls whether cache or previous values may satisfy initialize when
    /// fresh loading fails.
    ///
    /// Default: [`FreshValuePolicy::AllowFallback`].
    pub fresh_value_policy: FreshValuePolicy,
}

/// Per-call options for [`crate::StatsigClient::update_user_with_opts`].
#[derive(Clone, Copy, Debug, Default)]
pub struct UpdateUserOpts {
    /// Maximum wall-clock time allowed for the full user update operation.
    ///
    /// Default: `None`, which allows `update_user` to run until it succeeds or
    /// returns an underlying error. When set, the timeout covers cache lookup,
    /// network attempts, retry backoff, response processing, diagnostics, and
    /// state finalization from the moment the public call begins.
    pub timeout: Option<Duration>,
    /// Controls whether cache or previous values may satisfy the user update
    /// when fresh loading fails.
    ///
    /// Default: [`FreshValuePolicy::AllowFallback`].
    pub fresh_value_policy: FreshValuePolicy,
}

/// Controls how async evaluation updates behave when fresh loading fails but
/// usable fallback values are available.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum FreshValuePolicy {
    /// Keep fallback values usable and return a successful update outcome.
    #[default]
    AllowFallback,
    /// Keep fallback values usable, but return the fresh-loading error.
    RequireFresh,
}

/// Action to take when bootstrap validation finds an unsafe or unverifiable pattern.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapValidationAction {
    /// Reject the bootstrap payload.
    Reject,
    /// Accept the bootstrap payload and surface a warning in evaluation reasons.
    Allow,
}

/// Validation policy applied to caller-provided bootstrap payloads.
///
/// Default: reject payloads with a missing bootstrap user, a partial user
/// match, or a StableID mismatch. Payloads that identify a different user ID
/// or different non-StableID custom IDs are always rejected and are not
/// configurable through this policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BootstrapValidationPolicy {
    /// Action for payloads that do not include a bootstrap `user`.
    ///
    /// Default: [`BootstrapValidationAction::Reject`].
    pub missing_user: BootstrapValidationAction,
    /// Action for payloads whose user ID and non-StableID custom IDs match,
    /// but whose remaining evaluation fields differ.
    ///
    /// Default: [`BootstrapValidationAction::Reject`].
    pub partial_user_match: BootstrapValidationAction,
    /// Action for payloads whose bootstrap StableID does not match the
    /// StableID resolved for the current client user.
    ///
    /// Default: [`BootstrapValidationAction::Reject`].
    pub stable_id_mismatch: BootstrapValidationAction,
}

/// Per-call options for caller-provided bootstrap response bytes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BootstrapValuesOpts {
    /// Controls which bootstrap validation failures callers explicitly allow.
    ///
    /// Default: [`BootstrapValidationPolicy::default`], which rejects every
    /// configurable unsafe or unverifiable bootstrap case.
    pub validation_policy: BootstrapValidationPolicy,
}

impl BootstrapValuesOpts {
    /// Creates opts that allow bootstrap payloads without a `user` field while
    /// keeping the other strict validation defaults.
    ///
    /// This is useful only when consuming legacy bootstrap payloads that
    /// predate the embedded user field.
    pub fn allow_missing_user() -> Self {
        Self {
            validation_policy: BootstrapValidationPolicy {
                missing_user: BootstrapValidationAction::Allow,
                ..BootstrapValidationPolicy::default()
            },
        }
    }
}

/// Controls follow-up refresh behavior for a local evaluation update.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RefreshMode {
    /// Do not start a follow-up refresh.
    #[default]
    None,
    /// Fetch fresh values in the background and update cache storage only.
    ///
    /// The client's current values are not replaced by this refresh.
    WarmCache,
    /// Fetch fresh values in the background and replace the client's current values on success.
    ///
    /// WARN: This can change evaluation results after the local operation has already returned.
    /// For example, a gate may evaluate to `false` from local values and later evaluate to
    /// `true` after the background refresh completes.
    ReplaceCurrent,
}

/// Describes how a local initialize or user update should load evaluation values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpdateStrategy<'a> {
    /// Load cache values immediately, then warm cache storage from a background refresh.
    Cache,
    /// Load cache values immediately with explicit follow-up refresh behavior.
    CacheWithOpts {
        /// Controls what the follow-up refresh may change.
        refresh: RefreshMode,
    },
    /// Apply strict caller-provided bootstrap values without starting a refresh.
    Bootstrap(&'a [u8]),
    /// Apply caller-provided bootstrap values with explicit validation and refresh behavior.
    ///
    /// WARN: When `refresh` is [`RefreshMode::ReplaceCurrent`], evaluation results can change
    /// after the local operation returns as fresher values arrive in the background.
    BootstrapWithOpts {
        /// Caller-provided initialize response bytes.
        values: &'a [u8],
        /// Validation behavior for unsafe or unverifiable bootstrap payloads.
        opts: BootstrapValuesOpts,
        /// Controls what the follow-up refresh may change.
        refresh: RefreshMode,
    },
}

/// Hashing mode requested from the initialize endpoint.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum InitializeHashAlgorithm {
    /// Request evaluation names hashed with DJB2.
    #[default]
    Djb2,
    /// Request evaluation names without hashing.
    None,
}

/// Per-call options for [`crate::StatsigClient::shutdown_with_opts`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ShutdownOpts {
    /// Maximum wall-clock time allowed for the full shutdown operation.
    ///
    /// Default: `None`, which allows shutdown to run until the configured
    /// shutdown strategy completes. When set, the timeout covers shutdown from
    /// the moment the public call begins. Expiration abandons remaining
    /// shutdown work on a best-effort basis.
    pub timeout: Option<Duration>,
}

/// Options for loading initialize response data.
#[derive(Clone)]
pub struct InitializationOptions {
    /// Endpoint used when evaluation values are fetched from the network.
    ///
    /// Default: `https://featureassets.org/v1/initialize`.
    pub initialize_url: String,
    /// Hashing mode requested from the initialize endpoint.
    ///
    /// Default: [`InitializeHashAlgorithm::Djb2`].
    pub hash_algorithm: InitializeHashAlgorithm,
    /// Total number of initialize request attempts, including the first request.
    ///
    /// Default: 1. Must be between 1 and 5 when assigned directly. The
    /// builder method clamps out-of-range values.
    pub request_attempts: usize,
    /// Base delay applied between initialize retry attempts after retryable failures.
    ///
    /// Default: 100 milliseconds. Each retry waits this value multiplied by
    /// the failed attempt count. Valid range: 100 to 1000 milliseconds.
    pub retry_backoff: Duration,
    /// Adapter for loading cache and fresh evaluation values.
    ///
    /// Default: [`crate::adapters::EvaluationsAdapter::default`].
    pub adapter: Arc<EvaluationsAdapter>,
    /// Maximum number of distinct user cache entries retained before the oldest
    /// entry is evicted.
    ///
    /// Default: 10. Valid range: 1 to 20.
    pub cache_max_entries: usize,
    /// Compression used by the SDK cache layer for user entries.
    ///
    /// Default: [`CompressionConfig::Disabled`].
    pub cache_compression: CompressionConfig,
    /// Custom initialize response cache key generator for the SDK key, user identity,
    /// and configured environment.
    ///
    /// Default: `None`, which uses a djb2 hash of the SDK key, user ID, custom IDs
    /// sorted by key, and environment values sorted by key.
    pub cache_key_generator: Option<Arc<EvaluationsCacheKeyGenerator>>,
}

/// Built-in Statsig HTTP protocol selection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum HttpProtocolMode {
    /// Lets the HTTP client choose the protocol supported by the endpoint.
    ///
    /// Default. For HTTPS endpoints, HTTP/2 is preferred when the server supports
    /// it and HTTP/1.1 is used otherwise. Plain HTTP endpoints use HTTP/1.1.
    #[default]
    Auto,
    /// Requires HTTP/2 for every built-in HTTP request.
    ///
    /// This uses HTTP/2 prior knowledge and does not fall back to HTTP/1.1.
    Http2Only,
}

/// Common options applied to Statsig HTTP requests.
#[derive(Clone, Copy, Debug)]
pub struct NetworkOptions {
    /// Protocol selection for the default reqwest sender; custom senders configure their own.
    ///
    /// Default: [`HttpProtocolMode::Auto`].
    pub protocol_mode: HttpProtocolMode,
    /// Maximum wall-clock time allowed for a Statsig HTTP request.
    ///
    /// Default: 10 seconds. Valid range: 5 to 60 seconds.
    pub timeout: Duration,
    /// Maximum built-in HTTP request body size in bytes.
    ///
    /// Default: 16 MiB. Set to `None` to disable the SDK request body limit.
    /// When set, this applies to initialize, event logging, and SDK exception
    /// requests sent through the built-in HTTP sources and sinks. Event logging
    /// requests are checked after optional payload compression.
    pub request_body_byte_limit: Option<usize>,
    /// Maximum built-in HTTP response body size in bytes.
    ///
    /// Default: 16 MiB. Set to `None` to disable the SDK response body limit.
    /// When set, this applies to initialize, event logging, and SDK exception
    /// responses read through the built-in HTTP sources and sinks after any
    /// supported HTTP response decompression.
    pub response_body_byte_limit: Option<usize>,
}

/// Options for exposure and custom event delivery.
#[derive(Clone, Debug)]
pub struct EventLoggingOptions {
    /// Endpoint used when queued events are flushed over HTTP.
    ///
    /// Default: `https://prodregistryv2.org/v1/rgstr`.
    pub log_event_url: String,
    /// Disables the one-shot fast flush after startup event-recording attempts.
    ///
    /// Default: `false`.
    pub disable_fast_flush: bool,
    /// Number of events included in each flush batch before splitting.
    ///
    /// Default: 100. Valid range: 10 to 500.
    pub batch_size: usize,
    /// Backpressure limit for batches waiting to be flushed.
    ///
    /// Default: 20. Valid range: 2 to 20.
    pub max_pending_batches: usize,
    /// Maximum number of event flush requests that may run at once.
    ///
    /// Default: 3. Must be between 1 and 5 when assigned directly. The
    /// builder method clamps out-of-range values.
    pub max_in_flight_requests: usize,
    /// Behavior used for queued events when the client shuts down.
    ///
    /// Default: [`ShutdownStrategy::AttemptFlush`].
    pub shutdown_strategy: ShutdownStrategy,
    /// Adapter used to drain retained events, deliver queued events, and store undelivered events.
    ///
    /// Default: [`crate::adapters::EventLoggingAdapter::default`].
    pub adapter: Arc<EventLoggingAdapter>,
    /// Compression used by the built-in HTTP event delivery sink.
    ///
    /// Default: [`CompressionConfig::Disabled`]. This setting is used by the
    /// built-in HTTP event delivery sink.
    pub compression: CompressionConfig,
    /// Maximum number of stored undelivered events retained before the oldest
    /// events are evicted.
    ///
    /// Default: 1000. Valid range: 1 to 10000.
    pub cache_max_events: usize,
    /// Compression used by the SDK cache layer for stored event entries.
    ///
    /// Default: [`CompressionConfig::Disabled`].
    pub cache_compression: CompressionConfig,
}

/// Options for SDK exception report delivery.
#[derive(Clone, Debug)]
pub struct SdkExceptionOptions {
    /// Endpoint used when SDK exceptions are reported over HTTP.
    ///
    /// Default: `https://statsigapi.net/v1/sdk_exception`.
    pub sdk_exception_url: String,
    /// Adapter used to drain retained SDK exception reports, deliver reports, and store undelivered reports.
    ///
    /// Default: [`crate::adapters::SdkExceptionAdapter::default`], a best-effort HTTP delivery
    /// adapter with no SDK exception backlog storage.
    pub adapter: Arc<SdkExceptionAdapter>,
}

/// Options for StableID resolution and persistence.
#[derive(Clone)]
pub struct StableIdOptions {
    /// Adapter used to load and persist StableID metadata.
    ///
    /// Default: [`crate::adapters::StableIdAdapter::default`].
    pub adapter: Arc<StableIdAdapter>,
}

/// Borrowed, human-readable view of the option values useful in debug logs.
pub(crate) struct StatsigOptionsLogSummary<'a> {
    options: &'a StatsigOptions,
}

/// Function used to generate an initialize response cache key.
pub type EvaluationsCacheKeyGenerator =
    dyn Fn(&str, &StatsigUser, Option<&StatsigEnvironment>) -> String + Send + Sync + 'static;

/// Per-evaluation exposure logging behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExposureLoggingMode {
    /// Queue an exposure event when the evaluation is consumed.
    ///
    /// This is the default for all evaluation options.
    Auto,
    /// Evaluate without queuing an exposure event.
    ///
    /// When event logging remains enabled, the SDK still reports names checked
    /// without exposures in aggregated `statsig::non_exposed_checks` events.
    Disabled,
}

/// Behavior used for queued events when the client shuts down.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ShutdownStrategy {
    /// Let active event flushes finish, continue sending any remaining queued batches, and make
    /// one final shutdown flush attempt for anything left in memory.
    ///
    /// If the final shutdown flush fails, the remaining events are stored by the event logging adapter.
    #[default]
    AttemptFlush,
    /// Abort active event flushes, reclaim their batches, and ask the event logging adapter to store the
    /// remaining queued events.
    Store,
    /// Abort active event flushes and drop the remaining queued events without making a cache
    /// write attempt.
    DropEvents,
}

/// Options accepted by feature gate evaluation APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeatureGateEvaluationOpts {
    /// Controls whether this evaluation queues an exposure event.
    ///
    /// Default: [`ExposureLoggingMode::Auto`].
    pub exposure_logging_mode: ExposureLoggingMode,
}

/// Options accepted by dynamic config evaluation APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DynamicConfigEvaluationOpts {
    /// Controls whether this evaluation queues an exposure event.
    ///
    /// Default: [`ExposureLoggingMode::Auto`].
    pub exposure_logging_mode: ExposureLoggingMode,
}

/// Options accepted by experiment evaluation APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExperimentEvaluationOpts {
    /// Controls whether this evaluation queues an exposure event.
    ///
    /// Default: [`ExposureLoggingMode::Auto`].
    pub exposure_logging_mode: ExposureLoggingMode,
}

/// Options accepted by layer evaluation APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LayerEvaluationOpts {
    /// Controls whether layer parameter reads queue exposure events.
    ///
    /// Disabled exposure logging reports layer lookup names in aggregated
    /// `statsig::non_exposed_checks` events when event logging remains enabled.
    /// Default exposure logging queues layer exposure events only when a
    /// parameter is successfully read.
    ///
    /// Default: [`ExposureLoggingMode::Auto`].
    pub exposure_logging_mode: ExposureLoggingMode,
}

/// Options accepted by parameter store evaluation APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParameterStoreEvaluationOpts {
    /// Controls whether mapped parameter reads queue underlying exposure events.
    ///
    /// Parameter store lookups are still reported in aggregated
    /// `statsig::non_exposed_checks` events when event logging remains enabled,
    /// regardless of this value.
    ///
    /// Default: [`ExposureLoggingMode::Auto`].
    pub exposure_logging_mode: ExposureLoggingMode,
}

macro_rules! impl_default_evaluation_opts {
    ($($opts:ty),* $(,)?) => {
        $(
            impl Default for $opts {
                fn default() -> Self {
                    Self {
                        exposure_logging_mode: ExposureLoggingMode::Auto,
                    }
                }
            }
        )*
    };
}

impl_default_evaluation_opts!(
    FeatureGateEvaluationOpts,
    DynamicConfigEvaluationOpts,
    ExperimentEvaluationOpts,
    LayerEvaluationOpts,
    ParameterStoreEvaluationOpts,
);

impl Default for InitializationOptions {
    fn default() -> Self {
        Self {
            initialize_url: DEFAULT_INITIALIZE_URL.to_string(),
            hash_algorithm: InitializeHashAlgorithm::Djb2,
            request_attempts: DEFAULT_INITIALIZATION_REQUEST_ATTEMPTS,
            retry_backoff: DEFAULT_INITIALIZATION_RETRY_BACKOFF,
            adapter: Arc::new(evaluations::statsig_provided_default()),
            cache_max_entries: DEFAULT_USER_CACHE_MAX_ENTRIES,
            cache_compression: CompressionConfig::Disabled,
            cache_key_generator: None,
        }
    }
}

impl Default for BootstrapValidationPolicy {
    fn default() -> Self {
        Self {
            missing_user: BootstrapValidationAction::Reject,
            partial_user_match: BootstrapValidationAction::Reject,
            stable_id_mismatch: BootstrapValidationAction::Reject,
        }
    }
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            protocol_mode: HttpProtocolMode::default(),
            timeout: DEFAULT_TIMEOUT,
            request_body_byte_limit: Some(DEFAULT_NETWORK_REQUEST_BODY_BYTE_LIMIT),
            response_body_byte_limit: Some(DEFAULT_NETWORK_RESPONSE_BODY_BYTE_LIMIT),
        }
    }
}

impl Default for EventLoggingOptions {
    fn default() -> Self {
        Self {
            log_event_url: DEFAULT_LOG_EVENT_URL.to_string(),
            disable_fast_flush: false,
            batch_size: DEFAULT_EVENT_LOGGING_FLUSH_BATCH_SIZE,
            max_pending_batches: DEFAULT_EVENT_LOGGING_MAX_PENDING_BATCHES,
            max_in_flight_requests: DEFAULT_EVENT_LOGGING_MAX_IN_FLIGHT_REQUESTS,
            shutdown_strategy: ShutdownStrategy::AttemptFlush,
            adapter: Arc::new(event_logging::statsig_provided_default()),
            compression: CompressionConfig::Disabled,
            cache_max_events: DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_EVENTS,
            cache_compression: CompressionConfig::Disabled,
        }
    }
}

impl Default for SdkExceptionOptions {
    fn default() -> Self {
        Self {
            sdk_exception_url: DEFAULT_SDK_EXCEPTION_URL.to_string(),
            adapter: Arc::new(sdk_exception::statsig_provided_default()),
        }
    }
}

impl Default for StableIdOptions {
    fn default() -> Self {
        Self {
            adapter: Arc::new(stable_id::statsig_provided_default()),
        }
    }
}

impl Default for StatsigOptions {
    fn default() -> Self {
        Self {
            environment: None,
            disable_all_caching: false,
            disable_all_logging: false,
            disable_all_network_traffic: false,
            initialization: InitializationOptions::default(),
            network: NetworkOptions::default(),
            http_client: None,
            event_logging: EventLoggingOptions::default(),
            sdk_exception: SdkExceptionOptions::default(),
            stable_id: StableIdOptions::default(),
            root_cache_directory: RootCacheDirectory::default(),
            runtime_handle: None,
            log_event_worker_channel_capacity: DEFAULT_LOG_EVENT_WORKER_CHANNEL_CAPACITY,
        }
    }
}

impl fmt::Debug for StableIdOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StableIdOptions")
            .field("adapter", &self.adapter)
            .finish()
    }
}

impl fmt::Debug for InitializationOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InitializationOptions")
            .field("initialize_url", &self.initialize_url)
            .field("hash_algorithm", &self.hash_algorithm)
            .field("request_attempts", &self.request_attempts)
            .field("retry_backoff", &self.retry_backoff)
            .field("adapter", &self.adapter)
            .field("cache_max_entries", &self.cache_max_entries)
            .field("cache_compression", &self.cache_compression)
            .field(
                "cache_key_generator",
                &self.cache_key_generator.as_ref().map(|_| "<custom>"),
            )
            .finish()
    }
}

impl fmt::Display for StatsigOptionsLogSummary<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let options = self.options;
        let cache_key_generator = if options.initialization.cache_key_generator.is_some() {
            "custom"
        } else {
            "default"
        };
        let runtime = if options.runtime_handle.is_some() {
            "provided"
        } else {
            "owned"
        };

        write!(
            formatter,
            concat!(
                "=========== StatsigClient Creation ===========\n",
                "environment options\n",
                "- environment: {environment}\n",
                "\n",
                "initialization options\n",
                "- url: {initialize_url}\n",
                "- hash_algorithm: {initialize_hash_algorithm:?}\n",
                "- attempts: {initialize_attempts}\n",
                "- retry_backoff: {initialize_retry_backoff:?}\n",
                "- cache_max_entries: {initialize_cache_max_entries}\n",
                "- cache_compression: {initialize_cache_compression:?}\n",
                "- cache_key_generator: {cache_key_generator}\n",
                "\n",
                "network options\n",
                "- is_disabled: {network_is_disabled}\n",
                "- protocol_mode: {network_protocol_mode:?}\n",
                "- timeout: {network_timeout:?}\n",
                "- request_body_byte_limit: {network_request_body_byte_limit:?}\n",
                "- response_body_byte_limit: {network_response_body_byte_limit:?}\n",
                "\n",
                "logging options\n",
                "- all_disabled: {all_logging_disabled}\n",
                "\n",
                "caching options\n",
                "- all_disabled: {all_caching_disabled}\n",
                "\n",
                "event logging options\n",
                "- url: {log_event_url}\n",
                "- fast_flush_disabled: {event_logging_fast_flush_disabled}\n",
                "- batch_size: {event_logging_batch_size}\n",
                "- max_pending_batches: {event_logging_max_pending_batches}\n",
                "- max_in_flight_requests: {event_logging_max_in_flight_requests}\n",
                "- shutdown_strategy: {event_logging_shutdown_strategy:?}\n",
                "- compression: {event_logging_compression:?}\n",
                "- cache_max_events: {event_logging_cache_max_events}\n",
                "- cache_compression: {event_logging_cache_compression:?}\n",
                "\n",
                "sdk exception options\n",
                "- url: {sdk_exception_url}\n",
                "\n",
                "runtime options\n",
                "- runtime: {runtime}\n",
                "- worker_channel_capacity: {worker_channel_capacity}\n",
                "=============================================="
            ),
            environment = if options.environment.is_some() {
                "set"
            } else {
                "unset"
            },
            initialize_url = options.initialization.initialize_url,
            initialize_hash_algorithm = options.initialization.hash_algorithm,
            initialize_attempts = options.initialization.request_attempts,
            initialize_retry_backoff = options.initialization.retry_backoff,
            initialize_cache_max_entries = options.initialization.cache_max_entries,
            initialize_cache_compression = options.initialization.cache_compression,
            network_is_disabled = options.disable_all_network_traffic,
            network_protocol_mode = options.network.protocol_mode,
            network_timeout = options.network.timeout,
            network_request_body_byte_limit = options.network.request_body_byte_limit,
            network_response_body_byte_limit = options.network.response_body_byte_limit,
            all_logging_disabled = options.disable_all_logging,
            all_caching_disabled = options.disable_all_caching,
            log_event_url = options.event_logging.log_event_url,
            event_logging_fast_flush_disabled = options.event_logging.disable_fast_flush,
            event_logging_batch_size = options.event_logging.batch_size,
            event_logging_max_pending_batches = options.event_logging.max_pending_batches,
            event_logging_max_in_flight_requests = options.event_logging.max_in_flight_requests,
            event_logging_shutdown_strategy = options.event_logging.shutdown_strategy,
            event_logging_compression = options.event_logging.compression,
            event_logging_cache_max_events = options.event_logging.cache_max_events,
            event_logging_cache_compression = options.event_logging.cache_compression,
            sdk_exception_url = options.sdk_exception.sdk_exception_url,
            cache_key_generator = cache_key_generator,
            runtime = runtime,
            worker_channel_capacity = options.log_event_worker_channel_capacity,
        )
    }
}

impl StatsigOptions {
    /// Creates options using production Statsig endpoints and default limits.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets environment values applied to every user in this client session.
    pub fn with_environment(mut self, environment: StatsigEnvironment) -> Self {
        self.environment = Some(Arc::new(environment));
        self
    }

    /// Sets the standard environment tier applied to every user in this client session.
    pub fn with_environment_tier(mut self, tier: impl Into<String>) -> Self {
        let environment = self
            .environment
            .get_or_insert_with(|| Arc::new(StatsigEnvironment::default()));
        Arc::make_mut(environment)
            .values
            .insert("tier".to_string(), tier.into());
        self
    }

    /// Overrides the endpoint used for initialize requests.
    pub fn with_initialize_url(mut self, url: impl Into<String>) -> Self {
        self.initialization.initialize_url = url.into();
        self
    }

    /// Sets the hashing mode requested from the initialize endpoint.
    pub fn with_initialize_hash_algorithm(
        mut self,
        hash_algorithm: InitializeHashAlgorithm,
    ) -> Self {
        self.initialization.hash_algorithm = hash_algorithm;
        self
    }

    /// Sets how many total initialize request attempts are allowed.
    ///
    /// Values outside 1 to 5 are clamped.
    pub fn with_initialization_request_attempts(mut self, count: usize) -> Self {
        self.initialization.request_attempts = clamp_initialization_request_attempts(count);
        self
    }

    /// Sets the base delay between initialize retry attempts after retryable failures.
    ///
    /// Each retry waits this value multiplied by the failed attempt count.
    /// Valid range: 100 to 1000 milliseconds.
    pub fn with_initialization_retry_backoff(mut self, backoff: Duration) -> Self {
        self.initialization.retry_backoff = backoff;
        self
    }

    /// Uses a caller-provided adapter to load evaluation values.
    pub fn with_evaluations_adapter(mut self, adapter: EvaluationsAdapter) -> Self {
        self.initialization.adapter = Arc::new(adapter);
        self
    }

    /// Overrides the endpoint used to flush queued events.
    pub fn with_log_event_url(mut self, url: impl Into<String>) -> Self {
        self.event_logging.log_event_url = url.into();
        self
    }

    /// Overrides the endpoint used to report SDK exceptions.
    pub fn with_sdk_exception_url(mut self, url: impl Into<String>) -> Self {
        self.sdk_exception.sdk_exception_url = url.into();
        self
    }

    /// Uses a caller-owned HTTP sender for initialize, event logging, and SDK exceptions.
    pub fn with_http_client(mut self, client: impl HttpClient + 'static) -> Self {
        self.http_client = Some(Arc::new(client));
        self
    }

    /// Applies a timeout to initialize, event logging, and SDK exception HTTP requests.
    ///
    /// Valid range: 5 to 60 seconds.
    pub fn with_network_timeout(mut self, timeout: Duration) -> Self {
        self.network.timeout = timeout;
        self
    }

    /// Sets the built-in HTTP protocol selection.
    ///
    /// Default: [`HttpProtocolMode::Auto`].
    pub fn with_http_protocol_mode(mut self, mode: HttpProtocolMode) -> Self {
        self.network.protocol_mode = mode;
        self
    }

    /// Sets the maximum built-in HTTP request body size in bytes.
    ///
    /// Default: 16 MiB. Set to `None` to disable the SDK request body limit.
    /// When set, the value must be at least 1 byte.
    pub fn with_network_request_body_byte_limit(mut self, limit: Option<usize>) -> Self {
        self.network.request_body_byte_limit = limit;
        self
    }

    /// Sets the maximum built-in HTTP response body size in bytes.
    ///
    /// Default: 16 MiB. Set to `None` to disable the SDK response body limit.
    /// When set, the value must be at least 1 byte and applies after any
    /// supported HTTP response decompression.
    pub fn with_network_response_body_byte_limit(mut self, limit: Option<usize>) -> Self {
        self.network.response_body_byte_limit = limit;
        self
    }

    /// Enables or disables the default or custom sender used by built-in HTTP adapters.
    ///
    /// Default: `false`. When `disabled` is `true`, built-in HTTP sources and sinks fail
    /// before building or sending HTTP requests.
    /// Caller-provided sources, sinks, and adapters are not
    /// sandboxed by this option.
    pub fn with_disable_all_network_traffic(mut self, disabled: bool) -> Self {
        self.disable_all_network_traffic = disabled;
        self
    }

    /// Sets whether all event and SDK exception logging telemetry is disabled.
    pub fn with_disable_all_logging(mut self, disabled: bool) -> Self {
        self.disable_all_logging = disabled;
        self
    }

    /// Enables or disables the one-shot startup fast flush using positive boolean semantics.
    pub fn with_event_logging_fast_flush_enabled(mut self, enabled: bool) -> Self {
        self.event_logging.disable_fast_flush = !enabled;
        self
    }

    /// Enables or disables the one-shot startup fast flush using the underlying disable flag.
    pub fn with_event_logging_fast_flush_disabled(mut self, disabled: bool) -> Self {
        self.event_logging.disable_fast_flush = disabled;
        self
    }

    /// Sets how many events are grouped into each flush batch.
    ///
    /// Valid range: 10 to 500.
    pub fn with_event_logging_flush_batch_size(mut self, size: usize) -> Self {
        self.event_logging.batch_size = size;
        self
    }

    /// Sets how many batches may wait in memory before old batches are dropped.
    ///
    /// Valid range: 2 to 20.
    pub fn with_event_logging_max_pending_batches(mut self, count: usize) -> Self {
        self.event_logging.max_pending_batches = count;
        self
    }

    /// Sets how many event flush requests may run concurrently.
    ///
    /// Values outside 1 to 5 are clamped.
    pub fn with_event_logging_max_in_flight_requests(mut self, count: usize) -> Self {
        self.event_logging.max_in_flight_requests = clamp_background_max_in_flight_requests(count);
        self
    }

    /// Sets how queued events are handled when the client shuts down.
    pub fn with_event_logging_shutdown_strategy(mut self, strategy: ShutdownStrategy) -> Self {
        self.event_logging.shutdown_strategy = strategy;
        self
    }

    /// Uses a caller-provided adapter to drain, deliver, and store queued events.
    pub fn with_event_logging_adapter(mut self, adapter: EventLoggingAdapter) -> Self {
        self.event_logging.adapter = Arc::new(adapter);
        self
    }

    /// Sets compression for the built-in HTTP event delivery sink.
    ///
    /// This applies when event logging uses the default event logging adapter.
    pub fn with_event_logging_compression(mut self, compression: CompressionConfig) -> Self {
        self.event_logging.compression = compression;
        self
    }

    /// Uses a caller-provided adapter to drain, deliver, and store SDK exception reports.
    pub fn with_sdk_exception_adapter(mut self, adapter: SdkExceptionAdapter) -> Self {
        self.sdk_exception.adapter = Arc::new(adapter);
        self
    }

    /// Sets whether every SDK-managed cache is disabled.
    pub fn with_disable_all_caching(mut self, disabled: bool) -> Self {
        self.disable_all_caching = disabled;
        self
    }

    /// Sets how many distinct user cache entries may be retained.
    ///
    /// Valid range: 1 to 20.
    pub fn with_cache_max_entries(mut self, count: usize) -> Self {
        self.initialization.cache_max_entries = count;
        self
    }

    /// Sets how many undelivered events may be retained in event logging cache.
    ///
    /// Valid range: 1 to 10000.
    pub fn with_event_logging_cache_max_events(mut self, count: usize) -> Self {
        self.event_logging.cache_max_events = count;
        self
    }

    /// Sets the root cache directory behavior for SDK-provided disk cache adapters.
    ///
    /// Default: [`RootCacheDirectory::Default`], which uses the platform cache
    /// directory with an appended scope directory such as `production_123123`
    /// for each client instance. Passing a plain path uses
    /// [`RootCacheDirectory::Custom`], which uses that path directly.
    /// The default SDK exception adapter is best-effort HTTP-only and does not use this directory.
    /// Cluster SDK exception adapters accept their own shared cache directory.
    pub fn with_root_cache_directory(
        mut self,
        root_cache_directory: impl Into<RootCacheDirectory>,
    ) -> Self {
        self.root_cache_directory = root_cache_directory.into();
        self
    }

    /// Sets compression for cached initialize and event backlog entries.
    pub fn with_cache_compression(mut self, compression: CompressionConfig) -> Self {
        self.initialization.cache_compression = compression;
        self.event_logging.cache_compression = compression;
        self
    }

    /// Uses a caller-provided function to generate user-scoped cache keys.
    pub fn with_cache_key_generator(
        mut self,
        generator: impl Fn(&str, &StatsigUser, Option<&StatsigEnvironment>) -> String
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.initialization.cache_key_generator = Some(Arc::new(generator));
        self
    }

    /// Uses a caller-provided adapter to load and persist StableIDs.
    pub fn with_stable_id_adapter(mut self, adapter: StableIdAdapter) -> Self {
        self.stable_id.adapter = Arc::new(adapter);
        self
    }

    /// Runs the SDK event logger worker on a caller-provided Tokio runtime.
    ///
    /// When this is not set, the client creates its own background thread with
    /// a current-thread Tokio runtime when initialization or update work starts.
    pub fn with_runtime_handle(mut self, runtime_handle: Handle) -> Self {
        self.runtime_handle = Some(runtime_handle);
        self
    }

    /// Sets the capacity used by the SDK's bounded event logger channels.
    ///
    /// This applies to the public command channel and the worker's internal
    /// completion channels.
    ///
    /// Valid range: 1 to 1024.
    pub fn with_log_event_worker_channel_capacity(mut self, capacity: usize) -> Self {
        self.log_event_worker_channel_capacity = capacity;
        self
    }

    pub(crate) fn initialize_url(&self) -> String {
        self.initialization.initialize_url()
    }

    pub(crate) fn statsig_environment(&self) -> Option<&StatsigEnvironment> {
        self.environment.as_deref()
    }

    pub(crate) fn statsig_environment_arc(&self) -> Option<Arc<StatsigEnvironment>> {
        self.environment.as_ref().map(Arc::clone)
    }

    pub(crate) fn initialize_hash_algorithm(&self) -> InitializeHashAlgorithm {
        self.initialization.hash_algorithm
    }

    pub(crate) fn log_event_url(&self) -> String {
        self.event_logging.log_event_url()
    }

    pub(crate) fn sdk_exception_url(&self) -> String {
        self.sdk_exception.sdk_exception_url()
    }

    pub(crate) fn max_in_flight_event_requests(&self) -> usize {
        self.event_logging.max_in_flight_requests()
    }

    pub(crate) fn initialization_request_attempts(&self) -> usize {
        self.initialization.request_attempts()
    }

    pub(crate) fn initialization_retry_backoff(&self) -> Duration {
        self.initialization.retry_backoff
    }

    pub(crate) fn evaluations_adapter(&self) -> Arc<EvaluationsAdapter> {
        self.initialization.adapter.clone()
    }

    pub(crate) fn event_logging_adapter(&self) -> Arc<EventLoggingAdapter> {
        self.event_logging.adapter.clone()
    }

    pub(crate) fn sdk_exception_adapter(&self) -> Arc<SdkExceptionAdapter> {
        self.sdk_exception.adapter.clone()
    }

    pub(crate) fn stable_id_adapter(&self) -> Arc<StableIdAdapter> {
        self.stable_id.adapter.clone()
    }

    pub(crate) fn runtime_handle(&self) -> Option<Handle> {
        self.runtime_handle.clone()
    }

    pub(crate) fn log_event_worker_channel_capacity(&self) -> usize {
        self.log_event_worker_channel_capacity
    }

    pub(crate) fn log_summary(&self) -> StatsigOptionsLogSummary<'_> {
        StatsigOptionsLogSummary { options: self }
    }

    pub(crate) fn resolved_root_cache_directory(&self, sdk_key: &str) -> Option<PathBuf> {
        self.root_cache_directory
            .resolved_directory(sdk_key, self.environment.as_deref())
    }

    pub(crate) fn validate(&self) -> Result<(), StatsigError> {
        validate_http_url(
            "initialization.initialize_url",
            &self.initialization.initialize_url,
        )?;
        validate_http_url(
            "event_logging.log_event_url",
            &self.event_logging.log_event_url,
        )?;
        validate_http_url(
            "sdk_exception.sdk_exception_url",
            &self.sdk_exception.sdk_exception_url,
        )?;
        validate_duration_range(
            "network.timeout",
            self.network.timeout,
            MIN_NETWORK_TIMEOUT,
            MAX_NETWORK_TIMEOUT,
            "must be between 5s and 60s",
        )?;
        validate_optional_usize_min(
            "network.request_body_byte_limit",
            self.network.request_body_byte_limit,
            1,
            "must be at least 1 byte",
        )?;
        validate_optional_usize_min(
            "network.response_body_byte_limit",
            self.network.response_body_byte_limit,
            1,
            "must be at least 1 byte",
        )?;
        validate_usize_range(
            "initialization.request_attempts",
            self.initialization.request_attempts,
            MIN_INITIALIZATION_REQUEST_ATTEMPTS,
            MAX_INITIALIZATION_REQUEST_ATTEMPTS,
            "must be between 1 and 5",
        )?;
        validate_duration_range(
            "initialization.retry_backoff",
            self.initialization.retry_backoff,
            MIN_INITIALIZATION_RETRY_BACKOFF,
            MAX_INITIALIZATION_RETRY_BACKOFF,
            "must be between 100ms and 1000ms",
        )?;
        validate_usize_range(
            "event_logging.batch_size",
            self.event_logging.batch_size,
            MIN_EVENT_LOGGING_FLUSH_BATCH_SIZE,
            MAX_EVENT_LOGGING_FLUSH_BATCH_SIZE,
            "must be between 10 and 500",
        )?;
        validate_usize_range(
            "event_logging.max_pending_batches",
            self.event_logging.max_pending_batches,
            MIN_EVENT_LOGGING_MAX_PENDING_BATCHES,
            MAX_EVENT_LOGGING_MAX_PENDING_BATCHES,
            "must be between 2 and 20",
        )?;
        validate_usize_range(
            "initialization.cache_max_entries",
            self.initialization.cache_max_entries,
            MIN_CACHE_MAX_ENTRIES,
            MAX_CACHE_MAX_ENTRIES,
            "must be between 1 and 20",
        )?;
        validate_usize_range(
            "event_logging.cache_max_events",
            self.event_logging.cache_max_events,
            MIN_FAILED_EVENT_CACHE_MAX_EVENTS,
            MAX_FAILED_EVENT_CACHE_MAX_EVENTS,
            "must be between 1 and 10000",
        )?;
        validate_usize_range(
            "log_event_worker_channel_capacity",
            self.log_event_worker_channel_capacity,
            MIN_LOG_EVENT_WORKER_CHANNEL_CAPACITY,
            MAX_LOG_EVENT_WORKER_CHANNEL_CAPACITY,
            "must be between 1 and 1024",
        )?;
        self.event_logging
            .compression
            .validate_for_event_logging()?;
        self.initialization
            .cache_compression
            .validate_for_initialization_cache()?;
        self.event_logging
            .cache_compression
            .validate_for_event_cache()?;

        Ok(())
    }
}

impl RootCacheDirectory {
    fn resolved_directory(
        &self,
        sdk_key: &str,
        environment: Option<&StatsigEnvironment>,
    ) -> Option<PathBuf> {
        match self {
            Self::None => None,
            Self::Default => Some(
                DiskCacheStore::default_directory()
                    .join(default_cache_directory_scope(sdk_key, environment)),
            ),
            Self::Custom(directory) => Some(directory.clone()),
        }
    }
}

impl From<PathBuf> for RootCacheDirectory {
    fn from(directory: PathBuf) -> Self {
        Self::Custom(directory)
    }
}

impl From<&PathBuf> for RootCacheDirectory {
    fn from(directory: &PathBuf) -> Self {
        Self::Custom(directory.to_path_buf())
    }
}

impl From<&Path> for RootCacheDirectory {
    fn from(directory: &Path) -> Self {
        Self::Custom(directory.to_path_buf())
    }
}

impl From<String> for RootCacheDirectory {
    fn from(directory: String) -> Self {
        Self::Custom(PathBuf::from(directory))
    }
}

impl From<&String> for RootCacheDirectory {
    fn from(directory: &String) -> Self {
        Self::Custom(PathBuf::from(directory))
    }
}

impl From<&str> for RootCacheDirectory {
    fn from(directory: &str) -> Self {
        Self::Custom(PathBuf::from(directory))
    }
}

fn default_cache_directory_scope(
    sdk_key: &str,
    environment: Option<&StatsigEnvironment>,
) -> String {
    let tier = environment
        .and_then(|environment| environment.get("tier"))
        .unwrap_or("no_tier");
    let tier = sanitize_cache_path_component(tier, "no_tier");
    let sdk_key = sdk_key.strip_prefix("client-").unwrap_or(sdk_key);
    let sdk_key_prefix = sdk_key.chars().take(6).collect::<String>();
    let sdk_key_prefix = sanitize_cache_path_component(&sdk_key_prefix, "unknown");

    format!("{tier}_{sdk_key_prefix}")
}

fn sanitize_cache_path_component(value: &str, fallback: &str) -> String {
    let sanitized = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect::<String>();

    if sanitized.is_empty() {
        fallback.to_string()
    } else {
        sanitized
    }
}

fn validate_http_url(field: &'static str, value: &str) -> Result<(), StatsigError> {
    let parsed = Url::parse(value).map_err(|_| invalid_option(field, "must be a valid URL"))?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(invalid_option(field, "must use http or https"));
    }

    if parsed.host_str().is_none() {
        return Err(invalid_option(field, "must include a host"));
    }

    Ok(())
}

fn validate_duration_range(
    field: &'static str,
    value: Duration,
    min: Duration,
    max: Duration,
    reason: &'static str,
) -> Result<(), StatsigError> {
    if value < min || value > max {
        return Err(invalid_option(field, reason));
    }

    Ok(())
}

fn validate_usize_range(
    field: &'static str,
    value: usize,
    min: usize,
    max: usize,
    reason: &'static str,
) -> Result<(), StatsigError> {
    if value < min || value > max {
        return Err(invalid_option(field, reason));
    }

    Ok(())
}

fn validate_optional_usize_min(
    field: &'static str,
    value: Option<usize>,
    min: usize,
    reason: &'static str,
) -> Result<(), StatsigError> {
    if value.is_some_and(|value| value < min) {
        return Err(invalid_option(field, reason));
    }

    Ok(())
}

fn invalid_option(field: &'static str, reason: &'static str) -> StatsigError {
    StatsigError::InvalidOption { field, reason }
}

impl InitializationOptions {
    fn initialize_url(&self) -> String {
        self.initialize_url.trim_end_matches('/').to_string()
    }

    fn request_attempts(&self) -> usize {
        clamp_initialization_request_attempts(self.request_attempts)
    }
}

impl InitializeHashAlgorithm {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Djb2 => "djb2",
            Self::None => "none",
        }
    }
}

impl EventLoggingOptions {
    fn log_event_url(&self) -> String {
        self.log_event_url.trim_end_matches('/').to_string()
    }

    fn max_in_flight_requests(&self) -> usize {
        clamp_background_max_in_flight_requests(self.max_in_flight_requests)
    }
}

impl SdkExceptionOptions {
    fn sdk_exception_url(&self) -> String {
        self.sdk_exception_url.trim_end_matches('/').to_string()
    }
}

fn clamp_background_max_in_flight_requests(count: usize) -> usize {
    count.clamp(
        MIN_BACKGROUND_MAX_IN_FLIGHT_REQUESTS,
        MAX_BACKGROUND_MAX_IN_FLIGHT_REQUESTS,
    )
}

fn clamp_initialization_request_attempts(count: usize) -> usize {
    count.clamp(
        MIN_INITIALIZATION_REQUEST_ATTEMPTS,
        MAX_INITIALIZATION_REQUEST_ATTEMPTS,
    )
}

#[cfg(test)]
#[path = "__tests__/options_tests.rs"]
mod options_tests;
