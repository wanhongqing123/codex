use std::fmt::Debug;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::{Map, Value};

use crate::StatsigOptions;
use crate::evaluations::source_info::EvaluationsSource;
use crate::internal::error_observer::impl_sdk_err_bindings;
use crate::{StatsigError, StatsigUser};

#[cfg(test)]
mod __tests__;
mod adapter;
mod http_evaluations_adapter;

pub use adapter::EvaluationsAdapter;
pub use http_evaluations_adapter::{DiskEvaluationsStore, HttpEvaluationsSource};

/// Returns the Statsig-provided default evaluations adapter.
pub(crate) fn statsig_provided_default() -> EvaluationsAdapter {
    EvaluationsAdapter::default()
}

/// Boxed future returned by a fresh evaluations source.
pub type FreshEvaluationsSourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<FreshEvaluationsData>, StatsigError>> + Send + 'a>>;

/// Boxed future returned by an evaluations cache sink.
pub type EvaluationsCacheSinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Identifies the evaluations adapter implementation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum EvaluationsAdapterKind {
    /// Caller-composed adapter made from cache sources, fresh sources, and cache sinks.
    #[default]
    Adapter,
    /// Cluster leader adapter that writes shared evaluation data for followers.
    ClusterLeader,
    /// Cluster follower adapter that reads leader-written evaluations from disk.
    ClusterFollower,
    /// Caller-provided named adapter.
    Custom(&'static str),
}

/// Cached initialize response data loaded before fresh values are fetched.
#[derive(Clone, Debug)]
pub struct CachedEvaluationsData {
    /// Raw initialize response bytes.
    pub raw_evaluations: Bytes,
    /// Source label that should be reflected in evaluation details.
    pub source: EvaluationsDataSource,
    /// StableID associated with this cache entry, when stored.
    pub stable_id: Option<String>,
    /// Evaluation-identity hash associated with this cache entry, when stored.
    pub evaluation_identity_hash: Option<String>,
}

/// Fresh initialize response data loaded by an evaluations adapter.
#[derive(Clone, Debug)]
pub struct FreshEvaluationsData {
    /// Raw initialize response bytes.
    pub raw_evaluations: Bytes,
    /// Source label that should be reflected in evaluation details.
    pub source: EvaluationsDataSource,
    /// HTTP status code returned by the fresh evaluations source, when available.
    pub status_code: Option<u16>,
    /// Statsig response region returned by the fresh evaluations source, when available.
    pub sdk_region: Option<String>,
}

/// Identifies where evaluations adapter data came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvaluationsDataSource {
    /// Values came from a fresh network response.
    Network,
    /// Values came from a cache owned by the configured adapter.
    Cache,
    /// Values came from a cluster leader's shared evaluation data.
    ClusterLeader,
    /// Values came from a caller-defined source.
    Custom(&'static str),
}

impl CachedEvaluationsData {
    /// Creates cached evaluations data with the provided source label.
    pub fn new(raw_evaluations: Bytes, source: EvaluationsDataSource) -> Self {
        Self {
            raw_evaluations,
            source,
            stable_id: None,
            evaluation_identity_hash: None,
        }
    }

    /// Creates cached evaluations data with the default cache source label.
    pub fn cache(raw_evaluations: Bytes) -> Self {
        Self::new(raw_evaluations, EvaluationsDataSource::Cache)
    }

    /// Adds the StableID associated with this cached evaluations data.
    pub fn with_stable_id(mut self, stable_id: impl Into<String>) -> Self {
        self.stable_id = Some(stable_id.into());
        self
    }

    /// Adds the evaluation-identity hash associated with this cached evaluations data.
    pub fn with_evaluation_identity_hash(mut self, hash: impl Into<String>) -> Self {
        self.evaluation_identity_hash = Some(hash.into());
        self
    }
}

impl FreshEvaluationsData {
    /// Creates fresh evaluations data with the provided source label.
    pub fn new(raw_evaluations: Bytes, source: EvaluationsDataSource) -> Self {
        Self {
            raw_evaluations,
            source,
            status_code: None,
            sdk_region: None,
        }
    }

    /// Creates fresh evaluations data for network-loaded values.
    pub fn network(raw_evaluations: Bytes) -> Self {
        Self::new(raw_evaluations, EvaluationsDataSource::Network)
    }

    /// Creates fresh evaluations data for cluster-leader-loaded values.
    pub fn cluster_leader(raw_evaluations: Bytes) -> Self {
        Self::new(raw_evaluations, EvaluationsDataSource::ClusterLeader)
    }

    /// Adds the HTTP status code returned with this fresh evaluations data.
    pub fn with_status_code(mut self, status_code: u16) -> Self {
        self.status_code = Some(status_code);
        self
    }

    /// Adds the Statsig response region returned with this fresh evaluations data.
    pub fn with_sdk_region(mut self, sdk_region: impl Into<String>) -> Self {
        self.sdk_region = Some(sdk_region.into());
        self
    }
}

impl From<Bytes> for FreshEvaluationsData {
    fn from(raw_evaluations: Bytes) -> Self {
        Self::network(raw_evaluations)
    }
}

impl From<Bytes> for CachedEvaluationsData {
    fn from(raw_evaluations: Bytes) -> Self {
        Self::cache(raw_evaluations)
    }
}

impl EvaluationsDataSource {
    /// Creates a caller-defined evaluations data source.
    pub fn custom(source: &'static str) -> Self {
        Self::Custom(source)
    }

    pub(crate) fn cache_origin(self) -> &'static str {
        match self {
            Self::Network => "Network",
            Self::Cache => "Cache",
            Self::ClusterLeader => "ClusterLeader",
            Self::Custom(source) => source,
        }
    }

    pub(crate) fn into_evaluations_source(self) -> EvaluationsSource {
        match self {
            Self::Network => EvaluationsSource::Network,
            Self::Cache => EvaluationsSource::Cache,
            Self::ClusterLeader => EvaluationsSource::ClusterLeader,
            Self::Custom(source) => EvaluationsSource::custom(source),
        }
    }
}

/// Cache evaluations lookup metadata passed to an evaluations adapter.
#[derive(Clone, Copy, Debug)]
pub struct EvaluationsCacheRequest<'a> {
    /// SDK key associated with the client requesting evaluations.
    pub sdk_key: &'a str,
    /// User identity used for evaluation.
    pub user: &'a StatsigUser,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Cache key generated by SDK core for this SDK key and user.
    pub cache_key: Option<&'a str>,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    pub options: &'a StatsigOptions,
}

/// Initialize request metadata passed to an evaluations adapter.
#[derive(Clone, Copy, Debug)]
pub struct FreshEvaluationsRequest<'a> {
    /// SDK key associated with the client requesting evaluations.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance that created this request.
    pub session_id: &'a str,
    /// User identity used for evaluation.
    ///
    /// Analytics-only metadata is not used for evaluation and should not be sent
    /// when a source serializes an initialize/fetch request.
    pub user: &'a StatsigUser,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Cache key generated by SDK core for this SDK key and user.
    pub cache_key: Option<&'a str>,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    ///
    /// Defaults include the production initialize endpoint, a 10 second
    /// network timeout, 16 MiB request and response body byte limits, and
    /// network traffic enabled.
    pub options: &'a Arc<StatsigOptions>,
    /// Metadata from the current evaluations payload that can be used to request a
    /// not-modified initialize response.
    pub previous_evaluations: Option<PreviousEvaluationsSource<'a>>,
}

impl_sdk_err_bindings!(
    FreshEvaluationsRequest<'_>,
    sdk_key_ref = sdk_key,
    session_id_ref = session_id,
    options_ref = options
);

/// Fresh evaluations metadata passed to evaluations cache sinks.
#[derive(Clone, Copy, Debug)]
pub struct EvaluationsCacheWriteRequest<'a> {
    /// SDK key associated with the client requesting evaluations.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance that created this write.
    pub session_id: &'a str,
    /// User identity used for evaluation.
    pub user: &'a StatsigUser,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Exact evaluation-identity hash for the user associated with this write.
    pub evaluation_identity_hash: Option<&'a str>,
    /// Cache key generated by SDK core for this SDK key and user.
    pub cache_key: Option<&'a str>,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this write.
    pub options: &'a Arc<StatsigOptions>,
    /// Fresh evaluations data that should be written.
    pub fresh_data: &'a FreshEvaluationsData,
}

impl_sdk_err_bindings!(
    EvaluationsCacheWriteRequest<'_>,
    sdk_key_ref = sdk_key,
    session_id_ref = session_id,
    options_ref = options
);

/// Source for cached evaluations that can be applied before fresh values finish loading.
pub trait EvaluationsCacheSource: Debug + Send + Sync + 'static {
    /// Loads cached serialized initialize response bytes for a user synchronously.
    fn load_cached_evaluations<'a>(
        &'a self,
        request: EvaluationsCacheRequest<'a>,
    ) -> Result<Option<CachedEvaluationsData>, StatsigError>;
}

/// Source for fresh evaluations that can complete an initialize or update.
pub trait FreshEvaluationsSource: Debug + Send + Sync + 'static {
    /// Loads fresh serialized initialize response bytes for a user.
    ///
    /// Returning `Ok(None)` lets the adapter continue to the next fresh source.
    fn load_fresh_evaluations<'a>(
        &'a self,
        request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a>;
}

/// Sink for persisting cacheable fresh evaluations after they have been parsed.
pub trait EvaluationsCacheSink: Debug + Send + Sync + 'static {
    /// Writes a cacheable fresh initialize response to this sink.
    fn write_cache_evaluations<'a>(
        &'a self,
        request: EvaluationsCacheWriteRequest<'a>,
    ) -> EvaluationsCacheSinkFuture<'a>;
}

/// Previously loaded evaluations metadata that can be echoed back on the next initialize request.
#[derive(Clone, Copy, Debug)]
pub struct PreviousEvaluationsSource<'a> {
    /// Server time attached to the previous initialize response.
    pub since_time: u64,
    /// Full checksum attached to the previous initialize response.
    pub full_checksum: Option<&'a str>,
    /// Derived fields attached to the previous initialize response.
    pub previous_derived_fields: Option<&'a Map<String, Value>>,
    /// Whether this metadata came from the exact same evaluation identity.
    pub is_valid_for_not_modified: bool,
}
