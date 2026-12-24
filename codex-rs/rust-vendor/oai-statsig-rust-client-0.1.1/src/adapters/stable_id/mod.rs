use std::fmt::Debug;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::internal::disk_cache::AdapterCacheDirectory;
use crate::internal::hashing::djb2;
use crate::{StatsigError, StatsigOptions};

const STABLE_ID_CACHE_NAMESPACE: &str = "metadata";
const STABLE_ID_CACHE_KEY_PREFIX: &str = "stable_id";

/// Identifies the StableID adapter implementation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StableIdAdapterKind {
    /// Caller-composed adapter made from StableID sources and sinks.
    #[default]
    Adapter,
    /// No-op adapter that never loads or persists StableID metadata.
    Noop,
    /// Caller-provided named adapter.
    Custom(&'static str),
}

/// Ordered StableID persistence adapter made from sources and sinks.
///
/// Sources are queried when the client needs a StableID and no in-memory value
/// has been resolved yet. Sinks receive generated IDs and user-provided
/// `customIDs.stableID` overrides so persistence stays sticky across client
/// instances.
#[derive(Clone, Debug)]
pub struct StableIdAdapter {
    kind: StableIdAdapterKind,
    sources: Vec<Arc<dyn StableIdSource>>,
    sinks: Vec<Arc<dyn StableIdSink>>,
}

/// StableID persistence source.
pub trait StableIdSource: Debug + Send + Sync + 'static {
    /// Loads a previously persisted StableID for the SDK key.
    ///
    /// Returning `Ok(None)` lets the adapter continue to the next source.
    fn load_stable_id(
        &self,
        request: StableIdReadRequest<'_>,
    ) -> Result<Option<Arc<str>>, StatsigError>;
}

/// StableID persistence sink.
pub trait StableIdSink: Debug + Send + Sync + 'static {
    /// Persists a StableID for the SDK key.
    fn write_stable_id(&self, request: StableIdWriteRequest<'_>) -> Result<(), StatsigError>;
}

/// StableID read metadata passed to a source.
#[derive(Clone, Copy, Debug)]
pub struct StableIdReadRequest<'a> {
    /// SDK key associated with this client.
    pub sdk_key: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    pub options: &'a StatsigOptions,
}

/// StableID write metadata passed to a sink.
#[derive(Clone, Copy, Debug)]
pub struct StableIdWriteRequest<'a> {
    /// SDK key associated with this client.
    pub sdk_key: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// StableID value to persist.
    pub stable_id: &'a str,
    /// Client options used to configure this request.
    pub options: &'a StatsigOptions,
}

/// Default disk-backed StableID source and sink.
#[derive(Clone, Debug)]
pub struct DiskStableIdStore {
    cache_directory: AdapterCacheDirectory,
}

#[derive(Debug, Deserialize, Serialize)]
struct CachedStableIdEntry {
    #[serde(rename = "stableID")]
    stable_id: String,
}

#[derive(Serialize)]
struct CachedStableIdWriteEntry<'a> {
    #[serde(rename = "stableID")]
    stable_id: &'a str,
}

impl StableIdAdapter {
    /// Creates an empty caller-defined StableID adapter.
    pub fn new() -> Self {
        Self {
            kind: StableIdAdapterKind::Adapter,
            sources: Vec::new(),
            sinks: Vec::new(),
        }
    }

    /// Creates an empty caller-defined StableID adapter with a custom diagnostics name.
    pub fn named(name: &'static str) -> Self {
        Self::new().with_kind(StableIdAdapterKind::Custom(name))
    }

    /// Creates a StableID adapter that never loads or persists StableID metadata.
    pub fn noop() -> Self {
        Self::new().with_kind(StableIdAdapterKind::Noop)
    }

    /// Creates an adapter from explicit StableID sources and sinks.
    pub fn from_parts(
        sources: Vec<Arc<dyn StableIdSource>>,
        sinks: Vec<Arc<dyn StableIdSink>>,
    ) -> Self {
        Self {
            kind: StableIdAdapterKind::Adapter,
            sources,
            sinks,
        }
    }

    /// Returns the adapter kind reported in diagnostics.
    pub fn kind(&self) -> StableIdAdapterKind {
        self.kind
    }

    /// Adds a StableID source to the end of the source stage.
    pub fn with_source(mut self, source: impl StableIdSource) -> Self {
        self.sources.push(Arc::new(source));
        self
    }

    /// Adds a StableID sink to the end of the sink stage.
    pub fn with_sink(mut self, sink: impl StableIdSink) -> Self {
        self.sinks.push(Arc::new(sink));
        self
    }

    /// Loads a persisted StableID by walking configured sources in order.
    pub fn load_stable_id(
        &self,
        request: StableIdReadRequest<'_>,
    ) -> Result<Option<Arc<str>>, StatsigError> {
        if request.options.disable_all_caching {
            return Ok(None);
        }

        let mut first_error = None;

        for source in &self.sources {
            match source.load_stable_id(request) {
                Ok(Some(stable_id)) => return Ok(Some(stable_id)),
                Ok(None) => {}
                Err(error) => {
                    debug!(
                        error = %error,
                        "StableID source failed; trying next source"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(None),
        }
    }

    /// Writes a StableID to every configured sink.
    pub fn write_stable_id(&self, request: StableIdWriteRequest<'_>) -> Result<(), StatsigError> {
        if request.options.disable_all_caching {
            return Ok(());
        }

        let mut first_error = None;

        for sink in &self.sinks {
            if let Err(error) = sink.write_stable_id(request) {
                debug!(
                    error = %error,
                    "StableID sink failed; trying next sink"
                );
                first_error.get_or_insert(error);
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Sets the adapter kind reported in diagnostics.
    pub fn with_kind(mut self, kind: StableIdAdapterKind) -> Self {
        self.kind = kind;
        self
    }

    /// Creates the default StableID adapter using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        let disk = DiskStableIdStore::with_cache_directory(directory);

        Self::new().with_source(disk.clone()).with_sink(disk)
    }
}

impl Default for StableIdAdapter {
    fn default() -> Self {
        let disk = DiskStableIdStore::default();

        Self::new().with_source(disk.clone()).with_sink(disk)
    }
}

impl Default for DiskStableIdStore {
    fn default() -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::request(),
        }
    }
}

impl DiskStableIdStore {
    /// Creates the default StableID store using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::fixed(directory),
        }
    }

    fn load_stable_id_impl(
        &self,
        request: StableIdReadRequest<'_>,
    ) -> Result<Option<Arc<str>>, StatsigError> {
        if request.options.disable_all_caching {
            return Ok(None);
        }

        let cache_key = cache_key(request.sdk_key);
        let cache_store = self.cache_directory.store(request.cache_root);
        let bytes = match cache_store.read(STABLE_ID_CACHE_NAMESPACE, cache_key.as_ref()) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Ok(None),
            Err(error) => return Err(error),
        };

        match serde_json::from_slice::<CachedStableIdEntry>(&bytes) {
            Ok(entry) => Ok(Some(Arc::from(entry.stable_id))),
            Err(error) => {
                tracing::debug!("clearing malformed Statsig StableID cache entry before read");
                if let Err(error) =
                    cache_store.delete(STABLE_ID_CACHE_NAMESPACE, cache_key.as_ref())
                {
                    tracing::debug!(
                        statsig_error = %error,
                        "failed to clear malformed Statsig StableID cache entry"
                    );
                }
                Err(StatsigError::from(error))
            }
        }
    }

    fn write_stable_id_impl(&self, request: StableIdWriteRequest<'_>) -> Result<(), StatsigError> {
        if request.options.disable_all_caching {
            return Ok(());
        }

        let cache_key = cache_key(request.sdk_key);
        let cache_store = self.cache_directory.store(request.cache_root);
        let bytes = serde_json::to_vec(&CachedStableIdWriteEntry {
            stable_id: request.stable_id,
        })?;

        cache_store.write_atomic(STABLE_ID_CACHE_NAMESPACE, cache_key.as_ref(), &bytes)?;
        debug!("persisted Statsig StableID");
        Ok(())
    }
}

impl StableIdSource for DiskStableIdStore {
    fn load_stable_id(
        &self,
        request: StableIdReadRequest<'_>,
    ) -> Result<Option<Arc<str>>, StatsigError> {
        self.load_stable_id_impl(request)
    }
}

impl StableIdSink for DiskStableIdStore {
    fn write_stable_id(&self, request: StableIdWriteRequest<'_>) -> Result<(), StatsigError> {
        self.write_stable_id_impl(request)
    }
}

pub(crate) fn statsig_provided_default() -> StableIdAdapter {
    StableIdAdapter::default()
}

fn cache_key(sdk_key: &str) -> String {
    format!("{STABLE_ID_CACHE_KEY_PREFIX}:{}", djb2(sdk_key))
}
