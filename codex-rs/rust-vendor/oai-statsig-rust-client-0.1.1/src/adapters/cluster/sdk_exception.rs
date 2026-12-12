use std::path::PathBuf;

use crate::adapters::{
    FileSdkExceptionBacklogStore, HttpSdkExceptionDeliverySink, SdkExceptionAdapter,
    SdkExceptionAdapterKind,
};
use crate::internal::disk_cache::DiskCacheStore;

/// Factory for cluster leader SDK exception adapters.
///
/// Leader adapters drain follower SDK exception backlog files before delivering
/// through the configured delivery sinks. Reports that still cannot be delivered
/// are written back to the shared backlog directory.
#[derive(Clone, Debug)]
pub struct ClusterLeaderSdkExceptionAdapter;

/// Factory for cluster follower SDK exception adapters.
///
/// Follower adapters do not perform network I/O. SDK exception reports are
/// written to the shared backlog directory for a leader process to drain later.
#[derive(Clone, Debug)]
pub struct ClusterFollowerSdkExceptionAdapter;

impl ClusterLeaderSdkExceptionAdapter {
    /// Creates a cluster leader SDK exception adapter using the default cache directory.
    pub fn default_adapter() -> SdkExceptionAdapter {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }

    /// Creates a cluster leader SDK exception adapter using the shared cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> SdkExceptionAdapter {
        let backlog = FileSdkExceptionBacklogStore::with_cache_directory(directory);

        SdkExceptionAdapter::new()
            .with_kind(SdkExceptionAdapterKind::ClusterLeader)
            .with_backlog_source(backlog.clone())
            .with_delivery_sink(HttpSdkExceptionDeliverySink)
            .with_backlog_sink(backlog)
    }

    /// Creates a cluster leader SDK exception adapter around a caller-provided adapter.
    pub fn from_adapter(
        adapter: SdkExceptionAdapter,
        directory: impl Into<PathBuf>,
    ) -> SdkExceptionAdapter {
        let backlog = FileSdkExceptionBacklogStore::with_cache_directory(directory);

        adapter
            .with_kind(SdkExceptionAdapterKind::ClusterLeader)
            .with_backlog_source_first(backlog.clone())
            .with_backlog_sink(backlog)
    }
}

impl ClusterFollowerSdkExceptionAdapter {
    /// Creates a cluster follower SDK exception adapter using the default cache directory.
    pub fn default_adapter() -> SdkExceptionAdapter {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }

    /// Creates a cluster follower SDK exception adapter using the shared cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> SdkExceptionAdapter {
        let backlog = FileSdkExceptionBacklogStore::with_cache_directory(directory);

        SdkExceptionAdapter::new()
            .with_kind(SdkExceptionAdapterKind::ClusterFollower)
            .with_backlog_sink(backlog)
    }
}
