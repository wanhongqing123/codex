use std::path::PathBuf;

use tracing::debug;

use crate::adapters::{
    EvaluationsAdapter, EvaluationsAdapterKind, FreshEvaluationsData, FreshEvaluationsRequest,
    FreshEvaluationsSource, FreshEvaluationsSourceFuture,
};
use crate::error::StatsigError;
use crate::internal::cache::read_user_cache_entry;
use crate::internal::disk_cache::DiskCacheStore;

/// Factory for cluster leader evaluations adapters.
///
/// Use this with a default evaluations adapter rooted at the shared cluster
/// cache directory. The inner default adapter fetches values over HTTP and
/// writes the normal user evaluations cache that followers read.
#[derive(Clone, Debug)]
pub struct ClusterLeaderEvaluationsAdapter;

/// Factory for cluster follower evaluations adapters.
///
/// This adapter never fetches evaluations over the network. Its fresh stage
/// reads the normal default evaluations cache entry for the SDK key and user. A
/// missing entry is treated as an error because it means no leader has produced
/// values for that user.
#[derive(Clone, Debug)]
pub struct ClusterFollowerEvaluationsAdapter;

#[derive(Clone, Debug)]
struct LeaderDiskFreshEvaluationsSource {
    cache_store: DiskCacheStore,
}

impl ClusterLeaderEvaluationsAdapter {
    /// Creates a cluster leader evaluations adapter around the provided inner adapter.
    pub fn from_inner(inner: EvaluationsAdapter) -> EvaluationsAdapter {
        inner.with_kind(EvaluationsAdapterKind::ClusterLeader)
    }

    /// Creates a cluster leader evaluations adapter using the default adapter and cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> EvaluationsAdapter {
        Self::from_inner(EvaluationsAdapter::with_cache_directory(directory))
    }

    /// Creates a cluster leader evaluations adapter using the default cache directory.
    pub fn default_adapter() -> EvaluationsAdapter {
        Self::from_inner(EvaluationsAdapter::default())
    }
}

impl ClusterFollowerEvaluationsAdapter {
    /// Creates a cluster follower evaluations adapter using the shared cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> EvaluationsAdapter {
        let fresh_source = LeaderDiskFreshEvaluationsSource {
            cache_store: DiskCacheStore::new(directory),
        };

        EvaluationsAdapter::new()
            .with_kind(EvaluationsAdapterKind::ClusterFollower)
            .with_fresh_source(fresh_source)
    }

    /// Creates a cluster follower evaluations adapter using the default cache directory.
    pub fn default_adapter() -> EvaluationsAdapter {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }
}

impl LeaderDiskFreshEvaluationsSource {
    fn read_leader_cache(
        &self,
        request: FreshEvaluationsRequest<'_>,
    ) -> Result<FreshEvaluationsData, StatsigError> {
        if request.options.disable_all_caching {
            return Err(StatsigError::Cache(
                "cluster follower evaluation cache is disabled".to_string(),
            ));
        }

        let Some(cache_key) = request.cache_key else {
            return Err(StatsigError::Cache(
                "cluster follower evaluation cache key was not available".to_string(),
            ));
        };

        let entry = match read_user_cache_entry(&self.cache_store, cache_key)? {
            Some(entry) => entry,
            None => {
                return Err(StatsigError::Cache(
                    "cluster follower evaluation cache entry not found".to_string(),
                ));
            }
        };

        if let Some(cached_stable_id) = entry.stable_id()
            && request.stable_id != cached_stable_id
        {
            return Err(StatsigError::Cache(
                "cluster follower evaluation cache StableID mismatch".to_string(),
            ));
        }

        let Some(evaluations) = entry.evaluation_bytes() else {
            return Err(StatsigError::Cache(
                "cluster follower evaluation cache entry did not contain evaluations".to_string(),
            ));
        };

        debug!("loading Statsig cluster follower evaluations from leader cache");
        Ok(FreshEvaluationsData::cluster_leader(evaluations.clone()))
    }
}

impl FreshEvaluationsSource for LeaderDiskFreshEvaluationsSource {
    fn load_fresh_evaluations<'a>(
        &'a self,
        request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a> {
        Box::pin(async move { self.read_leader_cache(request).map(Some) })
    }
}
