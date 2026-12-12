use std::path::PathBuf;
use std::time::Duration;

use tracing::debug;

use super::event_spool::ClusterEventSpool;
use crate::adapters::{
    EventBacklogDelivery, EventBacklogDrainRequest, EventBacklogSink, EventBacklogSinkFuture,
    EventBacklogSource, EventBacklogSourceFuture, EventBacklogWriteRequest, EventDeliveryRequest,
    EventDeliverySink, EventDeliverySinkFuture, EventLoggingAdapter, EventLoggingAdapterKind,
    FileEventBacklogStore, HttpEventDeliverySink,
};
use crate::error::StatsigError;
use crate::internal::disk_cache::DiskCacheStore;
use crate::internal::error_observer::sdk_err;

/// Factory for cluster leader event logging adapters.
///
/// Leader adapters drain follower spool files before local backlog files and
/// then deliver batches through the configured fresh delivery sinks. Shutdown
/// failures are written back to the shared cluster spool.
#[derive(Clone, Debug)]
pub struct ClusterLeaderEventLoggingAdapter;

/// Factory for cluster follower event logging adapters.
///
/// Follower adapters do not perform network I/O. Delivery attempts and
/// shutdown storage both write event batches to the shared cluster spool for a
/// leader process to drain later.
#[derive(Clone, Debug)]
pub struct ClusterFollowerEventLoggingAdapter;

#[derive(Clone, Debug)]
struct ClusterEventSpoolStore {
    spool: ClusterEventSpool,
}

impl ClusterLeaderEventLoggingAdapter {
    /// Creates a cluster leader event logging adapter using the default cache directory.
    pub fn default_adapter() -> EventLoggingAdapter {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }

    /// Creates a cluster leader event logging adapter using the shared cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> EventLoggingAdapter {
        let directory = directory.into();
        let spool = ClusterEventSpoolStore::with_cache_directory(directory.clone());
        let file_backlog = FileEventBacklogStore::with_cache_directory(directory);

        EventLoggingAdapter::new()
            .with_kind(EventLoggingAdapterKind::ClusterLeader)
            .with_backlog_source(spool.clone())
            .with_backlog_source(file_backlog)
            .with_delivery_sink(HttpEventDeliverySink)
            .with_backlog_sink(spool)
    }

    /// Creates a cluster leader event logging adapter around a caller-provided adapter.
    pub fn from_adapter(
        adapter: EventLoggingAdapter,
        directory: impl Into<PathBuf>,
    ) -> EventLoggingAdapter {
        let spool = ClusterEventSpoolStore::with_cache_directory(directory);

        adapter
            .with_kind(EventLoggingAdapterKind::ClusterLeader)
            .with_backlog_source_first(spool.clone())
            .with_backlog_sink(spool)
    }
}

impl ClusterFollowerEventLoggingAdapter {
    /// Creates a cluster follower event logging adapter using the default cache directory.
    pub fn default_adapter() -> EventLoggingAdapter {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }

    /// Creates a cluster follower event logging adapter using the shared cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> EventLoggingAdapter {
        let spool = ClusterEventSpoolStore::with_cache_directory(directory);

        EventLoggingAdapter::new()
            .with_kind(EventLoggingAdapterKind::ClusterFollower)
            .with_delivery_sink(spool.clone())
            .with_backlog_sink(spool)
    }
}

impl ClusterEventSpoolStore {
    fn with_cache_directory(directory: impl Into<PathBuf>) -> Self {
        Self {
            spool: ClusterEventSpool::new(directory),
        }
    }

    async fn drain_backlog_impl(
        &self,
        request: EventBacklogDrainRequest<'_>,
        delivery: EventBacklogDelivery<'_>,
    ) -> Result<(), StatsigError> {
        if request.options.disable_all_caching {
            return Ok(());
        }

        self.spool.recover_claimed_batches(request.options)?;
        loop {
            let claimed_batches = self.spool.claim_pending_batches(request.options)?;
            if claimed_batches.is_empty() {
                break;
            }

            for claimed in claimed_batches {
                let event_count = claimed.entry.events.len();
                let delivery_request = EventDeliveryRequest {
                    sdk_key: &claimed.entry.sdk_key,
                    session_id: request.session_id,
                    stable_id: claimed.entry.stable_id.as_str(),
                    cache_root: request.cache_root,
                    events: &claimed.entry.events,
                    options: request.options,
                    flush_type: "cluster_spool",
                    flushing_interval: Duration::ZERO,
                    retry_count: 0,
                };

                if let Err(error) = delivery.deliver_batch(delivery_request).await {
                    if let Err(requeue_error) = claimed.requeue(request.options) {
                        sdk_err!(
                            bind = request,
                            statsig_error = requeue_error;
                            "failed to requeue Statsig cluster event spool batch"
                        );
                    }
                    return Err(error);
                }

                claimed.delete()?;
                debug!(event_count, "drained Statsig cluster event spool batch");
            }
        }

        Ok(())
    }
}

impl EventBacklogSource for ClusterEventSpoolStore {
    fn drain_backlog<'a>(
        &'a self,
        request: EventBacklogDrainRequest<'a>,
        delivery: EventBacklogDelivery<'a>,
    ) -> EventBacklogSourceFuture<'a> {
        Box::pin(async move { self.drain_backlog_impl(request, delivery).await })
    }
}

impl EventDeliverySink for ClusterEventSpoolStore {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move { self.spool.write_batch(request) })
    }
}

impl EventBacklogSink for ClusterEventSpoolStore {
    fn store_undelivered_batch<'a>(
        &'a self,
        request: EventBacklogWriteRequest<'a>,
    ) -> EventBacklogSinkFuture<'a> {
        Box::pin(async move { self.spool.write_backlog_batch(request) })
    }
}
