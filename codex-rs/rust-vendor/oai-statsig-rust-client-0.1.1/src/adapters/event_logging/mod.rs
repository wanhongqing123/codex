use std::fmt::Debug;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::error::StatsigError;
use crate::internal::error_observer::impl_sdk_err_bindings;
use crate::{StatsigEvent, StatsigOptions};

mod adapter;
mod event_logging_payload;
mod file_event_logging_sink;
mod http_event_logging_adapter;

pub use adapter::EventLoggingAdapter;
pub use file_event_logging_sink::{
    FileEventLogDisposition, FileEventLogEntry, FileEventLogProcessSummary, FileEventLoggingSink,
};
pub use http_event_logging_adapter::{FileEventBacklogStore, HttpEventDeliverySink};

/// Returns the Statsig-provided default event logging adapter.
pub(crate) fn statsig_provided_default() -> EventLoggingAdapter {
    EventLoggingAdapter::default()
}

/// Boxed future returned by an event backlog source.
pub type EventBacklogSourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Boxed future returned by an event delivery sink.
pub type EventDeliverySinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Boxed future returned by an event backlog sink.
pub type EventBacklogSinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Identifies the event logging adapter implementation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum EventLoggingAdapterKind {
    /// Caller-composed adapter made from backlog sources, delivery sinks, and backlog sinks.
    #[default]
    Adapter,
    /// No-op adapter that drops drained, delivered, and stored events.
    Noop,
    /// Cluster leader adapter that drains follower event spool files before delivery.
    ClusterLeader,
    /// Cluster follower adapter that writes event batches to a shared disk spool.
    ClusterFollower,
    /// Statsig-provided adapter that writes delivered batches to files.
    File,
    /// Caller-provided named adapter.
    Custom(&'static str),
}

/// Delivery helper passed to event backlog sources.
///
/// Backlog sources use this helper to deliver recovered events through the
/// adapter's configured delivery sinks.
#[derive(Clone, Copy, Debug)]
pub struct EventBacklogDelivery<'a> {
    adapter: &'a EventLoggingAdapter,
}

impl<'a> EventBacklogDelivery<'a> {
    /// Delivers recovered backlog events through the adapter delivery stage.
    pub async fn deliver_batch(
        &self,
        request: EventDeliveryRequest<'_>,
    ) -> Result<(), StatsigError> {
        self.adapter.deliver_batch(request).await
    }

    pub(crate) fn new(adapter: &'a EventLoggingAdapter) -> Self {
        Self { adapter }
    }
}

/// Source for event backlog that should be drained before normal queued events.
pub trait EventBacklogSource: Debug + Send + Sync + 'static {
    /// Drains retained events and delivers them through the provided delivery helper.
    fn drain_backlog<'a>(
        &'a self,
        request: EventBacklogDrainRequest<'a>,
        delivery: EventBacklogDelivery<'a>,
    ) -> EventBacklogSourceFuture<'a>;
}

/// Sink for delivering one prepared batch of events.
pub trait EventDeliverySink: Debug + Send + Sync + 'static {
    /// Delivers one prepared batch of events.
    ///
    /// Returning `Ok(())` completes the delivery stage. Returning an error lets
    /// the adapter continue to the next delivery sink, if configured.
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a>;
}

/// Sink for storing events that shutdown could not deliver synchronously.
pub trait EventBacklogSink: Debug + Send + Sync + 'static {
    /// Stores a batch that shutdown could not deliver synchronously.
    fn store_undelivered_batch<'a>(
        &'a self,
        request: EventBacklogWriteRequest<'a>,
    ) -> EventBacklogSinkFuture<'a>;
}

/// Event backlog drain request metadata.
#[derive(Clone, Copy, Debug)]
pub struct EventBacklogDrainRequest<'a> {
    /// SDK key associated with the client requesting backlog drain.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance draining the backlog.
    pub session_id: &'a str,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    pub options: &'a Arc<StatsigOptions>,
}

impl_sdk_err_bindings!(
    EventBacklogDrainRequest<'_>,
    sdk_key_ref = sdk_key,
    session_id_ref = session_id,
    options_ref = options
);

/// Prepared event batch and delivery metadata passed to a delivery sink.
#[derive(Clone, Copy, Debug)]
pub struct EventDeliveryRequest<'a> {
    /// SDK key associated with the client that queued the events.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance creating this delivery request.
    pub session_id: &'a str,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Serialized events included in this flush attempt.
    pub events: &'a [StatsigEvent],
    /// Client options used to configure this request.
    ///
    /// Defaults include the production event logging endpoint, a 10 second
    /// network timeout, 16 MiB request and response body byte limits, disabled
    /// compression, and network traffic enabled.
    pub options: &'a Arc<StatsigOptions>,
    /// Flush type metadata, such as `manual`, `scheduled:max_time`,
    /// `scheduled:full_batch`, `limit`, `shutdown`, or `backlog`.
    pub flush_type: &'static str,
    /// Flush interval metadata included with the request.
    ///
    /// Background flushes use the current interval after backoff/recovery.
    /// Backlog, shutdown, and other non-scheduled sources may use `Duration::ZERO`.
    pub flushing_interval: Duration,
    /// Number of previous failed attempts for this batch.
    pub retry_count: usize,
}

impl_sdk_err_bindings!(
    EventDeliveryRequest<'_>,
    sdk_key_ref = sdk_key,
    session_id_ref = session_id,
    options_ref = options
);

/// Prepared event batch and metadata passed to a backlog sink.
#[derive(Clone, Copy, Debug)]
pub struct EventBacklogWriteRequest<'a> {
    /// SDK key associated with the client that queued the events.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance storing this backlog batch.
    pub session_id: &'a str,
    /// Resolved StableID associated with this client session.
    pub stable_id: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Serialized events included in this storage attempt.
    pub events: &'a [StatsigEvent],
    /// Client options used to configure this request.
    pub options: &'a Arc<StatsigOptions>,
    /// Flush type metadata, such as `shutdown:store` or another source-specific value.
    pub flush_type: &'static str,
    /// Flush interval metadata included with the stored batch.
    ///
    /// Shutdown storage and other non-scheduled sources may use `Duration::ZERO`.
    pub flushing_interval: Duration,
    /// Number of previous failed attempts for this batch.
    pub retry_count: usize,
}

impl_sdk_err_bindings!(
    EventBacklogWriteRequest<'_>,
    sdk_key_ref = sdk_key,
    session_id_ref = session_id,
    options_ref = options
);

#[cfg(test)]
mod __tests__;
