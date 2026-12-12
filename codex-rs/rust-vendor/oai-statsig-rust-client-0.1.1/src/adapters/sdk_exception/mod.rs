use std::fmt::Debug;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use serde_json::Value;

use crate::StatsigOptions;
use crate::error::StatsigError;

mod adapter;
mod http_sdk_exception_adapter;

pub use adapter::SdkExceptionAdapter;
pub use http_sdk_exception_adapter::{FileSdkExceptionBacklogStore, HttpSdkExceptionDeliverySink};

/// Returns the Statsig-provided default SDK exception adapter.
pub(crate) fn statsig_provided_default() -> SdkExceptionAdapter {
    SdkExceptionAdapter::default()
}

/// Boxed future returned by an SDK exception backlog source.
pub type SdkExceptionBacklogSourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Boxed future returned by an SDK exception delivery sink.
pub type SdkExceptionDeliverySinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Boxed future returned by an SDK exception backlog sink.
pub type SdkExceptionBacklogSinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), StatsigError>> + Send + 'a>>;

/// Identifies the SDK exception adapter implementation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SdkExceptionAdapterKind {
    /// Caller-composed adapter made from backlog sources, delivery sinks, and backlog sinks.
    #[default]
    Adapter,
    /// No-op adapter that drops drained, delivered, and stored SDK exception reports.
    Noop,
    /// Cluster leader adapter that drains follower report files before delivery.
    ClusterLeader,
    /// Cluster follower adapter that writes reports to a shared disk backlog.
    ClusterFollower,
    /// Statsig-provided adapter that stores reports to files.
    File,
    /// Caller-provided named adapter.
    Custom(&'static str),
}

/// Delivery helper passed to SDK exception backlog sources.
///
/// Backlog sources use this helper to deliver recovered reports through the
/// adapter's configured delivery sinks.
#[derive(Clone, Copy, Debug)]
pub struct SdkExceptionBacklogDelivery<'a> {
    adapter: &'a SdkExceptionAdapter,
}

impl<'a> SdkExceptionBacklogDelivery<'a> {
    /// Delivers a recovered SDK exception report through the adapter delivery stage.
    pub async fn deliver_report(
        &self,
        request: SdkExceptionReportRequest<'_>,
    ) -> Result<(), StatsigError> {
        self.adapter.deliver_report(request).await
    }

    pub(crate) fn new(adapter: &'a SdkExceptionAdapter) -> Self {
        Self { adapter }
    }
}

/// Source for SDK exception backlog that should be drained before current reports are delivered.
pub trait SdkExceptionBacklogSource: Debug + Send + Sync + 'static {
    /// Drains retained reports and delivers them through the provided delivery helper.
    fn drain_backlog<'a>(
        &'a self,
        request: SdkExceptionBacklogDrainRequest<'a>,
        delivery: SdkExceptionBacklogDelivery<'a>,
    ) -> SdkExceptionBacklogSourceFuture<'a>;
}

/// Sink for delivering one SDK exception report.
pub trait SdkExceptionDeliverySink: Debug + Send + Sync + 'static {
    /// Delivers one SDK exception report.
    ///
    /// Returning `Ok(())` completes the delivery stage. Returning an error lets
    /// the adapter continue to the next delivery sink, if configured.
    fn deliver_report<'a>(
        &'a self,
        request: SdkExceptionReportRequest<'a>,
    ) -> SdkExceptionDeliverySinkFuture<'a>;
}

/// Sink for storing SDK exception reports that could not be delivered.
pub trait SdkExceptionBacklogSink: Debug + Send + Sync + 'static {
    /// Stores an SDK exception report for later delivery.
    fn store_undelivered_report<'a>(
        &'a self,
        request: SdkExceptionReportRequest<'a>,
    ) -> SdkExceptionBacklogSinkFuture<'a>;
}

/// SDK exception backlog drain request metadata.
#[derive(Clone, Copy, Debug)]
pub struct SdkExceptionBacklogDrainRequest<'a> {
    /// SDK key associated with the client requesting backlog drain.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance draining the backlog.
    pub session_id: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    pub options: &'a StatsigOptions,
}

/// Prepared SDK exception report and delivery metadata.
#[derive(Clone, Copy, Debug)]
pub struct SdkExceptionReportRequest<'a> {
    /// SDK key associated with the client that observed the exception.
    pub sdk_key: &'a str,
    /// UUID v4 assigned to the client instance that observed the exception.
    pub session_id: &'a str,
    /// Optional cache root directory adapters may use for disk IO.
    pub cache_root: Option<&'a Path>,
    /// Client options used to configure this request.
    ///
    /// Defaults include the production SDK exception endpoint, a 10 second
    /// network timeout, 16 MiB request and response body byte limits, network
    /// traffic enabled, and SDK exception backlog storage enabled.
    pub options: &'a StatsigOptions,
    /// Callsite target that observed the exception.
    pub tag: &'a str,
    /// Exception class or Statsig error name.
    pub exception: &'a str,
    /// Dedupe key used by Statsig's SDK exception service.
    pub dedupe_key: &'a str,
    /// Whether the report should bypass service-side deduplication.
    pub bypass_dedupe: bool,
    /// Structured SDK exception metadata serialized into the `info` field.
    pub info: &'a Value,
    /// Additional SDK exception metadata serialized into the `extra` field.
    pub extra: &'a Value,
}
