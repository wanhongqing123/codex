use std::sync::Arc;

use tracing::debug;

use crate::StatsigError;

use super::{
    SdkExceptionAdapterKind, SdkExceptionBacklogDelivery, SdkExceptionBacklogDrainRequest,
    SdkExceptionBacklogSink, SdkExceptionBacklogSource, SdkExceptionDeliverySink,
    SdkExceptionReportRequest,
};

/// Ordered SDK exception adapter made from backlog sources, delivery sinks, and backlog sinks.
///
/// Backlog sources drain retained reports before the current report is sent.
/// Delivery sinks send reports to an authoritative destination. Backlog sinks
/// persist reports that could not be delivered immediately.
#[derive(Clone, Debug)]
pub struct SdkExceptionAdapter {
    kind: SdkExceptionAdapterKind,
    backlog_sources: Vec<Arc<dyn SdkExceptionBacklogSource>>,
    delivery_sinks: Vec<Arc<dyn SdkExceptionDeliverySink>>,
    backlog_sinks: Vec<Arc<dyn SdkExceptionBacklogSink>>,
}

impl SdkExceptionAdapter {
    /// Creates an empty caller-defined SDK exception adapter.
    pub fn new() -> Self {
        Self {
            kind: SdkExceptionAdapterKind::Adapter,
            backlog_sources: Vec::new(),
            delivery_sinks: Vec::new(),
            backlog_sinks: Vec::new(),
        }
    }

    /// Creates an empty caller-defined SDK exception adapter with a custom diagnostics name.
    pub fn named(name: &'static str) -> Self {
        Self::new().with_kind(SdkExceptionAdapterKind::Custom(name))
    }

    /// Creates an SDK exception adapter that drops all SDK exception reporting work.
    pub fn noop() -> Self {
        Self::new().with_kind(SdkExceptionAdapterKind::Noop)
    }

    /// Creates an adapter from explicit backlog sources, delivery sinks, and backlog sinks.
    pub fn from_parts(
        backlog_sources: Vec<Arc<dyn SdkExceptionBacklogSource>>,
        delivery_sinks: Vec<Arc<dyn SdkExceptionDeliverySink>>,
        backlog_sinks: Vec<Arc<dyn SdkExceptionBacklogSink>>,
    ) -> Self {
        Self {
            kind: SdkExceptionAdapterKind::Adapter,
            backlog_sources,
            delivery_sinks,
            backlog_sinks,
        }
    }

    /// Returns the adapter kind reported in diagnostics.
    pub fn kind(&self) -> SdkExceptionAdapterKind {
        self.kind
    }

    /// Adds a backlog source to the beginning of the backlog source stage.
    pub fn with_backlog_source_first(mut self, source: impl SdkExceptionBacklogSource) -> Self {
        self.backlog_sources.insert(0, Arc::new(source));
        self
    }

    /// Adds a backlog source to the end of the backlog source stage.
    pub fn with_backlog_source(mut self, source: impl SdkExceptionBacklogSource) -> Self {
        self.backlog_sources.push(Arc::new(source));
        self
    }

    /// Adds a delivery sink to the end of the delivery sink stage.
    pub fn with_delivery_sink(mut self, sink: impl SdkExceptionDeliverySink) -> Self {
        self.delivery_sinks.push(Arc::new(sink));
        self
    }

    /// Adds a backlog sink to the end of the backlog sink stage.
    pub fn with_backlog_sink(mut self, sink: impl SdkExceptionBacklogSink) -> Self {
        self.backlog_sinks.push(Arc::new(sink));
        self
    }

    /// Drains configured backlog sources in order.
    pub async fn drain_backlog(
        &self,
        request: SdkExceptionBacklogDrainRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == SdkExceptionAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging || request.options.disable_all_caching {
            return Ok(());
        }

        let delivery = SdkExceptionBacklogDelivery::new(self);

        for source in &self.backlog_sources {
            source.drain_backlog(request, delivery).await?;
        }

        Ok(())
    }

    /// Delivers one SDK exception report by walking configured delivery sinks in order.
    pub async fn deliver_report(
        &self,
        request: SdkExceptionReportRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == SdkExceptionAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging {
            return Ok(());
        }

        let mut first_error = None;

        for sink in &self.delivery_sinks {
            match sink.deliver_report(request).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    debug!(
                        error = %error,
                        "SDK exception delivery sink failed; trying next sink"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Err(StatsigError::Network(
                "SDK exception adapter has no delivery sinks".to_string(),
            )),
        }
    }

    /// Stores one undelivered SDK exception report in every configured backlog sink.
    pub async fn store_undelivered_report(
        &self,
        request: SdkExceptionReportRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == SdkExceptionAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging {
            return Ok(());
        }

        if request.options.disable_all_caching {
            return Err(StatsigError::Cache(
                "SDK exception backlog is disabled".to_string(),
            ));
        }

        let mut first_error = None;

        for sink in &self.backlog_sinks {
            if let Err(error) = sink.store_undelivered_report(request).await {
                debug!(
                    error = %error,
                    "SDK exception backlog sink failed; trying next sink"
                );
                first_error.get_or_insert(error);
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Drains backlog sources, delivers the current report, and stores it if immediate delivery fails.
    pub async fn report_exception(
        &self,
        request: SdkExceptionReportRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == SdkExceptionAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging {
            return Ok(());
        }

        if request.options.disable_all_caching {
            return self.deliver_report(request).await;
        }

        let drain_result = self
            .drain_backlog(SdkExceptionBacklogDrainRequest {
                sdk_key: request.sdk_key,
                session_id: request.session_id,
                cache_root: request.cache_root,
                options: request.options,
            })
            .await;

        match self.deliver_report(request).await {
            Ok(()) => drain_result,
            Err(delivery_error) if self.backlog_sinks.is_empty() => match drain_result {
                Ok(()) => Err(delivery_error),
                Err(error) => Err(error),
            },
            Err(_) => match self.store_undelivered_report(request).await {
                Ok(()) => drain_result,
                Err(error) => Err(error),
            },
        }
    }

    /// Sets the adapter kind reported in diagnostics.
    pub fn with_kind(mut self, kind: SdkExceptionAdapterKind) -> Self {
        self.kind = kind;
        self
    }
}
