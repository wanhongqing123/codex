use std::sync::Arc;

use tracing::debug;

use crate::StatsigError;

use super::{
    EventBacklogDelivery, EventBacklogDrainRequest, EventBacklogSink, EventBacklogSource,
    EventBacklogWriteRequest, EventDeliveryRequest, EventDeliverySink, EventLoggingAdapterKind,
};

/// Ordered event logging adapter made from backlog sources, delivery sinks, and backlog sinks.
///
/// Backlog sources drain retained events before normal queued events are flushed.
/// Delivery sinks send current or recovered events to an authoritative
/// destination. Backlog sinks persist events that shutdown could not deliver.
#[derive(Clone, Debug)]
pub struct EventLoggingAdapter {
    kind: EventLoggingAdapterKind,
    backlog_sources: Vec<Arc<dyn EventBacklogSource>>,
    delivery_sinks: Vec<Arc<dyn EventDeliverySink>>,
    backlog_sinks: Vec<Arc<dyn EventBacklogSink>>,
}

impl EventLoggingAdapter {
    /// Creates an empty caller-defined event logging adapter.
    pub fn new() -> Self {
        Self {
            kind: EventLoggingAdapterKind::Adapter,
            backlog_sources: Vec::new(),
            delivery_sinks: Vec::new(),
            backlog_sinks: Vec::new(),
        }
    }

    /// Creates an empty caller-defined event logging adapter with a custom diagnostics name.
    pub fn named(name: &'static str) -> Self {
        Self::new().with_kind(EventLoggingAdapterKind::Custom(name))
    }

    /// Creates an event logging adapter that drops all event logging work.
    pub fn noop() -> Self {
        Self::new().with_kind(EventLoggingAdapterKind::Noop)
    }

    /// Creates an adapter from explicit backlog sources, delivery sinks, and backlog sinks.
    pub fn from_parts(
        backlog_sources: Vec<Arc<dyn EventBacklogSource>>,
        delivery_sinks: Vec<Arc<dyn EventDeliverySink>>,
        backlog_sinks: Vec<Arc<dyn EventBacklogSink>>,
    ) -> Self {
        Self {
            kind: EventLoggingAdapterKind::Adapter,
            backlog_sources,
            delivery_sinks,
            backlog_sinks,
        }
    }

    /// Returns the adapter kind reported in diagnostics.
    pub fn kind(&self) -> EventLoggingAdapterKind {
        self.kind
    }

    /// Adds a backlog source to the beginning of the backlog source stage.
    pub fn with_backlog_source_first(mut self, source: impl EventBacklogSource) -> Self {
        self.backlog_sources.insert(0, Arc::new(source));
        self
    }

    /// Adds a backlog source to the end of the backlog source stage.
    pub fn with_backlog_source(mut self, source: impl EventBacklogSource) -> Self {
        self.backlog_sources.push(Arc::new(source));
        self
    }

    /// Adds a delivery sink to the end of the delivery sink stage.
    pub fn with_delivery_sink(mut self, sink: impl EventDeliverySink) -> Self {
        self.delivery_sinks.push(Arc::new(sink));
        self
    }

    /// Adds a backlog sink to the end of the backlog sink stage.
    pub fn with_backlog_sink(mut self, sink: impl EventBacklogSink) -> Self {
        self.backlog_sinks.push(Arc::new(sink));
        self
    }

    /// Drains configured backlog sources in order.
    pub async fn drain_backlog(
        &self,
        request: EventBacklogDrainRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == EventLoggingAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging || request.options.disable_all_caching {
            return Ok(());
        }

        let delivery = EventBacklogDelivery::new(self);

        for source in &self.backlog_sources {
            source.drain_backlog(request, delivery).await?;
        }

        Ok(())
    }

    /// Delivers one event batch by walking configured delivery sinks in order.
    pub async fn deliver_batch(
        &self,
        request: EventDeliveryRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == EventLoggingAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging {
            return Ok(());
        }

        let mut first_error = None;

        for sink in &self.delivery_sinks {
            match sink.deliver_batch(request).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    debug!(
                        error = %error,
                        "event delivery sink failed; trying next sink"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Err(StatsigError::Network(
                "event logging adapter has no delivery sinks".to_string(),
            )),
        }
    }

    /// Stores undelivered events in every configured backlog sink.
    pub async fn store_undelivered_batch(
        &self,
        request: EventBacklogWriteRequest<'_>,
    ) -> Result<(), StatsigError> {
        if self.kind == EventLoggingAdapterKind::Noop {
            return Ok(());
        }

        if request.options.disable_all_logging {
            return Ok(());
        }

        if request.options.disable_all_caching {
            return Err(StatsigError::Cache(
                "event logging cache is disabled".to_string(),
            ));
        }

        let mut first_error = None;

        for sink in &self.backlog_sinks {
            if let Err(error) = sink.store_undelivered_batch(request).await {
                debug!(
                    error = %error,
                    "event backlog sink failed; trying next sink"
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
    pub fn with_kind(mut self, kind: EventLoggingAdapterKind) -> Self {
        self.kind = kind;
        self
    }
}
