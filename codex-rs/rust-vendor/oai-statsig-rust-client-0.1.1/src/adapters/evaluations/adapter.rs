use std::sync::Arc;

use tracing::debug;

use crate::StatsigError;

use super::{
    CachedEvaluationsData, EvaluationsAdapterKind, EvaluationsCacheRequest, EvaluationsCacheSink,
    EvaluationsCacheSource, EvaluationsCacheWriteRequest, FreshEvaluationsData,
    FreshEvaluationsRequest, FreshEvaluationsSource,
};

/// Ordered evaluations data adapter made from cache sources, fresh sources, and cache sinks.
///
/// Cache sources provide fast values that can be applied while fresh values
/// are still loading. Fresh sources provide authoritative values that complete
/// an update. Cache sinks receive parsed, cacheable fresh values after the fresh
/// stage succeeds.
#[derive(Clone, Debug)]
pub struct EvaluationsAdapter {
    kind: EvaluationsAdapterKind,
    cache_sources: Vec<Arc<dyn EvaluationsCacheSource>>,
    fresh_sources: Vec<Arc<dyn FreshEvaluationsSource>>,
    cache_sinks: Vec<Arc<dyn EvaluationsCacheSink>>,
}

impl EvaluationsAdapter {
    /// Creates an empty caller-defined evaluations adapter.
    pub fn new() -> Self {
        Self {
            kind: EvaluationsAdapterKind::Adapter,
            cache_sources: Vec::new(),
            fresh_sources: Vec::new(),
            cache_sinks: Vec::new(),
        }
    }

    /// Creates an empty caller-defined evaluations adapter with a custom diagnostics name.
    pub fn named(name: &'static str) -> Self {
        Self::new().with_kind(EvaluationsAdapterKind::Custom(name))
    }

    /// Creates an adapter from explicit cache sources, fresh sources, and cache sinks.
    pub fn from_parts(
        cache_sources: Vec<Arc<dyn EvaluationsCacheSource>>,
        fresh_sources: Vec<Arc<dyn FreshEvaluationsSource>>,
        cache_sinks: Vec<Arc<dyn EvaluationsCacheSink>>,
    ) -> Self {
        Self {
            kind: EvaluationsAdapterKind::Adapter,
            cache_sources,
            fresh_sources,
            cache_sinks,
        }
    }

    /// Returns the adapter kind reported in diagnostics.
    pub fn kind(&self) -> EvaluationsAdapterKind {
        self.kind
    }

    /// Adds a cache source to the end of the cache source stage.
    pub fn with_cache_source(mut self, source: impl EvaluationsCacheSource) -> Self {
        self.cache_sources.push(Arc::new(source));
        self
    }

    /// Adds a fresh source to the end of the fresh source stage.
    pub fn with_fresh_source(mut self, source: impl FreshEvaluationsSource) -> Self {
        self.fresh_sources.push(Arc::new(source));
        self
    }

    /// Adds a cache sink to the end of the cache sink stage.
    pub fn with_cache_sink(mut self, sink: impl EvaluationsCacheSink) -> Self {
        self.cache_sinks.push(Arc::new(sink));
        self
    }

    /// Loads cached evaluations synchronously by walking configured cache sources in order.
    pub fn load_cached_evaluations(
        &self,
        request: EvaluationsCacheRequest<'_>,
    ) -> Result<Option<CachedEvaluationsData>, StatsigError> {
        if request.options.disable_all_caching {
            return Ok(None);
        }

        let mut first_error = None;

        for source in &self.cache_sources {
            match source.load_cached_evaluations(request) {
                Ok(Some(data)) => return Ok(Some(data)),
                Ok(None) => {}
                Err(error) => {
                    debug!(
                        error = %error,
                        "cache evaluations source failed; trying next source"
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

    /// Loads fresh evaluations by walking configured fresh sources in order.
    pub async fn load_fresh_evaluations(
        &self,
        request: FreshEvaluationsRequest<'_>,
    ) -> Result<FreshEvaluationsData, StatsigError> {
        let mut first_error = None;

        for source in &self.fresh_sources {
            match source.load_fresh_evaluations(request).await {
                Ok(Some(data)) => return Ok(data),
                Ok(None) => {}
                Err(error) => {
                    debug!(
                        error = %error,
                        "fresh evaluations source failed; trying next source"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Err(StatsigError::NoValues),
        }
    }

    /// Writes cacheable fresh evaluations to every configured cache sink.
    pub async fn write_cache_evaluations(
        &self,
        request: EvaluationsCacheWriteRequest<'_>,
    ) -> Result<(), StatsigError> {
        if request.options.disable_all_caching {
            return Ok(());
        }

        let mut first_error = None;

        for sink in &self.cache_sinks {
            if let Err(error) = sink.write_cache_evaluations(request).await {
                debug!(
                    error = %error,
                    "evaluations cache sink failed; trying next sink"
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
    pub fn with_kind(mut self, kind: EvaluationsAdapterKind) -> Self {
        self.kind = kind;
        self
    }
}
