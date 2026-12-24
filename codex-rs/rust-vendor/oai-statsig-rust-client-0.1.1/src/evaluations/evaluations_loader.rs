use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ahash::AHashMap;
use arc_swap::ArcSwap;
use tracing::debug;

use crate::CacheRejectReason;
use crate::adapters::{
    EvaluationsAdapter, EvaluationsCacheWriteRequest, PreviousEvaluationsSource,
};
use crate::diagnostics::DiagnosticsTracker;
use crate::error::StatsigError;
use crate::evaluations::evaluations_store::{
    EvaluationsLoadResult, EvaluationsSnapshot, PreviousEvaluationsMetadata,
};
use crate::evaluations::init_response::InitializeResponseParser;
use crate::evaluations::source_info::EvaluationsSource;
use crate::internal::error_observer::{impl_sdk_err_bindings, sdk_err};
use crate::internal::network::{InitializeRequestConfig, fetch_initialize};
use crate::options::StatsigOptions;
use crate::user_internal::StatsigUserInternal;

type InMemoryCachedEvaluations = AHashMap<Arc<str>, Arc<InMemoryCachedData>>;

#[derive(Clone)]
pub(crate) struct EvaluationsLoadRequest {
    pub(crate) user: Arc<StatsigUserInternal>,
    pub(crate) cache_key: Option<Arc<str>>,
    pub(crate) stable_id: Arc<str>,
}

#[derive(Clone)]
struct InMemoryCachedData {
    last_updated: u64,
    stable_id: Arc<str>,
    evaluation_identity_hash: Option<Arc<str>>,
    snapshot: Arc<EvaluationsSnapshot>,
}

#[derive(Clone)]
pub(crate) struct CachedEvaluationsHit {
    pub(crate) snapshot: Arc<EvaluationsSnapshot>,
    pub(crate) is_exact_evaluation_identity_match: bool,
}

pub(crate) enum CachedDataResult {
    Hit(CachedEvaluationsHit),
    Miss,
    Rejected(CacheRejectReason),
}

pub(crate) struct EvaluationsLoader {
    sdk_key: Arc<str>,
    session_id: Arc<str>,
    evaluations_adapter: Arc<EvaluationsAdapter>,
    root_cache_directory: Option<PathBuf>,
    in_memory_cache_values: ArcSwap<InMemoryCachedEvaluations>,
    max_cache_entries: usize,
    next_cache_update_order: AtomicU64,
    options: Arc<StatsigOptions>,
}

impl_sdk_err_bindings!(
    EvaluationsLoader,
    sdk_key = sdk_key,
    session_id = session_id,
    options = options
);

impl EvaluationsLoader {
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
    ) -> Self {
        Self {
            sdk_key: Arc::clone(sdk_key),
            session_id: Arc::clone(session_id),
            evaluations_adapter: options.evaluations_adapter(),
            root_cache_directory: options.resolved_root_cache_directory(sdk_key.as_ref()),
            in_memory_cache_values: ArcSwap::from_pointee(AHashMap::default()),
            max_cache_entries: options.initialization.cache_max_entries,
            next_cache_update_order: AtomicU64::new(1),
            options: Arc::clone(options),
        }
    }

    pub(crate) fn get_cached_data(&self, request: &EvaluationsLoadRequest) -> CachedDataResult {
        let cache_key = match request.cache_key.as_ref() {
            Some(cache_key) => cache_key,
            None => return CachedDataResult::Miss,
        };

        let in_memory_hit = self.get_in_memory_cache_hit(
            cache_key,
            request.stable_id.as_ref(),
            request.user.evaluation_identity_hash().as_deref(),
        );
        if let Some(data) = in_memory_hit.as_ref()
            && data.snapshot.source_info().source() != EvaluationsSource::Bootstrap
        {
            debug!("loading Statsig initialize response from in-memory cache values");
            return CachedDataResult::Hit(data.clone());
        }

        let cache_entry = match self.evaluations_adapter.load_cached_evaluations(
            crate::adapters::EvaluationsCacheRequest {
                sdk_key: self.sdk_key.as_ref(),
                user: request.user.inner(),
                stable_id: request.stable_id.as_ref(),
                cache_key: Some(cache_key.as_ref()),
                cache_root: self.root_cache_directory.as_deref(),
                options: self.options.as_ref(),
            },
        ) {
            Ok(Some(entry)) => entry,
            Ok(None) => return cached_data_or_miss(in_memory_hit),
            Err(cache_error) => {
                sdk_err!(
                    bind = self,
                    statsig_error = cache_error;
                    "failed to read cache Statsig user entry"
                );
                return cached_data_or_miss(in_memory_hit);
            }
        };
        if let Some(cache_stable_id) = cache_entry.stable_id.as_deref()
            && cache_stable_id != request.stable_id.as_ref()
        {
            debug!("skipping cache Statsig initialize response because StableID did not match");
            return match in_memory_hit {
                Some(data) => CachedDataResult::Hit(data),
                None => CachedDataResult::Rejected(CacheRejectReason::StableIdMismatch),
            };
        }

        debug!("loading Statsig initialize response from cache source");
        let source = cache_entry.source.into_evaluations_source();
        match InitializeResponseParser::parse(cache_entry.raw_evaluations.as_ref())
            .map(|response| EvaluationsSnapshot::from_initialize_response(response, source))
        {
            Ok(Some(snapshot)) => {
                let snapshot_ptr = Arc::new(snapshot);
                self.store_in_memory_cache_values(
                    Arc::clone(cache_key),
                    Arc::clone(&request.stable_id),
                    cache_entry
                        .evaluation_identity_hash
                        .as_deref()
                        .map(Arc::from),
                    snapshot_ptr.clone(),
                );
                CachedDataResult::Hit(CachedEvaluationsHit {
                    is_exact_evaluation_identity_match: is_exact_evaluation_identity_match(
                        cache_entry.evaluation_identity_hash.as_deref(),
                        request.user.evaluation_identity_hash().as_deref(),
                    ),
                    snapshot: snapshot_ptr,
                })
            }
            Ok(None) => cached_data_or_miss(in_memory_hit),
            Err(cache_error) => {
                sdk_err!(
                    bind = self,
                    statsig_error = cache_error;
                    "failed to parse cache Statsig initialize response"
                );
                match in_memory_hit {
                    Some(data) => CachedDataResult::Hit(data),
                    None => CachedDataResult::Rejected(CacheRejectReason::DecodeFailure),
                }
            }
        }
    }

    pub(crate) async fn get_fresh_data(
        &self,
        request: &EvaluationsLoadRequest,
        previous_snapshot: Option<PreviousEvaluationsBaseline<'_>>,
        diagnostics: &mut Option<DiagnosticsTracker>,
    ) -> Result<EvaluationsLoadResult, StatsigError> {
        debug!("loading Statsig initialize response from fresh source");

        let fresh = fetch_initialize(
            InitializeRequestConfig {
                adapter: self.evaluations_adapter.as_ref(),
                cache_key: request.cache_key.as_deref(),
                root_cache_directory: self.root_cache_directory.as_deref(),
                options: &self.options,
                previous_evaluations: previous_evaluations_source(previous_snapshot),
                sdk_key: self.sdk_key.as_ref(),
                session_id: self.session_id.as_ref(),
                stable_id: request.stable_id.as_ref(),
                user: request.user.inner(),
            },
            diagnostics,
        )
        .await?;
        let source = fresh.source.into_evaluations_source();

        let response = InitializeResponseParser::parse(fresh.raw_evaluations.as_ref())?;
        let snapshot = EvaluationsSnapshot::from_initialize_response(response, source);
        let snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => return Ok(EvaluationsLoadResult::NoUpdates(source)),
        };

        let snapshot_ptr = Arc::new(snapshot);

        self.store_fresh_cache_values(request, snapshot_ptr.clone());
        self.write_cache_evaluations(request, &fresh, snapshot_ptr.as_ref())
            .await;

        Ok(EvaluationsLoadResult::Updated(snapshot_ptr))
    }

    pub(crate) fn warm_in_memory_cache_values_with_snapshot(
        &self,
        cache_key: Option<Arc<str>>,
        stable_id: Arc<str>,
        evaluation_identity_hash: Option<Arc<str>>,
        snapshot: &Arc<EvaluationsSnapshot>,
    ) {
        if snapshot.is_cacheable_update()
            && let Some(cache_key) = cache_key
        {
            self.store_in_memory_cache_values(
                cache_key,
                stable_id,
                evaluation_identity_hash,
                Arc::clone(snapshot),
            );
        }
    }

    fn store_fresh_cache_values(
        &self,
        request: &EvaluationsLoadRequest,
        snapshot: Arc<EvaluationsSnapshot>,
    ) {
        if !snapshot.is_cacheable_update() {
            return;
        }

        if let Some(cache_key) = request.cache_key.as_ref() {
            self.store_in_memory_cache_values(
                Arc::clone(cache_key),
                Arc::clone(&request.stable_id),
                request.user.evaluation_identity_hash(),
                snapshot,
            );
        }
    }

    async fn write_cache_evaluations(
        &self,
        request: &EvaluationsLoadRequest,
        fresh: &crate::adapters::FreshEvaluationsData,
        snapshot: &EvaluationsSnapshot,
    ) {
        if !snapshot.is_cacheable_update() {
            return;
        }

        if let Err(write_error) = self
            .evaluations_adapter
            .write_cache_evaluations(EvaluationsCacheWriteRequest {
                sdk_key: self.sdk_key.as_ref(),
                session_id: self.session_id.as_ref(),
                user: request.user.inner(),
                stable_id: request.stable_id.as_ref(),
                evaluation_identity_hash: request.user.evaluation_identity_hash().as_deref(),
                cache_key: request.cache_key.as_deref(),
                cache_root: self.root_cache_directory.as_deref(),
                options: &self.options,
                fresh_data: fresh,
            })
            .await
        {
            sdk_err!(
                bind = self,
                statsig_error = write_error;
                "failed to write fresh Statsig initialize response to evaluations cache sinks"
            );
        }
    }

    fn get_in_memory_cache_hit(
        &self,
        cache_key: &Arc<str>,
        stable_id: &str,
        evaluation_identity_hash: Option<&str>,
    ) -> Option<CachedEvaluationsHit> {
        let cached_entries = self.in_memory_cache_values.load();
        let cached = cached_entries.get(cache_key)?;
        if cached.stable_id.as_ref() != stable_id {
            return None;
        }

        Some(CachedEvaluationsHit {
            snapshot: cached.snapshot.clone(),
            is_exact_evaluation_identity_match: is_exact_evaluation_identity_match(
                cached.evaluation_identity_hash.as_deref(),
                evaluation_identity_hash,
            ),
        })
    }

    fn store_in_memory_cache_values(
        &self,
        cache_key: Arc<str>,
        stable_id: Arc<str>,
        evaluation_identity_hash: Option<Arc<str>>,
        snapshot: Arc<EvaluationsSnapshot>,
    ) {
        if !snapshot.is_cacheable_update() {
            return;
        }

        let data = Arc::new(InMemoryCachedData {
            last_updated: self.next_cache_update_order.fetch_add(1, Ordering::Relaxed),
            stable_id,
            evaluation_identity_hash,
            snapshot,
        });
        self.in_memory_cache_values.rcu(|current| {
            let mut next = (**current).clone();
            upsert_in_memory_cache_entry(&mut next, &cache_key, &data);
            evict_in_memory_cache_entries(&mut next, self.max_cache_entries);
            next
        });
    }
}

fn previous_evaluations_source(
    previous_snapshot: Option<PreviousEvaluationsBaseline<'_>>,
) -> Option<PreviousEvaluationsSource<'_>> {
    let previous_snapshot = previous_snapshot?;
    let previous_evaluations = previous_snapshot.snapshot.previous_evaluations_metadata()?;

    Some(previous_evaluations_source_from_metadata(
        previous_evaluations,
        previous_snapshot.is_exact_evaluation_identity_match,
    ))
}

fn previous_evaluations_source_from_metadata(
    previous_evaluations: PreviousEvaluationsMetadata<'_>,
    is_valid_for_not_modified: bool,
) -> PreviousEvaluationsSource<'_> {
    PreviousEvaluationsSource {
        since_time: previous_evaluations.since_time,
        full_checksum: previous_evaluations.full_checksum,
        previous_derived_fields: previous_evaluations.previous_derived_fields,
        is_valid_for_not_modified,
    }
}

pub(crate) struct PreviousEvaluationsBaseline<'a> {
    pub(crate) snapshot: &'a EvaluationsSnapshot,
    pub(crate) is_exact_evaluation_identity_match: bool,
}

fn cached_data_or_miss(cached_data: Option<CachedEvaluationsHit>) -> CachedDataResult {
    match cached_data {
        Some(data) => {
            debug!("loading Statsig initialize response from in-memory cache values");
            CachedDataResult::Hit(data)
        }
        None => CachedDataResult::Miss,
    }
}

fn is_exact_evaluation_identity_match(cached: Option<&str>, current: Option<&str>) -> bool {
    matches!((cached, current), (Some(cached), Some(current)) if cached == current)
}

fn upsert_in_memory_cache_entry(
    cache: &mut InMemoryCachedEvaluations,
    cache_key: &Arc<str>,
    data: &Arc<InMemoryCachedData>,
) {
    if cache
        .get(cache_key)
        .is_some_and(|current| current.last_updated > data.last_updated)
    {
        return;
    }

    cache.insert(Arc::clone(cache_key), Arc::clone(data));
}

fn evict_in_memory_cache_entries(cache: &mut InMemoryCachedEvaluations, max_entries: usize) {
    while cache.len() > max_entries {
        let oldest_key = match cache
            .iter()
            .min_by_key(|(_, data)| data.last_updated)
            .map(|(cache_key, _)| Arc::clone(cache_key))
        {
            Some(cache_key) => cache_key,
            None => return,
        };

        cache.remove(&oldest_key);
    }
}
