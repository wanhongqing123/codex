use bytes::Bytes;
use http::StatusCode;
use http::header::{HeaderMap, HeaderName};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::time::timeout;
use tracing::debug;

use crate::error::StatsigError;
use crate::http_client::shared_http_client;
use crate::internal::cache::{CachedUserCacheEntry, read_user_cache_entry, write_user_cache_entry};
use crate::internal::disk_cache::AdapterCacheDirectory;
use crate::internal::error_observer::sdk_err;
use crate::internal::network::{
    buffered_response_body, enforce_request_body_byte_limit, populate_url, post_request,
    redacted_request_query_params, redacted_response_query_params,
};
use crate::user_internal::StatsigUserForEvaluations;

use super::{
    CachedEvaluationsData, EvaluationsAdapter, EvaluationsCacheRequest, EvaluationsCacheSink,
    EvaluationsCacheSinkFuture, EvaluationsCacheSource, EvaluationsCacheWriteRequest,
    EvaluationsDataSource, FreshEvaluationsData, FreshEvaluationsRequest, FreshEvaluationsSource,
    FreshEvaluationsSourceFuture,
};

type Request = http::Request<Bytes>;
type Response = http::Response<Bytes>;

/// Disk-backed cache evaluations source and cache sink.
#[derive(Clone, Debug)]
pub struct DiskEvaluationsStore {
    cache_directory: AdapterCacheDirectory,
}

/// HTTP-backed fresh evaluations source.
///
/// Requests use the configured HTTP client, or the shared reqwest pool by default.
#[derive(Clone, Debug, Default)]
pub struct HttpEvaluationsSource;

struct HttpDebugMetadata {
    query_params: Vec<(String, String)>,
    headers: Vec<(String, String)>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InitializeRequest<'a> {
    user: StatsigUserForEvaluations<'a>,
    hash: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    since_time: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    partial_user_match_since_time: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    previous_derived_fields: Option<&'a Map<String, Value>>,
    #[serde(rename = "full_checksum")]
    full_checksum: Option<&'a str>,
    statsig_metadata: StatsigMetadata<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatsigMetadata<'a> {
    sdk_type: &'static str,
    sdk_version: &'a str,
    #[serde(rename = "sessionID")]
    session_id: &'a str,
    #[serde(rename = "stableID")]
    stable_id: &'a str,
}

impl Default for EvaluationsAdapter {
    fn default() -> Self {
        let disk = DiskEvaluationsStore::default();

        EvaluationsAdapter::new()
            .with_cache_source(disk.clone())
            .with_fresh_source(HttpEvaluationsSource)
            .with_cache_sink(disk)
    }
}

impl EvaluationsAdapter {
    /// Creates the default evaluations adapter using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        let directory = directory.into();
        let disk = DiskEvaluationsStore::with_cache_directory(directory);

        EvaluationsAdapter::new()
            .with_cache_source(disk.clone())
            .with_fresh_source(HttpEvaluationsSource)
            .with_cache_sink(disk)
    }
}

impl DiskEvaluationsStore {
    /// Creates a disk evaluations store using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::fixed(directory),
        }
    }

    fn get_cache_evaluations_impl(
        &self,
        request: EvaluationsCacheRequest<'_>,
    ) -> Result<Option<CachedEvaluationsData>, StatsigError> {
        if request.options.disable_all_caching {
            return Ok(None);
        }

        let Some(cache_key) = request.cache_key else {
            return Ok(None);
        };

        let cache_store = self.cache_directory.store(request.cache_root);
        let entry = match read_user_cache_entry(&cache_store, cache_key)? {
            Some(entry) => entry,
            None => return Ok(None),
        };
        let Some(evaluations) = entry.evaluation_bytes() else {
            return Ok(None);
        };
        debug!(
            origin_source = entry.origin_source(),
            "loading Statsig initialize response from disk cache"
        );

        Ok(Some(CachedEvaluationsData {
            raw_evaluations: evaluations.clone(),
            source: EvaluationsDataSource::Cache,
            stable_id: entry.stable_id().map(str::to_string),
            evaluation_identity_hash: entry.evaluation_identity_hash().map(str::to_string),
        }))
    }

    fn write_cache_entry(&self, request: EvaluationsCacheWriteRequest<'_>) {
        if request.options.disable_all_caching {
            return;
        }

        let Some(cache_key) = request.cache_key else {
            return;
        };
        if let Err(error) = std::str::from_utf8(request.fresh_data.raw_evaluations.as_ref()) {
            sdk_err!(
                bind = request,
                error = error;
                "failed to cache Statsig initialize response because it was not valid UTF-8"
            );
            return;
        }

        let cache_store = self.cache_directory.store(request.cache_root);
        let mut cache_entry = match read_user_cache_entry(&cache_store, cache_key) {
            Ok(Some(entry)) => entry,
            Ok(None) => CachedUserCacheEntry::default(),
            Err(cache_error) => {
                sdk_err!(
                    bind = request,
                    statsig_error = cache_error;
                    "failed to read existing cached Statsig user entry before initialize append"
                );
                CachedUserCacheEntry::default()
            }
        };
        cache_entry.set_evaluations(request.fresh_data.raw_evaluations.clone());
        cache_entry.set_stable_id(Some(request.stable_id));
        cache_entry.set_evaluation_identity_hash(request.evaluation_identity_hash);
        cache_entry.set_origin_source(request.fresh_data.source.cache_origin());

        if let Err(error) = write_user_cache_entry(
            &cache_store,
            request.sdk_key,
            request.options.statsig_environment(),
            cache_key,
            &cache_entry,
            request.options.initialization.cache_compression,
            request.options.initialization.cache_max_entries,
        ) {
            sdk_err!(
                bind = request,
                statsig_error = error;
                "failed to cache Statsig initialize response"
            );
        }
    }
}

impl Default for DiskEvaluationsStore {
    fn default() -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::request(),
        }
    }
}

impl EvaluationsCacheSource for DiskEvaluationsStore {
    fn load_cached_evaluations<'a>(
        &'a self,
        request: EvaluationsCacheRequest<'a>,
    ) -> Result<Option<CachedEvaluationsData>, StatsigError> {
        self.get_cache_evaluations_impl(request)
    }
}

impl EvaluationsCacheSink for DiskEvaluationsStore {
    fn write_cache_evaluations<'a>(
        &'a self,
        request: EvaluationsCacheWriteRequest<'a>,
    ) -> EvaluationsCacheSinkFuture<'a> {
        Box::pin(async move {
            self.write_cache_entry(request);
            Ok(())
        })
    }
}

impl FreshEvaluationsSource for HttpEvaluationsSource {
    fn load_fresh_evaluations<'a>(
        &'a self,
        request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a> {
        Box::pin(async move {
            let response = fetch_initialize_response(&request).await?;
            Ok(Some(response))
        })
    }
}

async fn fetch_initialize_response(
    request: &FreshEvaluationsRequest<'_>,
) -> Result<FreshEvaluationsData, StatsigError> {
    let network_timeout = request.options.network.timeout;

    debug!(
        timeout_ms = network_timeout.as_millis(),
        "fetching Statsig initialize response"
    );

    match timeout(network_timeout, fetch_initialize_response_impl(request)).await {
        Ok(result) => result,
        Err(_) => {
            sdk_err!(
                bind = request,
                timeout_ms = network_timeout.as_millis(),
                "Statsig initialize request timed out"
            );
            Err(StatsigError::NetworkTimeout(network_timeout))
        }
    }
}

async fn fetch_initialize_response_impl(
    request: &FreshEvaluationsRequest<'_>,
) -> Result<FreshEvaluationsData, StatsigError> {
    let url = populate_url(
        request.options.initialize_url(),
        request.sdk_key,
        request.session_id,
        None,
    );
    let empty_derived_fields = Map::new();
    let previous_evaluations = request.previous_evaluations;
    let request_body = InitializeRequest {
        user: StatsigUserForEvaluations::from_user_and_environment(
            request.user,
            request.options.statsig_environment(),
        ),
        hash: request.options.initialize_hash_algorithm().as_str(),
        since_time: previous_evaluations
            .filter(|evaluation| evaluation.is_valid_for_not_modified)
            .map(|evaluation| evaluation.since_time),
        partial_user_match_since_time: previous_evaluations.map(|evaluation| evaluation.since_time),
        previous_derived_fields: previous_evaluations
            .filter(|evaluation| evaluation.is_valid_for_not_modified)
            .map(|evaluation| {
                evaluation
                    .previous_derived_fields
                    .unwrap_or(&empty_derived_fields)
            }),
        full_checksum: previous_evaluations
            .filter(|evaluation| evaluation.is_valid_for_not_modified)
            .and_then(|evaluation| evaluation.full_checksum),
        statsig_metadata: StatsigMetadata {
            sdk_type: "rust-client",
            sdk_version: env!("CARGO_PKG_VERSION"),
            session_id: request.session_id,
            stable_id: request.stable_id,
        },
    };

    let request_body = serde_json::to_vec(&request_body)?;
    enforce_request_body_byte_limit(
        request_body.len(),
        request.options.network.request_body_byte_limit,
    )?;

    let client = shared_http_client(request.options)?;
    let http_request = post_request(&url)?
        .header("content-type", "application/json")
        .body(Bytes::from(request_body))
        .map_err(|error| StatsigError::Network(error.to_string()))?;

    debug_http_request(&http_request, "sending Statsig initialize request");

    let response = client
        .send(http_request, request.options.network)
        .await
        .map_err(|error| map_http_error(error, request))?;

    let status = response.status();
    let sdk_region = statsig_region(response.headers());

    if status == StatusCode::NO_CONTENT {
        debug_http_response(
            &response,
            status.as_u16(),
            0,
            "received Statsig initialize response",
        );

        let mut data =
            FreshEvaluationsData::network(Bytes::from_static(br#"{"has_updates":false}"#))
                .with_status_code(status.as_u16());
        if let Some(sdk_region) = sdk_region {
            data = data.with_sdk_region(sdk_region);
        }
        return Ok(data);
    }

    if !status.is_success() {
        let response_query_params = redacted_response_query_params(&response);
        let response_headers = redacted_headers(response.headers());
        let body = read_body(response, request)?;
        let body = String::from_utf8(body.to_vec())?;
        sdk_err!(
            bind = request,
            status = status.as_u16(),
            query_params = ?response_query_params,
            headers = ?response_headers,
            "Statsig initialize returned non-success status"
        );
        return Err(StatsigError::Http {
            status: status.as_u16(),
            body,
            sdk_region,
        });
    }

    let response_debug_metadata = response_debug_metadata(&response);
    let body = read_body(response, request)?;
    let body_size = body.len();

    if let Some(response_debug_metadata) = response_debug_metadata {
        debug!(
            status = status.as_u16(),
            body_size,
            query_params = ?response_debug_metadata.query_params,
            headers = ?response_debug_metadata.headers,
            "received Statsig initialize response"
        );
    }

    let mut data = FreshEvaluationsData::network(body).with_status_code(status.as_u16());
    if let Some(sdk_region) = sdk_region {
        data = data.with_sdk_region(sdk_region);
    }

    Ok(data)
}
fn debug_http_request(request: &Request, message: &'static str) {
    if !tracing::enabled!(tracing::Level::DEBUG) {
        return;
    }

    debug!(
        method = %request.method(),
        scheme = request.uri().scheme_str().unwrap_or_default(),
        host = request.uri().host().unwrap_or_default(),
        path = request.uri().path(),
        query_params = ?redacted_request_query_params(request),
        headers = ?redacted_headers(request.headers()),
        "{}",
        message
    );
}

fn debug_http_response(response: &Response, status: u16, body_size: usize, message: &'static str) {
    let Some(response_debug_metadata) = response_debug_metadata(response) else {
        return;
    };

    debug!(
        status,
        body_size,
        query_params = ?response_debug_metadata.query_params,
        headers = ?response_debug_metadata.headers,
        "{}",
        message
    );
}

fn response_debug_metadata(response: &Response) -> Option<HttpDebugMetadata> {
    if !tracing::enabled!(tracing::Level::DEBUG) {
        return None;
    }

    Some(HttpDebugMetadata {
        query_params: redacted_response_query_params(response),
        headers: redacted_headers(response.headers()),
    })
}

fn read_body(
    response: Response,
    request: &FreshEvaluationsRequest<'_>,
) -> Result<Bytes, StatsigError> {
    buffered_response_body(response, request.options.network.response_body_byte_limit)
}

fn map_http_error(error: StatsigError, request: &FreshEvaluationsRequest<'_>) -> StatsigError {
    let is_timeout = match error {
        StatsigError::NetworkTimeout(_) => true,
        StatsigError::Network(_) => false,
        _ => return error,
    };

    if is_timeout {
        sdk_err!(
            bind = request,
            statsig_error = error;
            timeout_ms = request.options.network.timeout.as_millis(),
            "Statsig network request timed out"
        );
        error
    } else {
        sdk_err!(
            bind = request,
            statsig_error = error;
            "Statsig network request failed"
        );
        error
    }
}

fn redacted_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = if value.is_sensitive() || is_sensitive_header(name) {
                "<redacted>".to_string()
            } else {
                value.to_str().unwrap_or("<non-utf8>").to_string()
            };

            (name.as_str().to_string(), value)
        })
        .collect()
}

fn statsig_region(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-statsig-region")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn is_sensitive_header(name: &HeaderName) -> bool {
    let name = name.as_str();

    name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("cookie")
        || name.eq_ignore_ascii_case("set-cookie")
        || name.eq_ignore_ascii_case("proxy-authorization")
}
