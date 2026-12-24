use bytes::Bytes;
use http::header::{HeaderMap, HeaderName};
use tokio::time::timeout;
use tracing::debug;

use crate::error::StatsigError;
use crate::http_client::shared_http_client;
use crate::internal::cache::{
    append_undelivered_events_to_cache, clear_cached_undelivered_events,
    read_cached_undelivered_events,
};
use crate::internal::compression::{CompressionCodec, compress_bytes};
use crate::internal::disk_cache::AdapterCacheDirectory;
use crate::internal::error_observer::sdk_err;
use crate::internal::network::{
    buffered_response_body, enforce_request_body_byte_limit, populate_url, post_request,
    redacted_request_query_params, redacted_response_query_params,
};

use super::event_logging_payload::serialize_event_logging_payload;
use super::{
    EventBacklogDelivery, EventBacklogDrainRequest, EventBacklogSink, EventBacklogSinkFuture,
    EventBacklogSource, EventBacklogSourceFuture, EventBacklogWriteRequest, EventDeliveryRequest,
    EventDeliverySink, EventDeliverySinkFuture, EventLoggingAdapter,
};

type Request = http::Request<Bytes>;
type Response = http::Response<Bytes>;

/// Disk-backed event backlog source and backlog sink.
#[derive(Clone, Debug)]
pub struct FileEventBacklogStore {
    cache_directory: AdapterCacheDirectory,
}

/// HTTP-backed event delivery sink.
///
/// Requests use the configured HTTP client, or the shared reqwest pool by default.
#[derive(Clone, Debug, Default)]
pub struct HttpEventDeliverySink;

struct HttpDebugMetadata {
    query_params: Vec<(String, String)>,
    headers: Vec<(String, String)>,
}

impl Default for EventLoggingAdapter {
    fn default() -> Self {
        let backlog = FileEventBacklogStore::default();

        EventLoggingAdapter::new()
            .with_backlog_source(backlog.clone())
            .with_delivery_sink(HttpEventDeliverySink)
            .with_backlog_sink(backlog)
    }
}

impl EventLoggingAdapter {
    /// Creates the default event logging adapter using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        let directory = directory.into();
        let backlog = FileEventBacklogStore::with_cache_directory(directory);

        EventLoggingAdapter::new()
            .with_backlog_source(backlog.clone())
            .with_delivery_sink(HttpEventDeliverySink)
            .with_backlog_sink(backlog)
    }
}

impl FileEventBacklogStore {
    /// Creates a file event backlog store using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::fixed(directory),
        }
    }

    async fn drain_backlog_impl(
        &self,
        request: EventBacklogDrainRequest<'_>,
        delivery: EventBacklogDelivery<'_>,
    ) -> Result<(), StatsigError> {
        if request.options.disable_all_logging || request.options.disable_all_caching {
            return Ok(());
        }

        let cache_store = self.cache_directory.store(request.cache_root);
        let events = match read_cached_undelivered_events(
            &cache_store,
            request.sdk_key,
            request.options.event_logging.cache_max_events,
        ) {
            Ok(events) => events,
            Err(error) => {
                sdk_err!(
                    bind = request,
                    statsig_error = error;
                    "failed to read Statsig event backlog"
                );
                return Ok(());
            }
        };
        if events.is_empty() {
            return Ok(());
        }

        let delivery_request = EventDeliveryRequest {
            sdk_key: request.sdk_key,
            session_id: request.session_id,
            stable_id: request.stable_id,
            cache_root: request.cache_root,
            events: &events,
            options: request.options,
            flush_type: "backlog",
            flushing_interval: std::time::Duration::ZERO,
            retry_count: 0,
        };
        delivery.deliver_batch(delivery_request).await?;
        clear_cached_undelivered_events(&cache_store, request.sdk_key)
    }

    fn store_undelivered_batch_impl(
        &self,
        request: EventBacklogWriteRequest<'_>,
    ) -> Result<(), StatsigError> {
        if request.events.is_empty() {
            return Ok(());
        }
        if request.options.disable_all_logging {
            return Ok(());
        }
        if request.options.disable_all_caching {
            sdk_err!(
                bind = request,
                event_count = request.events.len(),
                "dropping Statsig undelivered events because event logging cache is disabled"
            );
            return Err(StatsigError::Cache(
                "event logging cache is disabled".to_string(),
            ));
        }

        let cache_store = self.cache_directory.store(request.cache_root);
        append_undelivered_events_to_cache(
            &cache_store,
            request.sdk_key,
            request.events.to_vec(),
            request.options.event_logging.cache_compression,
            request.options.event_logging.cache_max_events,
        )?;
        Ok(())
    }
}

impl Default for FileEventBacklogStore {
    fn default() -> Self {
        Self {
            cache_directory: AdapterCacheDirectory::request(),
        }
    }
}

impl EventBacklogSource for FileEventBacklogStore {
    fn drain_backlog<'a>(
        &'a self,
        request: EventBacklogDrainRequest<'a>,
        delivery: EventBacklogDelivery<'a>,
    ) -> EventBacklogSourceFuture<'a> {
        Box::pin(async move { self.drain_backlog_impl(request, delivery).await })
    }
}

impl EventBacklogSink for FileEventBacklogStore {
    fn store_undelivered_batch<'a>(
        &'a self,
        request: EventBacklogWriteRequest<'a>,
    ) -> EventBacklogSinkFuture<'a> {
        Box::pin(async move { self.store_undelivered_batch_impl(request) })
    }
}

impl EventDeliverySink for HttpEventDeliverySink {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move { post_events(request).await })
    }
}

async fn post_events(request: EventDeliveryRequest<'_>) -> Result<(), StatsigError> {
    if request.events.is_empty() || request.options.disable_all_logging {
        return Ok(());
    }

    let event_count = request.events.len();
    let network_timeout = request.options.network.timeout;

    debug!(
        event_count,
        timeout_ms = network_timeout.as_millis(),
        "flushing Statsig events"
    );

    match timeout(network_timeout, post_events_impl(request)).await {
        Ok(result) => result,
        Err(_) => {
            sdk_err!(
                bind = request,
                event_count,
                timeout_ms = network_timeout.as_millis(),
                "Statsig event logging request timed out"
            );
            Err(StatsigError::NetworkTimeout(network_timeout))
        }
    }
}

async fn post_events_impl(request: EventDeliveryRequest<'_>) -> Result<(), StatsigError> {
    let url = populate_url(
        request.options.log_event_url(),
        request.sdk_key,
        request.session_id,
        Some(request.events.len()),
    );
    let event_count = request.events.len().to_string();
    let retry_count = request.retry_count.to_string();
    let request_body = serialize_event_logging_payload(&request)?;
    let compressed_payload =
        compress_bytes(&request_body, request.options.event_logging.compression).map_err(
            |error| StatsigError::Network(format!("failed to compress event payload: {error}")),
        )?;
    let (request_body, content_encoding) = match compressed_payload {
        Some(compressed) => (
            compressed.bytes,
            Some(content_encoding_for(compressed.codec)),
        ),
        None => (request_body, None),
    };
    enforce_request_body_byte_limit(
        request_body.len(),
        request.options.network.request_body_byte_limit,
    )?;

    let client = shared_http_client(request.options)?;
    let mut request_builder = post_request(&url)?
        .header("statsig-event-count", event_count.as_str())
        .header("statsig-retry-count", retry_count)
        .header("statsig-sdk-type", "rust-client")
        .header("statsig-sdk-version", env!("CARGO_PKG_VERSION"))
        .header("content-type", "application/json");
    if let Some(content_encoding) = content_encoding {
        request_builder = request_builder.header("content-encoding", content_encoding);
    }
    let http_request = request_builder
        .body(Bytes::from(request_body))
        .map_err(|error| StatsigError::Network(error.to_string()))?;

    debug_http_request(&http_request, "sending Statsig event logging request");

    let response = client
        .send(http_request, request.options.network)
        .await
        .map_err(|error| map_http_error(error, &request))?;

    let status = response.status();

    if !status.is_success() {
        let response_query_params = redacted_response_query_params(&response);
        let response_headers = redacted_headers(response.headers());
        let body = read_body(response, &request)?;
        let body = String::from_utf8(body.to_vec())?;
        sdk_err!(
            bind = request,
            status = status.as_u16(),
            query_params = ?response_query_params,
            headers = ?response_headers,
            "Statsig event logging returned non-success status"
        );
        return Err(StatsigError::Http {
            status: status.as_u16(),
            body,
            sdk_region: None,
        });
    }

    let response_debug_metadata = response_debug_metadata(&response);
    let body = read_body(response, &request)?;
    let body_size = body.len();

    if let Some(response_debug_metadata) = response_debug_metadata {
        debug!(
            status = status.as_u16(),
            body_size,
            query_params = ?response_debug_metadata.query_params,
            headers = ?response_debug_metadata.headers,
            "received Statsig event logging response"
        );
    }

    Ok(())
}

fn content_encoding_for(codec: CompressionCodec) -> &'static str {
    match codec {
        CompressionCodec::Gzip => "gzip",
        CompressionCodec::Brotli => "br",
        CompressionCodec::Zstd => "zstd",
    }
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
    request: &EventDeliveryRequest<'_>,
) -> Result<Bytes, StatsigError> {
    buffered_response_body(response, request.options.network.response_body_byte_limit)
}

fn map_http_error(error: StatsigError, request: &EventDeliveryRequest<'_>) -> StatsigError {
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

fn is_sensitive_header(name: &HeaderName) -> bool {
    let name = name.as_str();

    name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("cookie")
        || name.eq_ignore_ascii_case("set-cookie")
        || name.eq_ignore_ascii_case("proxy-authorization")
}
