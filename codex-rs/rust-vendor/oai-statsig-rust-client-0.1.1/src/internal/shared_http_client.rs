//! Default pooled reqwest sender; omitted when a caller supplies its own HTTP stack.

use std::sync::OnceLock;

use bytes::Bytes;
use reqwest::{Client, ClientBuilder};

use crate::error::StatsigError;
use crate::options::{HttpProtocolMode, NetworkOptions};
use crate::{HttpClient, HttpClientFuture};

static AUTO_SHARED_HTTP_CLIENT: OnceLock<Result<Client, String>> = OnceLock::new();
static HTTP2_ONLY_SHARED_HTTP_CLIENT: OnceLock<Result<Client, String>> = OnceLock::new();

impl HttpClient for Client {
    fn send(&self, request: http::Request<Bytes>, options: NetworkOptions) -> HttpClientFuture<'_> {
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let mut response = self
                .request(parts.method, parts.uri.to_string())
                .version(parts.version)
                .headers(parts.headers)
                .body(body)
                .send()
                .await
                .map_err(|error| map_reqwest_error(error, options.timeout))?;
            let mut builder = http::Response::builder()
                .status(response.status())
                .version(response.version());
            if let Some(headers) = builder.headers_mut() {
                *headers = std::mem::take(response.headers_mut());
            }
            if let Some(extensions) = builder.extensions_mut() {
                extensions.insert(response.url().clone());
            }
            let body = crate::internal::network::read_response_body_with_limit(
                response,
                options.response_body_byte_limit,
                |error| map_reqwest_error(error, options.timeout),
            )
            .await?;
            builder
                .body(body)
                .map_err(|error| StatsigError::Network(error.to_string()))
        })
    }
}

pub(crate) fn shared_http_client_without_network_policy(
    protocol_mode: HttpProtocolMode,
) -> Result<&'static Client, StatsigError> {
    let client = shared_http_client_cell(protocol_mode)
        .get_or_init(|| build_shared_http_client(protocol_mode));

    match client {
        Ok(client) => Ok(client),
        Err(error) => Err(StatsigError::Network(format!(
            "failed to build shared Statsig HTTP client: {error}"
        ))),
    }
}

fn shared_http_client_cell(
    protocol_mode: HttpProtocolMode,
) -> &'static OnceLock<Result<Client, String>> {
    match protocol_mode {
        HttpProtocolMode::Auto => &AUTO_SHARED_HTTP_CLIENT,
        HttpProtocolMode::Http2Only => &HTTP2_ONLY_SHARED_HTTP_CLIENT,
    }
}

fn build_shared_http_client(protocol_mode: HttpProtocolMode) -> Result<Client, String> {
    let builder = configure_response_decompression(Client::builder().http2_adaptive_window(true));
    let builder = match protocol_mode {
        HttpProtocolMode::Auto => builder,
        HttpProtocolMode::Http2Only => builder.http2_prior_knowledge(),
    };

    builder.build().map_err(|error| error.to_string())
}

fn configure_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    let builder = configure_gzip_response_decompression(builder);
    let builder = configure_brotli_response_decompression(builder);
    configure_zstd_response_decompression(builder).no_deflate()
}

#[cfg(feature = "compression-gzip")]
fn configure_gzip_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.gzip(true)
}

#[cfg(not(feature = "compression-gzip"))]
fn configure_gzip_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.no_gzip()
}

#[cfg(feature = "compression-brotli")]
fn configure_brotli_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.brotli(true)
}

#[cfg(not(feature = "compression-brotli"))]
fn configure_brotli_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.no_brotli()
}

#[cfg(feature = "compression-zstd")]
fn configure_zstd_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.zstd(true)
}

#[cfg(not(feature = "compression-zstd"))]
fn configure_zstd_response_decompression(builder: ClientBuilder) -> ClientBuilder {
    builder.no_zstd()
}

fn map_reqwest_error(error: reqwest::Error, timeout: std::time::Duration) -> StatsigError {
    if error.is_timeout() {
        StatsigError::NetworkTimeout(timeout)
    } else {
        StatsigError::Network(error.without_url().to_string())
    }
}

#[cfg(test)]
pub(crate) fn shared_http_client_for_test(
    protocol_mode: HttpProtocolMode,
) -> Result<&'static Client, StatsigError> {
    shared_http_client_without_network_policy(protocol_mode)
}
