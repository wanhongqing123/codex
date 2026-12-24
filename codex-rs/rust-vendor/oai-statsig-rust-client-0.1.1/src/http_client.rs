//! HTTP sender selection for the built-in evaluation, event, and exception adapters.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use http::{Request, Response};

use crate::{NetworkOptions, StatsigError, StatsigOptions};

/// Future returned by an HTTP sender.
pub type HttpClientFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Response<Bytes>, StatsigError>> + Send + 'a>>;

/// Sends the SDK's prepared HTTP requests using a caller-owned network stack.
///
/// Implementations must return all HTTP statuses without interpreting them, decode
/// response compression, and enforce `response_body_byte_limit` while reading.
/// Dropping the future must cancel its network work. The SDK bounds the complete
/// operation by `timeout`; custom clients control their own protocol selection.
/// An optional `url::Url` response extension records the final URL for diagnostics.
/// Errors must not expose credentials or sensitive request URLs.
pub trait HttpClient: Debug + Send + Sync {
    /// Sends one request and returns its buffered response without retrying it.
    fn send(&self, request: Request<Bytes>, options: NetworkOptions) -> HttpClientFuture<'_>;
}

pub(crate) fn shared_http_client(
    options: &StatsigOptions,
) -> Result<&dyn HttpClient, StatsigError> {
    if options.disable_all_network_traffic {
        return Err(StatsigError::Network(
            "Statsig network traffic is disabled by disable_all_network_traffic".to_string(),
        ));
    }
    if let Some(client) = &options.http_client {
        return Ok(client.as_ref());
    }
    #[cfg(feature = "reqwest")]
    {
        crate::internal::shared_http_client::shared_http_client_without_network_policy(
            options.network.protocol_mode,
        )
        .map(|client| client as &dyn HttpClient)
    }
    #[cfg(not(feature = "reqwest"))]
    {
        Err(StatsigError::InvalidOption {
            field: "http_client",
            reason: "a custom HTTP client is required when the reqwest feature is disabled",
        })
    }
}
