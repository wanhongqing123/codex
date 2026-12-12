use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
#[cfg(feature = "reqwest")]
use bytes::BytesMut;
#[cfg(feature = "reqwest")]
use reqwest::Response;
use tokio::time::sleep;
use tracing::debug;
use url::Url;

use crate::adapters::{
    EvaluationsAdapter, FreshEvaluationsData, FreshEvaluationsRequest, PreviousEvaluationsSource,
};
use crate::diagnostics::{self, DiagnosticsTracker};
use crate::error::StatsigError;
use crate::internal::time::current_unix_millis;
use crate::options::StatsigOptions;
use crate::user::StatsigUser;

/// Compact query parameter names shared across Statsig network requests.
#[derive(Clone, Copy, Eq, PartialEq)]
enum NetworkParam {
    EventCount,
    SdkKey,
    SdkType,
    SdkVersion,
    Time,
    SessionId,
    StatsigEncoded,
    IsGzipped,
}

impl NetworkParam {
    fn as_str(self) -> &'static str {
        match self {
            Self::EventCount => "ec",
            Self::SdkKey => "k",
            Self::SdkType => "st",
            Self::SdkVersion => "sv",
            Self::Time => "t",
            Self::SessionId => "sid",
            Self::StatsigEncoded => "se",
            Self::IsGzipped => "gz",
        }
    }

    fn from_str(value: &str) -> Option<Self> {
        match value {
            "ec" => Some(Self::EventCount),
            "k" => Some(Self::SdkKey),
            "st" => Some(Self::SdkType),
            "sv" => Some(Self::SdkVersion),
            "t" => Some(Self::Time),
            "sid" => Some(Self::SessionId),
            "se" => Some(Self::StatsigEncoded),
            "gz" => Some(Self::IsGzipped),
            _ => None,
        }
    }
}

pub(crate) struct InitializeRequestConfig<'a> {
    pub(crate) adapter: &'a EvaluationsAdapter,
    pub(crate) cache_key: Option<&'a str>,
    pub(crate) options: &'a Arc<StatsigOptions>,
    pub(crate) previous_evaluations: Option<PreviousEvaluationsSource<'a>>,
    pub(crate) root_cache_directory: Option<&'a Path>,
    pub(crate) sdk_key: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) stable_id: &'a str,
    pub(crate) user: &'a StatsigUser,
}

pub(crate) async fn fetch_initialize(
    config: InitializeRequestConfig<'_>,
    diagnostics: &mut Option<DiagnosticsTracker>,
) -> Result<FreshEvaluationsData, StatsigError> {
    let InitializeRequestConfig {
        adapter,
        cache_key,
        options,
        previous_evaluations,
        root_cache_directory,
        sdk_key,
        session_id,
        stable_id,
        user,
    } = config;
    let request_attempts = options.initialization_request_attempts();
    let retry_backoff = options.initialization_retry_backoff();
    let mut attempt = 1;

    loop {
        diagnostics::try_mark_initialize_fresh_request_start(diagnostics, attempt);

        let result = adapter
            .load_fresh_evaluations(FreshEvaluationsRequest {
                sdk_key,
                session_id,
                user,
                stable_id,
                cache_key,
                cache_root: root_cache_directory,
                options,
                previous_evaluations,
            })
            .await;

        diagnostics::try_mark_initialize_fresh_request_end(diagnostics, attempt, &result);

        match result {
            Ok(body) => return Ok(body),
            Err(error) => {
                if attempt >= request_attempts || !is_initialize_failure_retryable(&error) {
                    return Err(error);
                }

                let retry_backoff = initialize_retry_backoff(retry_backoff, attempt);
                debug!(
                    attempt,
                    request_attempts,
                    backoff_ms = retry_backoff.as_millis(),
                    error = %error,
                    "retrying Statsig initialize request"
                );
                sleep(retry_backoff).await;
                attempt += 1;
            }
        }
    }
}

pub(crate) fn redacted_query_params(url: &Url) -> Vec<(String, String)> {
    url.query_pairs()
        .map(|(name, value)| {
            let value = if is_sensitive_query_param(&name) {
                partially_redact(&value)
            } else {
                value.into_owned()
            };

            (name.into_owned(), value)
        })
        .collect()
}

pub(crate) fn populate_url(
    url: String,
    sdk_key: &str,
    session_id: &str,
    event_count: Option<usize>,
) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    let sdk_version = env!("CARGO_PKG_VERSION");
    let now = current_unix_millis();

    let mut url = format!(
        "{url}{separator}{}={}&{}={}&{}={}&{}={}&{}={}",
        // sdk key
        NetworkParam::SdkKey.as_str(),
        percent_encode(sdk_key),
        // sdk type
        NetworkParam::SdkType.as_str(),
        "rust-client",
        // sdk version
        NetworkParam::SdkVersion.as_str(),
        percent_encode(sdk_version),
        // time
        NetworkParam::Time.as_str(),
        now,
        // session id
        NetworkParam::SessionId.as_str(),
        percent_encode(session_id),
    );

    if let Some(event_count) = event_count {
        let _ = write!(url, "&{}={event_count}", NetworkParam::EventCount.as_str());
    }

    url
}

pub(crate) fn enforce_request_body_byte_limit(
    body_len: usize,
    limit: Option<usize>,
) -> Result<(), StatsigError> {
    let Some(limit) = limit else {
        return Ok(());
    };

    if body_len > limit {
        return Err(StatsigError::NetworkRequestTooLarge {
            limit,
            actual: body_len,
        });
    }

    Ok(())
}

pub(crate) fn post_request(url: &str) -> Result<http::request::Builder, StatsigError> {
    let mut url = Url::parse(url).map_err(|error| StatsigError::Network(error.to_string()))?;
    url.set_fragment(None);
    Ok(http::Request::post(url.as_str()))
}

pub(crate) fn buffered_response_body(
    response: http::Response<Bytes>,
    limit: Option<usize>,
) -> Result<Bytes, StatsigError> {
    let actual = response.body().len();
    if let Some(limit) = limit
        && actual > limit
    {
        return Err(StatsigError::NetworkResponseTooLarge { limit, actual });
    }
    Ok(response.into_body())
}

pub(crate) fn redacted_request_query_params(
    request: &http::Request<Bytes>,
) -> Vec<(String, String)> {
    Url::parse(&request.uri().to_string())
        .map(|url| redacted_query_params(&url))
        .unwrap_or_default()
}

pub(crate) fn redacted_response_query_params(
    response: &http::Response<Bytes>,
) -> Vec<(String, String)> {
    response
        .extensions()
        .get::<Url>()
        .map(redacted_query_params)
        .unwrap_or_default()
}

#[cfg(feature = "reqwest")]
pub(crate) async fn read_response_body_with_limit(
    mut response: Response,
    limit: Option<usize>,
    mut map_error: impl FnMut(reqwest::Error) -> StatsigError,
) -> Result<Bytes, StatsigError> {
    let mut body = BytesMut::new();

    while let Some(chunk) = response.chunk().await.map_err(&mut map_error)? {
        let next_len = body.len().saturating_add(chunk.len());
        match limit {
            Some(limit) if next_len > limit => {
                return Err(StatsigError::NetworkResponseTooLarge {
                    limit,
                    actual: next_len,
                });
            }
            _ => {}
        }

        body.extend_from_slice(&chunk);
    }

    Ok(body.freeze())
}

pub(crate) fn is_retryable_http_status(status: u16) -> bool {
    matches!(status, 408 | 500 | 502 | 503 | 504 | 522 | 524 | 599)
}

fn is_initialize_failure_retryable(error: &StatsigError) -> bool {
    match error {
        StatsigError::Network(_) | StatsigError::NetworkTimeout(_) => true,
        StatsigError::Http { status, .. } => is_retryable_http_status(*status),
        _ => false,
    }
}

fn initialize_retry_backoff(
    base_backoff: std::time::Duration,
    attempt: usize,
) -> std::time::Duration {
    base_backoff.saturating_mul(attempt as u32)
}

fn partially_redact(value: &str) -> String {
    format!("{}*****", value.chars().take(14).collect::<String>())
}

fn is_sensitive_query_param(name: &str) -> bool {
    NetworkParam::from_str(name) == Some(NetworkParam::SdkKey)
        || name.eq_ignore_ascii_case("key")
        || name.eq_ignore_ascii_case("sdk_key")
        || name.eq_ignore_ascii_case("sdkKey")
}

fn percent_encode(input: &str) -> String {
    let mut encoded = String::new();

    for byte in input.bytes() {
        if matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        ) {
            encoded.push(byte as char);
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }

    encoded
}

#[cfg(test)]
pub(crate) fn populate_initialize_url(options: &StatsigOptions, sdk_key: &str) -> String {
    let url = options.initialize_url();
    populate_url(url, sdk_key, "session-id", None)
}

#[cfg(test)]
pub(crate) fn initialize_retry_backoff_for_attempt(
    base_backoff: std::time::Duration,
    attempt: usize,
) -> std::time::Duration {
    initialize_retry_backoff(base_backoff, attempt)
}

#[cfg(test)]
pub(crate) fn is_initialize_failure_retryable_for_test(error: &StatsigError) -> bool {
    is_initialize_failure_retryable(error)
}

#[cfg(test)]
pub(crate) fn populate_log_event_url(
    options: &StatsigOptions,
    sdk_key: &str,
    event_count: usize,
) -> String {
    let url = options.log_event_url();
    populate_url(url, sdk_key, "session-id", Some(event_count))
}
