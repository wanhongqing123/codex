use std::time::Duration;

use thiserror::Error;

use crate::update::BootstrapValidationIssue;

/// Failures that can occur while starting the client, fetching evaluations, or flushing events.
#[derive(Debug, Error)]
pub enum StatsigError {
    /// The client runtime thread could not be spawned.
    #[error("failed to start Statsig client runtime thread: {0}")]
    BackgroundThread(#[from] std::io::Error),
    /// The client runtime thread started, but its runtime handle was never returned.
    #[error("Statsig client runtime did not start")]
    LogEventWorkerStart,
    /// A request could not be delivered because the event logger worker stopped.
    #[error("Statsig event logger worker mailbox closed")]
    Mailbox,
    /// Events were flushed before the event logger worker was started.
    #[error(
        "Statsig event logger has not started; call initialize or initialize_local before flushing events"
    )]
    EventLoggerNotStarted,
    /// The HTTP client failed before a usable Statsig response was received.
    #[error("Statsig network request failed: {0}")]
    Network(String),
    /// A built-in HTTP request body exceeded the configured byte limit.
    #[error(
        "Statsig network request body exceeded the configured limit of {limit} bytes with {actual} bytes"
    )]
    NetworkRequestTooLarge {
        /// Configured maximum request body size in bytes.
        limit: usize,
        /// Observed request body size in bytes.
        actual: usize,
    },
    /// A built-in HTTP response body exceeded the configured byte limit.
    #[error(
        "Statsig network response body exceeded the configured limit of {limit} bytes with at least {actual} bytes"
    )]
    NetworkResponseTooLarge {
        /// Configured maximum response body size in bytes.
        limit: usize,
        /// Observed response body size in bytes when the limit was exceeded.
        actual: usize,
    },
    /// A Statsig HTTP request exceeded the configured timeout.
    #[error("Statsig network request timed out after {0:?}")]
    NetworkTimeout(Duration),
    /// A full SDK operation exceeded its per-call timeout.
    #[error("Statsig {operation} operation timed out after {timeout:?}")]
    OperationTimeout {
        /// Operation that exceeded its per-call timeout.
        operation: &'static str,
        /// Timeout budget configured for the operation.
        timeout: Duration,
    },
    /// Statsig returned a non-success HTTP status for initialize or event logging.
    #[error("Statsig network request returned HTTP {status}: {body}")]
    Http {
        /// HTTP status code returned by Statsig.
        status: u16,
        /// Response body captured for debugging.
        body: String,
        /// Statsig response region captured for diagnostics.
        sdk_region: Option<String>,
    },
    /// Cached SDK payloads or failed-event entries could not be read, written, or deleted.
    #[error("Statsig cache operation failed: {0}")]
    Cache(String),
    /// Initialize was called after the client already had values.
    #[error("Statsig client is already initialized; do not call initialize more than once")]
    AlreadyInitialized,
    /// Initialize was called while client startup or value loading was already in flight.
    #[error("Statsig client is already initializing; do not call initialize concurrently")]
    AlreadyInitializing,
    /// An update completed without any usable evaluation values.
    #[error("Statsig update completed without usable evaluation values")]
    NoValues,
    /// Caller-provided bootstrap values failed validation before they could be applied.
    #[error("Statsig bootstrap values failed validation: {issue:?}")]
    InvalidBootstrap {
        /// Reason the bootstrap payload could not be accepted.
        issue: BootstrapValidationIssue,
    },
    /// A manual event flush finished with one or more failed batches.
    #[error(
        "Statsig event flush sent {flushed_event_count} events and failed to log {failed_event_count} events across {failed_batch_count} batches: {error}"
    )]
    EventLogPartialFailure {
        /// Number of events flushed successfully before the wave completed.
        flushed_event_count: usize,
        /// Number of events that failed during the wave.
        failed_event_count: usize,
        /// Number of failed batches in the wave.
        failed_batch_count: usize,
        /// First flush error observed while processing the wave.
        error: String,
    },
    /// A manual event flush request was rejected because too many callers are
    /// already waiting for the next manual flush wave.
    #[error("Statsig event flush waiter queue is full at capacity {capacity}")]
    EventFlushQueueFull {
        /// Maximum number of callers that can wait for the next manual flush wave.
        capacity: usize,
    },
    /// A Statsig network response body was not valid UTF-8.
    #[error("Statsig response body was not valid UTF-8: {0}")]
    Utf8(#[from] std::string::FromUtf8Error),
    /// A Statsig or cache JSON payload could not be parsed or serialized.
    #[error("Statsig JSON payload could not be parsed or serialized: {0}")]
    Json(#[from] serde_json::Error),
    /// A client option was outside the supported range.
    #[error("invalid Statsig option {field}: {reason}")]
    InvalidOption {
        /// Name of the invalid option field.
        field: &'static str,
        /// Description of the validation failure.
        reason: &'static str,
    },
    /// A client operation was requested after shutdown had already started.
    #[error("Statsig client has already shut down")]
    ClientShutdown,
}

impl StatsigError {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            StatsigError::BackgroundThread(_) => "BackgroundThreadError",
            StatsigError::LogEventWorkerStart => "LogEventWorkerStartError",
            StatsigError::Mailbox => "MailboxError",
            StatsigError::EventLoggerNotStarted => "EventLoggerNotStartedError",
            StatsigError::Network(_) => "NetworkError",
            StatsigError::NetworkRequestTooLarge { .. } => "NetworkRequestTooLargeError",
            StatsigError::NetworkResponseTooLarge { .. } => "NetworkResponseTooLargeError",
            StatsigError::NetworkTimeout(_) => "NetworkTimeoutError",
            StatsigError::OperationTimeout { .. } => "OperationTimeoutError",
            StatsigError::Http { .. } => "HttpError",
            StatsigError::Cache(_) => "CacheError",
            StatsigError::AlreadyInitialized => "AlreadyInitializedError",
            StatsigError::AlreadyInitializing => "AlreadyInitializingError",
            StatsigError::NoValues => "NoValuesError",
            StatsigError::InvalidBootstrap { .. } => "InvalidBootstrapError",
            StatsigError::EventLogPartialFailure { .. } => "EventLogPartialFailureError",
            StatsigError::EventFlushQueueFull { .. } => "EventFlushQueueFullError",
            StatsigError::Utf8(_) => "Utf8Error",
            StatsigError::Json(_) => "JsonError",
            StatsigError::InvalidOption { .. } => "InvalidOptionError",
            StatsigError::ClientShutdown => "ClientShutdownError",
        }
    }
}
