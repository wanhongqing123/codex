//! Statsig Rust client APIs for fetching evaluations and logging events.

#![deny(missing_docs)]

/// Evaluation adapter, event logging, SDK exception, StableID, and compression APIs.
pub mod adapters;
/// SDK event subscription types and event payloads.
pub mod sdk_event_emitter;
/// Evaluation result types returned by gate, config, experiment, and layer APIs.
pub mod statsig_types;

mod client;
mod diagnostics;
mod error;
mod evaluations;
mod event;
mod events;
mod http_client;
mod internal;
mod loading_status;
#[cfg(test)]
#[path = "../tests/support/mock_scrapi.rs"]
mod mock_scrapi;
mod options;
mod statsig_name;
mod update;
mod user;
mod user_internal;

pub use client::StatsigClient;
pub use error::StatsigError;
pub use evaluations::evaluations_store::ClientState;
pub use evaluations::evaluations_update::EvaluationsUpdateTrigger;
pub use event::{LogEvent, LogEventValue, StatsigEvent};
pub use http_client::{HttpClient, HttpClientFuture};
pub use loading_status::LoadingStatus;
pub use options::{
    BootstrapValidationAction, BootstrapValidationPolicy, BootstrapValuesOpts,
    DynamicConfigEvaluationOpts, EvaluationsCacheKeyGenerator, EventLoggingOptions,
    ExperimentEvaluationOpts, ExposureLoggingMode, FeatureGateEvaluationOpts, FreshValuePolicy,
    HttpProtocolMode, InitializationOptions, InitializeHashAlgorithm, InitializeOpts,
    LayerEvaluationOpts, NetworkOptions, ParameterStoreEvaluationOpts, RefreshMode,
    RootCacheDirectory, SdkExceptionOptions, ShutdownOpts, ShutdownStrategy, StableIdOptions,
    StatsigEnvironment, StatsigOptions, UpdateStrategy, UpdateUserOpts,
};
pub use sdk_event_emitter::{
    SdkEvent, SdkEventName, SdkValueSource, StatsigClientEmitter, SubscriptionId,
};
pub use statsig_name::StatsigName;
pub use statsig_types::{
    DynamicConfig, EvaluationDetails, Experiment, FeatureGate, Layer, ParameterStore,
    ResolvedParameter,
};
pub use update::{
    BootstrapValidationIssue, CacheOutcome, CacheRejectReason, FreshOutcome, UpdateOutcome,
    UpdateValuesSource,
};
pub use user::{
    StatsigUser, StatsigUserAnalyticsOnlyMetadata, StatsigUserAnalyticsValue,
    StatsigUserAttributes, StatsigUserCustomIds, StatsigUserPrivateAttributes, StatsigUserValue,
};
