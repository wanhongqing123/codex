use std::borrow::Cow;
use std::sync::Arc;

use crate::LoadingStatus;
use crate::evaluations::source_info::{BootstrapMetadata, EvaluationsSource, SourceInfo};
use crate::update::BootstrapValidationIssue;

/// Metadata explaining which evaluation data source produced a result.
#[derive(Clone, Debug, PartialEq)]
pub struct EvaluationDetails {
    reason: Cow<'static, str>,
    received_at: Option<u64>,
    lcut: Option<u64>,
    bootstrap_metadata: Option<Arc<BootstrapMetadata>>,
}

impl EvaluationDetails {
    /// Returns a Statsig-compatible reason such as `Loading:Unrecognized`,
    /// `Network:Recognized`, `NetworkNotModified:Recognized`,
    /// `ClusterLeader:Recognized`, `Bootstrap:Unrecognized`,
    /// `BootstrapMissingUser:Recognized`, `BootstrapPartialUserMatch:Recognized`,
    /// `BootstrapStableIDMismatch:Recognized`, a custom adapter source like
    /// `_CUSTOM_Proxy:Recognized`, `NoValues`, or `Uninitialized`.
    ///
    /// Gate exposure events include this value in their metadata, so it can be
    /// used to understand whether a result came from fresh network data,
    /// bootstrap data, cache data, or an empty in-flight or ready store.
    pub fn reason(&self) -> &str {
        self.reason.as_ref()
    }

    /// Returns when the evaluation payload backing this result was loaded in epoch milliseconds.
    ///
    /// Results from an empty store return `None`.
    pub fn received_at(&self) -> Option<u64> {
        self.received_at
    }

    /// Returns the latest config update time associated with this result in epoch milliseconds.
    ///
    /// Results from an empty store or payloads without an update time return `None`.
    pub fn lcut(&self) -> Option<u64> {
        self.lcut
    }

    pub(crate) fn bootstrap_metadata(&self) -> Option<&BootstrapMetadata> {
        self.bootstrap_metadata.as_deref()
    }

    pub(crate) fn from<T>(
        loading_status: LoadingStatus,
        source_info: &SourceInfo,
        input: Option<T>,
    ) -> Self {
        if loading_status == LoadingStatus::Loading
            && is_loading_eligible_source(source_info.source())
        {
            return Self::new(
                loading_reason_for(input.is_some()),
                source_info.received_at(),
                source_info.lcut(),
                source_info.bootstrap_metadata_arc(),
            );
        }

        if input.is_some() {
            return Self::recognized(source_info);
        }

        Self::unrecognized(source_info)
    }

    pub(crate) fn recognized(source_info: &SourceInfo) -> Self {
        Self::new(
            recognized_reason_for(source_info),
            source_info.received_at(),
            source_info.lcut(),
            source_info.bootstrap_metadata_arc(),
        )
    }

    pub(crate) fn unrecognized(source_info: &SourceInfo) -> Self {
        Self::new(
            unrecognized_reason_for(source_info),
            source_info.received_at(),
            source_info.lcut(),
            source_info.bootstrap_metadata_arc(),
        )
    }

    fn new(
        reason: impl Into<Cow<'static, str>>,
        received_at: Option<u64>,
        lcut: Option<u64>,
        bootstrap_metadata: Option<Arc<BootstrapMetadata>>,
    ) -> Self {
        Self {
            reason: reason.into(),
            received_at,
            lcut,
            bootstrap_metadata,
        }
    }
}

fn is_loading_eligible_source(source: EvaluationsSource) -> bool {
    matches!(
        source,
        EvaluationsSource::NoValues | EvaluationsSource::Uninitialized
    )
}

fn loading_reason_for(is_recognized: bool) -> &'static str {
    if is_recognized {
        return "Loading:Recognized";
    }

    "Loading:Unrecognized"
}

fn recognized_reason_for(source_info: &SourceInfo) -> Cow<'static, str> {
    match source_info.source() {
        EvaluationsSource::Network => "Network:Recognized".into(),
        EvaluationsSource::NetworkNotModified => "NetworkNotModified:Recognized".into(),
        EvaluationsSource::Cache => "Cache:Recognized".into(),
        EvaluationsSource::ClusterLeader => "ClusterLeader:Recognized".into(),
        EvaluationsSource::Bootstrap => bootstrap_reason_for(source_info, "Recognized"),
        EvaluationsSource::Custom(source) => format!("{source}:Recognized").into(),
        // These recognized variants are kept for completeness, but the SDK's
        // production code paths do not currently emit them.
        EvaluationsSource::NoValues => "NoValues".into(),
        EvaluationsSource::Uninitialized => "Uninitialized".into(),
    }
}

fn unrecognized_reason_for(source_info: &SourceInfo) -> Cow<'static, str> {
    match source_info.source() {
        EvaluationsSource::Network => "Network:Unrecognized".into(),
        EvaluationsSource::NetworkNotModified => "NetworkNotModified:Unrecognized".into(),
        EvaluationsSource::Cache => "Cache:Unrecognized".into(),
        EvaluationsSource::ClusterLeader => "ClusterLeader:Unrecognized".into(),
        EvaluationsSource::Bootstrap => bootstrap_reason_for(source_info, "Unrecognized"),
        EvaluationsSource::Custom(source) => format!("{source}:Unrecognized").into(),
        EvaluationsSource::NoValues => "NoValues".into(),
        EvaluationsSource::Uninitialized => "Uninitialized".into(),
    }
}

fn bootstrap_reason_for(source_info: &SourceInfo, subreason: &'static str) -> Cow<'static, str> {
    let prefix = source_info
        .bootstrap_validation_issue()
        .map(bootstrap_reason_prefix_for)
        .unwrap_or("Bootstrap");

    format!("{prefix}:{subreason}").into()
}

fn bootstrap_reason_prefix_for(issue: BootstrapValidationIssue) -> &'static str {
    match issue {
        BootstrapValidationIssue::MissingUser => "BootstrapMissingUser",
        BootstrapValidationIssue::PartialUserMatch => "BootstrapPartialUserMatch",
        BootstrapValidationIssue::StableIdMismatch => "BootstrapStableIDMismatch",
        BootstrapValidationIssue::UserMismatch => "Bootstrap",
    }
}
