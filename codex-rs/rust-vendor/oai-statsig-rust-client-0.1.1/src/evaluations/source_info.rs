use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::evaluations::init_response::{InitializeResponseData, JsonObject};
use crate::update::BootstrapValidationIssue;
use crate::user::StatsigUser;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum EvaluationsSource {
    Network,
    NetworkNotModified,
    Cache,
    ClusterLeader,
    Bootstrap,
    Custom(&'static str),
    NoValues,
    #[default]
    Uninitialized,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SourceInfo {
    source: EvaluationsSource,
    received_at: Option<u64>,
    lcut: Option<u64>,
    bootstrap_validation_issue: Option<BootstrapValidationIssue>,
    bootstrap_metadata: Option<Arc<BootstrapMetadata>>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct BootstrapMetadata {
    #[serde(rename = "generatorSDKInfo", skip_serializing_if = "Option::is_none")]
    generator_sdk_info: Option<Arc<JsonObject>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lcut: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<Arc<StatsigUser>>,
}

impl EvaluationsSource {
    pub(crate) fn custom(source: &'static str) -> Self {
        Self::Custom(source)
    }
}

impl SourceInfo {
    pub(crate) fn with_lcut(source: EvaluationsSource, lcut: Option<u64>) -> Self {
        Self {
            source,
            received_at: Some(current_time_ms()),
            lcut,
            bootstrap_validation_issue: None,
            bootstrap_metadata: None,
        }
    }

    pub(crate) fn with_source(&self, source: EvaluationsSource) -> Self {
        Self {
            source,
            received_at: self.received_at,
            lcut: self.lcut,
            bootstrap_validation_issue: self.bootstrap_validation_issue,
            bootstrap_metadata: self.bootstrap_metadata.clone(),
        }
    }

    pub(crate) fn with_bootstrap_validation_issue(
        &self,
        issue: Option<BootstrapValidationIssue>,
    ) -> Self {
        Self {
            source: self.source,
            received_at: self.received_at,
            lcut: self.lcut,
            bootstrap_validation_issue: issue,
            bootstrap_metadata: self.bootstrap_metadata.clone(),
        }
    }

    pub(crate) fn with_bootstrap_metadata(&self, metadata: Option<Arc<BootstrapMetadata>>) -> Self {
        Self {
            source: self.source,
            received_at: self.received_at,
            lcut: self.lcut,
            bootstrap_validation_issue: self.bootstrap_validation_issue,
            bootstrap_metadata: metadata,
        }
    }

    pub(crate) fn source(&self) -> EvaluationsSource {
        self.source
    }

    pub(crate) fn received_at(&self) -> Option<u64> {
        self.received_at
    }

    pub(crate) fn lcut(&self) -> Option<u64> {
        self.lcut
    }

    pub(crate) fn bootstrap_validation_issue(&self) -> Option<BootstrapValidationIssue> {
        self.bootstrap_validation_issue
    }

    pub(crate) fn bootstrap_metadata_arc(&self) -> Option<Arc<BootstrapMetadata>> {
        if self.source != EvaluationsSource::Bootstrap {
            return None;
        }

        self.bootstrap_metadata.clone()
    }
}

impl Default for SourceInfo {
    fn default() -> Self {
        Self {
            source: EvaluationsSource::Uninitialized,
            received_at: None,
            lcut: None,
            bootstrap_validation_issue: None,
            bootstrap_metadata: None,
        }
    }
}

impl BootstrapMetadata {
    pub(crate) fn from_initialize_response(response: &InitializeResponseData) -> Option<Self> {
        if response.sdk_info.is_none() && response.time.is_none() && response.user.is_none() {
            return None;
        }

        Some(Self {
            generator_sdk_info: response.sdk_info.clone(),
            lcut: response.time,
            user: response.user.clone(),
        })
    }

    #[cfg(test)]
    pub(crate) fn shares_bootstrap_payload_with(&self, response: &InitializeResponseData) -> bool {
        option_arc_ptr_eq(&self.generator_sdk_info, &response.sdk_info)
            && option_arc_ptr_eq(&self.user, &response.user)
    }
}

#[cfg(test)]
fn option_arc_ptr_eq<T>(left: &Option<Arc<T>>, right: &Option<Arc<T>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        _ => false,
    }
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}
