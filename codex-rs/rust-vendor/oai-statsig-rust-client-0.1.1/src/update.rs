use crate::evaluations::source_info::EvaluationsSource;

/// Describes a bootstrap validation issue detected before caller-provided
/// values can be applied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapValidationIssue {
    /// The bootstrap payload did not include a `user` field.
    MissingUser,
    /// The bootstrap payload identified a different user ID or different
    /// non-StableID custom IDs.
    UserMismatch,
    /// The bootstrap payload matched the identity anchors, but other
    /// evaluation fields differed.
    PartialUserMatch,
    /// The bootstrap payload StableID did not match the resolved current
    /// StableID.
    StableIdMismatch,
}

/// Summarizes how an initialize or user update completed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpdateOutcome {
    /// Generation assigned to this update attempt.
    pub generation: u64,
    /// Result of the cache value lookup for this update.
    pub cache: CacheOutcome,
    /// Result of the fresh value portion of this update.
    pub fresh: FreshOutcome,
    /// Source visible through the client's current snapshot after this update completed.
    pub published_source: UpdateValuesSource,
}

/// Describes whether cache values contributed to an update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CacheOutcome {
    /// Cache values were loaded and applied.
    Hit,
    /// No usable cache values were available.
    Miss,
    /// Cache values existed but were rejected before they could be applied.
    Rejected(CacheRejectReason),
    /// Cache lookup was skipped.
    Skipped,
}

/// Explains why a cache entry was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CacheRejectReason {
    /// The cache entry targeted a different StableID.
    StableIdMismatch,
    /// The cache payload could not be parsed.
    DecodeFailure,
}

/// Describes how the fresh value stage of an update completed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FreshOutcome {
    /// Fresh values were applied.
    Updated,
    /// A fresh source confirmed that the current values are still current.
    NotModified,
    /// The update kept cache or previous values after the fresh stage failed.
    Failed(String),
    /// A newer initialize or user update superseded this one before it could publish.
    Superseded,
    /// Fresh loading was skipped.
    Skipped,
}

/// Identifies the current values source after a successful update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UpdateValuesSource {
    /// No usable values are currently available.
    NoValues,
    /// Values came from caller-provided initialize response bytes.
    Bootstrap,
    /// Values came from a configured cache source.
    Cache,
    /// Values came from a cluster leader's shared evaluation cache.
    ClusterLeader,
    /// Values came from a fresh network response.
    Network,
    /// Values stayed on the current snapshot after a no-change network response.
    NetworkNotModified,
    /// Values came from a caller-defined source.
    Custom(&'static str),
    /// No initialize or update has published values yet.
    Uninitialized,
}

impl UpdateValuesSource {
    pub(crate) fn from_evaluations_source(source: EvaluationsSource) -> Self {
        match source {
            EvaluationsSource::Network => Self::Network,
            EvaluationsSource::NetworkNotModified => Self::NetworkNotModified,
            EvaluationsSource::Cache => Self::Cache,
            EvaluationsSource::ClusterLeader => Self::ClusterLeader,
            EvaluationsSource::Bootstrap => Self::Bootstrap,
            EvaluationsSource::Custom(source) => Self::Custom(source),
            EvaluationsSource::NoValues => Self::NoValues,
            EvaluationsSource::Uninitialized => Self::Uninitialized,
        }
    }
}
