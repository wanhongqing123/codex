use std::sync::Arc;

use crate::evaluations::evaluations_store::ClientState;
use crate::user_internal::StatsigUserInternal;

/// Identifies what triggered a client state update event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvaluationsUpdateTrigger {
    /// A call to [`crate::StatsigClient::initialize`].
    Initialize,
    /// A call to [`crate::StatsigClient::initialize_local`].
    InitializeLocal,
    /// A call to [`crate::StatsigClient::update_user`].
    UpdateUser,
    /// A call to [`crate::StatsigClient::update_user_local`].
    UpdateUserLocal,
}

impl EvaluationsUpdateTrigger {
    pub(crate) fn start_message(self) -> &'static str {
        match self {
            Self::Initialize => "initializing Statsig client",
            Self::InitializeLocal => "initializing Statsig client from local values",
            Self::UpdateUser => "updating Statsig user",
            Self::UpdateUserLocal => "updating Statsig user with local values",
        }
    }

    pub(crate) fn success_message(self) -> &'static str {
        match self {
            Self::Initialize => "Statsig client initialized",
            Self::InitializeLocal => "Statsig client initialized from local values",
            Self::UpdateUser => "Statsig user updated",
            Self::UpdateUserLocal => "Statsig user updated with local values",
        }
    }

    pub(crate) fn failure_message(self) -> &'static str {
        match self {
            Self::Initialize | Self::InitializeLocal => "Statsig client initialization failed",
            Self::UpdateUser => "Statsig user update failed",
            Self::UpdateUserLocal => "Statsig local evaluations update failed",
        }
    }
}

#[derive(Clone)]
pub(crate) enum EvaluationsUpdateTarget {
    CurrentUser,
    User { user: Arc<StatsigUserInternal> },
}

impl EvaluationsUpdateTarget {
    pub(crate) fn user(user: Arc<StatsigUserInternal>) -> Self {
        Self::User { user }
    }

    pub(super) fn resolve_for_state(
        &self,
        current: &ClientState,
    ) -> (Arc<StatsigUserInternal>, bool) {
        match self {
            Self::CurrentUser => (Arc::clone(&current.user), true),
            Self::User { user } => {
                let same_user = current.user.is_same_for_evaluation_as(user.as_ref());
                (Arc::clone(user), same_user)
            }
        }
    }
}
