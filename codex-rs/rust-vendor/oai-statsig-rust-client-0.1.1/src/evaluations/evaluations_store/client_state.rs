use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::LoadingStatus;
use crate::evaluations::source_info::EvaluationsSource;
use crate::user::StatsigUser;
use crate::user_internal::StatsigUserInternal;

use super::EvaluationsSnapshot;

/// Snapshot of the current Statsig user and evaluation data.
pub struct ClientState {
    pub(crate) generation: u64,
    pub(crate) user: Arc<StatsigUserInternal>,
    pub(crate) loading_status: LoadingStatus,
    pub(crate) snapshot: Arc<EvaluationsSnapshot>,
}

pub(crate) type SharedClientState = Arc<ArcSwap<ClientState>>;

impl Clone for ClientState {
    fn clone(&self) -> Self {
        // Keep this clone cheap; only clone Arcs and other lightweight snapshot data.
        Self {
            generation: self.generation,
            user: Arc::clone(&self.user),
            loading_status: self.loading_status,
            snapshot: Arc::clone(&self.snapshot),
        }
    }
}

impl ClientState {
    /// Current user associated with this snapshot.
    pub fn user(&self) -> &StatsigUser {
        self.user.inner()
    }

    /// Current loading status of the evaluation snapshot.
    pub fn loading_status(&self) -> LoadingStatus {
        self.loading_status
    }

    /// Number of feature gate decisions in this snapshot, or zero when no values are loaded.
    pub fn feature_gate_count(&self) -> usize {
        self.snapshot.gate_count()
    }

    /// Number of dynamic config entries, including experiments in the same collection.
    /// Returns zero when no values are loaded.
    pub fn dynamic_config_count(&self) -> usize {
        self.snapshot.dynamic_config_count()
    }

    pub(crate) fn shared(user: StatsigUserInternal) -> SharedClientState {
        Arc::new(ArcSwap::from_pointee(Self {
            generation: 0,
            user: Arc::new(user),
            loading_status: LoadingStatus::Uninitialized,
            snapshot: Arc::new(EvaluationsSnapshot::default()),
        }))
    }

    pub(crate) fn loading_for_user(user: Arc<StatsigUserInternal>, generation: u64) -> Self {
        Self {
            generation,
            user,
            loading_status: LoadingStatus::Loading,
            snapshot: Arc::new(
                EvaluationsSnapshot::default().with_source(EvaluationsSource::NoValues),
            ),
        }
    }

    pub(crate) fn loading_with_current_values(
        user: Arc<StatsigUserInternal>,
        snapshot: Arc<EvaluationsSnapshot>,
        generation: u64,
    ) -> Self {
        Self {
            generation,
            user,
            loading_status: LoadingStatus::Loading,
            snapshot,
        }
    }

    pub(crate) fn with_user_and_loaded_data(
        user: Arc<StatsigUserInternal>,
        snapshot: Arc<EvaluationsSnapshot>,
        generation: u64,
        loading_status: LoadingStatus,
    ) -> Self {
        Self {
            generation,
            user,
            loading_status,
            snapshot: Arc::clone(&snapshot),
        }
    }

    pub(crate) fn preserving_values_with_source(current: &Self, source: EvaluationsSource) -> Self {
        if !current.snapshot.has_update_payload() {
            return current.clone();
        }

        Self {
            generation: current.generation,
            user: Arc::clone(&current.user),
            loading_status: LoadingStatus::Ready,
            snapshot: Arc::new(current.snapshot.with_source(source)),
        }
    }

    pub(crate) fn finalized_no_values(current: &Self) -> Self {
        if current.snapshot.source_info().source() != EvaluationsSource::Uninitialized
            && current.snapshot.source_info().source() != EvaluationsSource::NoValues
        {
            return current.clone();
        }

        Self {
            generation: current.generation,
            user: Arc::clone(&current.user),
            loading_status: LoadingStatus::Ready,
            snapshot: Arc::new(current.snapshot.with_source(EvaluationsSource::NoValues)),
        }
    }

    pub(crate) fn ready_with_current_snapshot(current: &Self) -> Self {
        if current.loading_status == LoadingStatus::Ready {
            return current.clone();
        }

        Self {
            generation: current.generation,
            user: Arc::clone(&current.user),
            loading_status: LoadingStatus::Ready,
            snapshot: Arc::clone(&current.snapshot),
        }
    }
}
