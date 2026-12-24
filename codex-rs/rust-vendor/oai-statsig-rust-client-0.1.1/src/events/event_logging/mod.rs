use std::sync::Arc;

use crate::events::event_logging::pending_exposures::PendingExposureStore;
use crate::internal::error_observer::impl_sdk_err_bindings;
use crate::internal::stable_id::StableIdResolver;
use crate::options::StatsigOptions;
use crate::{
    evaluations::evaluations_store::SharedClientState,
    events::event_logging::event_flush_coordinator::EventFlushCoordinator,
};

mod event_flush_coordinator;
pub(crate) mod event_flush_planner;
pub(crate) mod event_logger;
pub(crate) mod event_queue;
pub(crate) mod flush_timer;
mod handle;
mod pending_exposures;
mod shutdown;
mod worker;

pub(crate) use event_logger::EventLogger;
pub(crate) use handle::{EventLoggerHandle, WorkerCommand};

/// Worker state that owns event queueing, flushing, and shutdown handling.
pub(crate) struct EventLoggerWorker {
    options: Arc<StatsigOptions>,
    state: SharedClientState,
    stable_id: Arc<StableIdResolver>,
    flush_coordinator: EventFlushCoordinator,
    pending_expo_store: Arc<PendingExposureStore>,
}

impl EventLoggerWorker {
    /// Creates worker state before it is spawned with shared pending exposure storage.
    pub(crate) fn new_with_pending_exposures(
        sdk_key: &Arc<str>,
        session_id: &Arc<str>,
        options: &Arc<StatsigOptions>,
        state: &SharedClientState,
        stable_id: &Arc<StableIdResolver>,
        pending_expo_store: &Arc<PendingExposureStore>,
    ) -> Self {
        let flush_coordinator = EventFlushCoordinator::new(sdk_key, session_id, options);

        Self {
            options: Arc::clone(options),
            state: Arc::clone(state),
            stable_id: Arc::clone(stable_id),
            flush_coordinator,
            pending_expo_store: Arc::clone(pending_expo_store),
        }
    }
}

#[cfg(test)]
impl EventLoggerWorker {
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        options: &Arc<StatsigOptions>,
        state: &SharedClientState,
        stable_id: &Arc<StableIdResolver>,
    ) -> Self {
        let pending_expo_store = Arc::new(PendingExposureStore::new_for_options(options.as_ref()));
        let session_id = Arc::<str>::from("test-session-id");

        Self::new_with_pending_exposures(
            sdk_key,
            &session_id,
            options,
            state,
            stable_id,
            &pending_expo_store,
        )
    }
}

impl_sdk_err_bindings!(EventLoggerWorker, inherit = flush_coordinator);

#[cfg(test)]
mod __tests__;
