use std::sync::atomic::{AtomicBool, Ordering};

use tracing::warn;

/// Shared lifecycle state for client shutdown checks.
pub(crate) struct ClientLifecycle {
    shutdown_started: AtomicBool,
}

impl ClientLifecycle {
    /// Creates lifecycle state for a newly constructed client.
    pub(crate) const fn new() -> Self {
        Self {
            shutdown_started: AtomicBool::new(false),
        }
    }

    /// Marks shutdown as started and returns true for the first caller.
    pub(crate) fn begin_shutdown(&self) -> bool {
        !self.shutdown_started.swap(true, Ordering::AcqRel)
    }

    /// Returns true once explicit or drop-driven shutdown has started.
    pub(crate) fn is_shutdown_started(&self) -> bool {
        self.shutdown_started.load(Ordering::Acquire)
    }

    /// Emits a warning for a post-shutdown call and returns true when shutdown has started.
    pub(crate) fn warn_after_shutdown(
        &self,
        operation: &'static str,
        outcome: &'static str,
    ) -> bool {
        if !self.is_shutdown_started() {
            return false;
        }

        warn!(
            operation,
            outcome, "Statsig client method called after shutdown"
        );
        true
    }
}

impl Default for ClientLifecycle {
    fn default() -> Self {
        Self::new()
    }
}
