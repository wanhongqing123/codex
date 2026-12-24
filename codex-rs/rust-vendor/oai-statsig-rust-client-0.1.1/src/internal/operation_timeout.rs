use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::time::Instant;

use crate::error::StatsigError;

pub(crate) const INITIALIZE_OPERATION: &str = "initialize";
pub(crate) const SHUTDOWN_OPERATION: &str = "shutdown";
pub(crate) const UPDATE_USER_OPERATION: &str = "update_user";

#[derive(Clone, Copy)]
pub(crate) struct OperationDeadline {
    deadline: Instant,
    operation: &'static str,
    timeout: Duration,
}

impl OperationDeadline {
    pub(crate) fn new(operation: &'static str, timeout: Duration) -> Self {
        Self {
            deadline: Instant::now() + timeout,
            operation,
            timeout,
        }
    }

    pub(crate) fn instant(self) -> Instant {
        self.deadline
    }

    pub(crate) fn operation(self) -> &'static str {
        self.operation
    }

    pub(crate) fn timeout(self) -> Duration {
        self.timeout
    }

    pub(crate) fn timeout_error(self) -> StatsigError {
        StatsigError::OperationTimeout {
            operation: self.operation,
            timeout: self.timeout,
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct OperationCancelSignal {
    cancelled: Arc<AtomicBool>,
}

impl OperationCancelSignal {
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub(crate) fn check(&self, deadline: OperationDeadline) -> Result<(), StatsigError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(deadline.timeout_error());
        }

        Ok(())
    }
}
