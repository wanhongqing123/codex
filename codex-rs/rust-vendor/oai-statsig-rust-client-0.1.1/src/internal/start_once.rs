use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::error::StatsigError;

const STATE_UNSTARTED: u8 = 0;
const STATE_STARTING: u8 = 1;
const STATE_STARTED: u8 = 2;

/// Retryable one-time initialization for shared startup paths.
pub(crate) struct StartOnce<T> {
    state: AtomicU8,
    value: OnceLock<T>,
}

struct StartGuard<'a> {
    finished: bool,
    state: &'a AtomicU8,
}

impl<T> StartOnce<T> {
    /// Creates an empty cell.
    pub(crate) const fn new() -> Self {
        Self {
            state: AtomicU8::new(STATE_UNSTARTED),
            value: OnceLock::new(),
        }
    }

    /// Returns the initialized value when startup has completed.
    pub(crate) fn get(&self) -> Option<&T> {
        self.value.get()
    }

    /// Returns the initialized value, retrying initialization after prior failures.
    ///
    /// Concurrent initialization attempts return [`StatsigError::AlreadyInitializing`].
    pub(crate) fn get_or_try_init(
        &self,
        init: impl FnOnce() -> Result<T, StatsigError>,
    ) -> Result<&T, StatsigError> {
        let mut init = Some(init);

        loop {
            match self.state.load(Ordering::Acquire) {
                STATE_STARTED => return self.started_value(),
                STATE_UNSTARTED => {
                    if self
                        .state
                        .compare_exchange(
                            STATE_UNSTARTED,
                            STATE_STARTING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_err()
                    {
                        continue;
                    }

                    let init = match init.take() {
                        Some(init) => init,
                        None => return Err(StatsigError::LogEventWorkerStart),
                    };
                    return self.initialize(init);
                }
                STATE_STARTING => return Err(StatsigError::AlreadyInitializing),
                _ => return Err(StatsigError::LogEventWorkerStart),
            }
        }
    }

    fn initialize(
        &self,
        init: impl FnOnce() -> Result<T, StatsigError>,
    ) -> Result<&T, StatsigError> {
        let mut guard = StartGuard::new(&self.state);
        let value = init()?;

        if self.value.set(value).is_err() {
            guard.mark_started();
            return self.started_value();
        }

        guard.mark_started();
        self.started_value()
    }

    fn started_value(&self) -> Result<&T, StatsigError> {
        match self.value.get() {
            Some(value) => Ok(value),
            None => Err(StatsigError::LogEventWorkerStart),
        }
    }
}

impl<'a> StartGuard<'a> {
    fn new(state: &'a AtomicU8) -> Self {
        Self {
            finished: false,
            state,
        }
    }

    fn mark_started(&mut self) {
        self.state.store(STATE_STARTED, Ordering::Release);
        self.finished = true;
    }
}

impl Drop for StartGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.state.store(STATE_UNSTARTED, Ordering::Release);
        }
    }
}
