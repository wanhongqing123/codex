use std::time::{Duration, Instant};

const DEFAULT_BACKGROUND_TICK_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_MINIMUM_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_MAXIMUM_FLUSH_INTERVAL: Duration = Duration::from_secs(60);

/// Tracks scheduled flush cooldown and retry backoff.
#[derive(Debug)]
pub(crate) struct FlushTimer {
    settings: FlushTimerSettings,
    current_flush_interval: Duration,
    last_scheduled_flush_attempt_time: Instant,
}

impl FlushTimer {
    /// Starts a timer with the minimum flush interval active.
    pub(crate) fn new(settings: FlushTimerSettings) -> Self {
        Self {
            settings,
            current_flush_interval: settings.minimum_flush_interval,
            last_scheduled_flush_attempt_time: Instant::now(),
        }
    }

    /// Returns the worker wake-up interval used to check scheduled flush eligibility.
    pub(crate) fn background_tick_interval(&self) -> Duration {
        self.settings.background_tick_interval
    }

    /// Returns the current scheduled-flush cooldown interval.
    pub(crate) fn current_flush_interval(&self) -> Duration {
        self.current_flush_interval
    }

    /// Returns whether limit-based flushes are allowed under the current backoff.
    pub(crate) fn limit_flush_is_eligible(&self) -> bool {
        self.current_flush_interval <= self.settings.minimum_flush_interval
    }

    /// Returns whether a scheduled flush can run at the provided time.
    pub(crate) fn scheduled_flush_state(&self, now: Instant) -> ScheduledFlushTimerState {
        let elapsed = now.duration_since(self.last_scheduled_flush_attempt_time);
        if elapsed <= self.current_flush_interval {
            return ScheduledFlushTimerState::Cooldown;
        }

        ScheduledFlushTimerState::Ready {
            maximum_interval_elapsed: elapsed > self.settings.maximum_flush_interval,
        }
    }

    /// Records that a scheduled flush was attempted at the provided time.
    pub(crate) fn record_scheduled_flush_attempt(&mut self, now: Instant) {
        self.last_scheduled_flush_attempt_time = now;
    }

    /// Doubles the current flush interval up to the configured maximum.
    pub(crate) fn record_retryable_failure(&mut self) {
        self.current_flush_interval = self
            .current_flush_interval
            .saturating_mul(2)
            .min(self.settings.maximum_flush_interval);
    }

    /// Halves the current flush interval down to the configured minimum.
    pub(crate) fn record_successful_background_flush(&mut self) {
        self.current_flush_interval = self
            .current_flush_interval
            .div_f64(2.0)
            .max(self.settings.minimum_flush_interval);
    }
}

#[cfg(test)]
impl FlushTimer {
    pub(crate) fn force_scheduled_elapsed_for_test(&mut self, elapsed: Duration) {
        if let Some(instant) = Instant::now().checked_sub(elapsed) {
            self.last_scheduled_flush_attempt_time = instant;
        }
    }
}

/// Settings that control event flush scheduling and backoff bounds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FlushTimerSettings {
    background_tick_interval: Duration,
    minimum_flush_interval: Duration,
    maximum_flush_interval: Duration,
}

impl FlushTimerSettings {
    /// Creates settings with production defaults.
    pub(crate) fn new() -> Self {
        Self {
            background_tick_interval: DEFAULT_BACKGROUND_TICK_INTERVAL,
            minimum_flush_interval: DEFAULT_MINIMUM_FLUSH_INTERVAL,
            maximum_flush_interval: DEFAULT_MAXIMUM_FLUSH_INTERVAL,
        }
    }
}

#[cfg(test)]
impl FlushTimerSettings {
    pub(crate) fn background_tick_interval(&self) -> Duration {
        self.background_tick_interval
    }

    pub(crate) fn minimum_flush_interval(&self) -> Duration {
        self.minimum_flush_interval
    }

    pub(crate) fn maximum_flush_interval(&self) -> Duration {
        self.maximum_flush_interval
    }

    pub(crate) fn new_for_test(
        background_tick_interval: Duration,
        minimum_flush_interval: Duration,
        maximum_flush_interval: Duration,
    ) -> Self {
        Self {
            background_tick_interval,
            minimum_flush_interval,
            maximum_flush_interval,
        }
        .clamp()
    }

    pub(crate) fn with_background_tick_interval(mut self, interval: Duration) -> Self {
        self.background_tick_interval = interval;
        self.clamp()
    }

    pub(crate) fn with_minimum_flush_interval(mut self, interval: Duration) -> Self {
        self.minimum_flush_interval = interval;
        self.clamp()
    }

    pub(crate) fn with_maximum_flush_interval(mut self, interval: Duration) -> Self {
        self.maximum_flush_interval = interval;
        self.clamp()
    }

    fn clamp(mut self) -> Self {
        self.background_tick_interval = self.background_tick_interval.max(Duration::from_millis(1));
        self.minimum_flush_interval = self.minimum_flush_interval.max(Duration::from_millis(1));
        self.maximum_flush_interval = self.maximum_flush_interval.max(self.minimum_flush_interval);
        self
    }
}

/// Scheduled-flush readiness at a point in time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScheduledFlushTimerState {
    Cooldown,
    Ready { maximum_interval_elapsed: bool },
}
