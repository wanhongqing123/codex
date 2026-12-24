use tokio::sync::mpsc;
use tracing::debug;

use crate::StatsigEvent;
use crate::error::StatsigError;
use crate::events::event_logging::event_flush_planner::EventFlush;
use crate::internal::error_observer::sdk_err;

use super::EventLoggerWorker;
use super::event_flush_coordinator::EventFlushCompletion;

impl EventLoggerWorker {
    /// Attempts to flush all retained events before shutdown completes.
    pub(crate) async fn flush_events_for_shutdown(&mut self) -> Result<(), StatsigError> {
        self.drain_pending_events_into_queue();
        let stable_id = self.refresh_stable_id_from_current_user().await;

        match self
            .flush_coordinator
            .event_flush_planner
            .start_shutdown_flush(stable_id)
        {
            EventFlush::Disabled {
                dropped_event_count,
            } => {
                debug!(
                    dropped_event_count,
                    "Statsig event logging disabled during shutdown"
                );
                Ok(())
            }
            EventFlush::Empty => Ok(()),
            EventFlush::Flushing(flush) => match flush.await {
                Ok(event_count) => {
                    debug!(event_count, "Statsig events flushed during shutdown");
                    Ok(())
                }
                Err(failed) => {
                    let failure = self
                        .flush_coordinator
                        .event_flush_planner
                        .complete_failed_shutdown_flush(*failed);
                    if failure.unflushed_events.is_empty() {
                        return Err(failure.error);
                    }

                    sdk_err!(
                        bind = self,
                        statsig_error = failure.error,
                        extra = {
                            "eventCount" => failure.unflushed_events.len(),
                        };
                        event_count = failure.unflushed_events.len(),
                        "failed to flush Statsig events during shutdown; attempting to store undelivered events"
                    );
                    self.store_shutdown_events(failure.unflushed_events).await
                }
            },
        }
    }

    /// Cancels active flushes and stores all remaining events for a later session.
    pub(crate) async fn store_pending_events_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) -> Result<(), StatsigError> {
        let events = self
            .abort_event_flushes_and_take_events_for_shutdown(event_flush_rx)
            .await;
        self.store_shutdown_events(events).await
    }

    /// Cancels active flushes and drops all remaining events.
    pub(crate) async fn drop_pending_events_for_shutdown(
        &mut self,
        event_flush_rx: &mut mpsc::Receiver<EventFlushCompletion>,
    ) {
        let dropped_event_count = self
            .abort_event_flushes_and_drop_events_for_shutdown(event_flush_rx)
            .await;
        if dropped_event_count == 0 {
            return;
        }

        debug!(
            dropped_event_count,
            "dropping queued Statsig events during shutdown"
        );
    }

    /// Stores shutdown events through the configured event logging adapter.
    async fn store_shutdown_events(&self, events: Vec<StatsigEvent>) -> Result<(), StatsigError> {
        if events.is_empty() {
            return Ok(());
        }

        let event_count = events.len();
        let stable_id = self.refresh_stable_id_from_current_user().await;
        self.flush_coordinator
            .event_flush_planner
            .store_undelivered_batch(stable_id.as_ref(), &events)
            .await?;
        debug!(
            event_count,
            "stored Statsig shutdown events for a later session"
        );

        Ok(())
    }
}
