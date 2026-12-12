use serde::Serialize;

use crate::StatsigEvent;
use crate::error::StatsigError;

use super::EventDeliveryRequest;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LogEventRequest<'a> {
    events: &'a [StatsigEvent],
    statsig_metadata: StatsigMetadata<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatsigMetadata<'a> {
    sdk_type: &'static str,
    sdk_version: &'a str,
    #[serde(rename = "sessionID")]
    session_id: &'a str,
    #[serde(rename = "stableID")]
    stable_id: &'a str,
    flush_type: &'static str,
    flushing_interval_ms: u128,
    batch_size: usize,
    max_pending_batches: usize,
}

pub(super) fn serialize_event_logging_payload(
    request: &EventDeliveryRequest<'_>,
) -> Result<Vec<u8>, StatsigError> {
    let payload = LogEventRequest {
        events: request.events,
        statsig_metadata: StatsigMetadata {
            sdk_type: "rust-client",
            sdk_version: env!("CARGO_PKG_VERSION"),
            session_id: request.session_id,
            stable_id: request.stable_id,
            flush_type: request.flush_type,
            flushing_interval_ms: request.flushing_interval.as_millis(),
            batch_size: request.options.event_logging.batch_size,
            max_pending_batches: request.options.event_logging.max_pending_batches,
        },
    };

    Ok(serde_json::to_vec(&payload)?)
}
