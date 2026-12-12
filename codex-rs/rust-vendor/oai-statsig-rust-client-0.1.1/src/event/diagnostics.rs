use std::sync::Arc;

use serde::{Serialize, Serializer};

use crate::diagnostics::DiagnosticsMetadata;
use crate::user_internal::StatsigUserInternal;

use super::DIAGNOSTICS_EVENT_NAME;
use super::serde_helpers::LoggableUserRef;

pub(super) fn serialize_diagnostics<S>(
    user: &Arc<StatsigUserInternal>,
    metadata: &DiagnosticsMetadata,
    time: u64,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    DiagnosticsEvent {
        event_name: DIAGNOSTICS_EVENT_NAME,
        user: LoggableUserRef(user.as_ref()),
        value: (),
        metadata,
        time,
    }
    .serialize(serializer)
}

#[derive(Serialize)]
struct DiagnosticsEvent<'a> {
    #[serde(rename = "eventName")]
    event_name: &'static str,
    user: LoggableUserRef<'a>,
    value: (),
    metadata: &'a DiagnosticsMetadata,
    time: u64,
}
