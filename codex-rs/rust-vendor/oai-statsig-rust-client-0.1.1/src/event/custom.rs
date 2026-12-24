use std::sync::Arc;

use serde::{Serialize, Serializer};
use serde_json::Value;

use crate::user_internal::StatsigUserInternal;

use super::serde_helpers::LoggableUserRef;
use super::{EventMetadata, StatsigEventUser, current_time_ms};

/// Custom event payload queued through [`crate::StatsigClient::log_event`].
///
/// Events may include a scalar value and string metadata. The event is attached
/// to the client’s current user at queue time.
#[derive(Clone, Debug, PartialEq)]
pub struct LogEvent {
    pub(crate) event_name: String,
    pub(crate) value: Option<LogEventValue>,
    pub(crate) metadata: Option<EventMetadata>,
}

impl LogEvent {
    /// Creates an event with no value or metadata.
    pub fn new(event_name: impl Into<String>) -> Self {
        Self {
            event_name: event_name.into(),
            value: None,
            metadata: None,
        }
    }

    /// Adds a scalar value to the event payload.
    pub fn with_value(mut self, value: impl Into<LogEventValue>) -> Self {
        self.value = Some(value.into());
        self
    }

    /// Replaces event metadata with string key-value pairs.
    pub fn with_metadata<I, K, V>(mut self, metadata: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.metadata =
            Some(EventMetadata::from_iter(metadata.into_iter().map(
                |(key, value)| (key.into(), Value::String(value.into())),
            )));
        self
    }

    /// Event name sent in the event payload.
    pub fn event_name(&self) -> &str {
        &self.event_name
    }

    fn into_payload_parts(self) -> (String, Option<Value>, Option<EventMetadata>) {
        let value = self.value.map(LogEventValue::into_json);
        (self.event_name, value, self.metadata)
    }
}

impl From<String> for LogEvent {
    fn from(event_name: String) -> Self {
        Self::new(event_name)
    }
}

impl From<&str> for LogEvent {
    fn from(event_name: &str) -> Self {
        Self::new(event_name)
    }
}

/// Scalar value accepted by Statsig custom events.
///
/// Strings and numeric primitives convert into this type.
#[derive(Clone, Debug, PartialEq)]
pub struct LogEventValue {
    value: Value,
}

impl LogEventValue {
    fn into_json(self) -> Value {
        self.value
    }
}

impl From<String> for LogEventValue {
    fn from(value: String) -> Self {
        Self {
            value: Value::String(value),
        }
    }
}

impl From<&str> for LogEventValue {
    fn from(value: &str) -> Self {
        Self::from(value.to_string())
    }
}

macro_rules! impl_integer_log_event_value {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for LogEventValue {
                fn from(value: $ty) -> Self {
                    Self {
                        value: Value::from(value),
                    }
                }
            }
        )*
    };
}

impl_integer_log_event_value!(i8, i16, i32, i64, u8, u16, u32, u64);

impl From<isize> for LogEventValue {
    fn from(value: isize) -> Self {
        Self {
            value: Value::from(value as i64),
        }
    }
}

impl From<usize> for LogEventValue {
    fn from(value: usize) -> Self {
        Self {
            value: Value::from(value as u64),
        }
    }
}

impl From<f32> for LogEventValue {
    fn from(value: f32) -> Self {
        Self::from(value as f64)
    }
}

impl From<f64> for LogEventValue {
    fn from(value: f64) -> Self {
        Self {
            value: Value::from(value),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct CustomStatsigEvent {
    pub(super) event_name: String,
    pub(super) user: Arc<StatsigUserInternal>,
    pub(super) value: Option<Value>,
    pub(super) metadata: Option<EventMetadata>,
    pub(super) time: u64,
}

impl CustomStatsigEvent {
    pub(super) fn from_log_event(user: impl Into<StatsigEventUser>, event: LogEvent) -> Self {
        let (event_name, value, metadata) = event.into_payload_parts();

        Self {
            event_name,
            user: user.into().into_arc(),
            value,
            metadata,
            time: current_time_ms(),
        }
    }
}

pub(super) fn serialize_custom_event<S>(
    event: &CustomStatsigEvent,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    CustomStatsigEventRef {
        event_name: event.event_name.as_str(),
        user: LoggableUserRef(event.user.as_ref()),
        value: event.value.as_ref(),
        metadata: event.metadata.as_ref(),
        time: event.time,
    }
    .serialize(serializer)
}

#[derive(Serialize)]
struct CustomStatsigEventRef<'a> {
    #[serde(rename = "eventName")]
    event_name: &'a str,
    user: LoggableUserRef<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<&'a EventMetadata>,
    time: u64,
}
