use std::fmt;

use serde::{Serialize, Serializer};

use crate::user_internal::StatsigUserInternal;

use super::ExposureTrigger;

pub(super) fn manual_exposure_value(trigger: ExposureTrigger) -> Option<&'static str> {
    trigger.is_manual().then_some("true")
}

pub(super) struct LoggableUserRef<'a>(pub(super) &'a StatsigUserInternal);

impl Serialize for LoggableUserRef<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.for_logging().serialize(serializer)
    }
}

pub(super) struct BoolString(pub(super) bool);

impl Serialize for BoolString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(if self.0 { "true" } else { "false" })
    }
}

pub(super) struct DisplayString<T>(pub(super) T);

impl<T> Serialize for DisplayString<T>
where
    T: fmt::Display,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(&self.0)
    }
}
