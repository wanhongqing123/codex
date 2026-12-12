use ahash::AHashMap;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use crate::statsig_name::StatsigName;

use super::NON_EXPOSED_CHECKS_EVENT_NAME;

pub(super) fn serialize_non_exposed_checks<S>(
    checks: &AHashMap<StatsigName, usize>,
    time: u64,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    NonExposedChecksEvent {
        event_name: NON_EXPOSED_CHECKS_EVENT_NAME,
        user: (),
        metadata: NonExposedChecksMetadata {
            checks: NonExposedChecksMap { checks },
        },
        time,
    }
    .serialize(serializer)
}

#[derive(Serialize)]
struct NonExposedChecksEvent<'a> {
    #[serde(rename = "eventName")]
    event_name: &'static str,
    user: (),
    metadata: NonExposedChecksMetadata<'a>,
    time: u64,
}

#[derive(Serialize)]
struct NonExposedChecksMetadata<'a> {
    checks: NonExposedChecksMap<'a>,
}

struct NonExposedChecksMap<'a> {
    checks: &'a AHashMap<StatsigName, usize>,
}

impl Serialize for NonExposedChecksMap<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.checks.len()))?;
        for (name, count) in self.checks {
            map.serialize_entry(name.as_str(), &(*count as u64))?;
        }
        map.end()
    }
}
