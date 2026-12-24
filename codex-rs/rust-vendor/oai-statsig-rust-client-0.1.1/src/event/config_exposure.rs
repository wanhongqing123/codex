use std::sync::Arc;

use serde::{Serialize, Serializer};
use serde_json::Value;

use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::DynamicConfigEvaluation;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

use super::serde_helpers::{BoolString, DisplayString, LoggableUserRef, manual_exposure_value};
use super::{CONFIG_EXPOSURE_EVENT_NAME, ExposureTrigger};

#[cfg(test)]
pub(crate) struct ConfigExposureEventData<'a> {
    pub(crate) config: &'a str,
    pub(crate) rule_id: Option<&'a str>,
    pub(crate) rule_passed: Option<bool>,
    pub(crate) reason: &'a str,
    pub(crate) lcut: Option<u64>,
    pub(crate) received_at: Option<u64>,
    pub(crate) secondary_exposures: Vec<Value>,
}

pub(super) fn serialize_config_exposure<S>(
    user: &Arc<StatsigUserInternal>,
    name: &StatsigName,
    lookup: &EvaluationLookup<DynamicConfigEvaluation>,
    trigger: ExposureTrigger,
    time: u64,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let evaluation = lookup.evaluation.as_deref();
    let secondary_exposures = evaluation
        .map(|evaluation| evaluation.secondary_exposures.as_slice())
        .unwrap_or_default();

    ConfigExposureEvent {
        event_name: CONFIG_EXPOSURE_EVENT_NAME,
        user: LoggableUserRef(user.as_ref()),
        value: (),
        metadata: ConfigExposureMetadata {
            config: name.as_str(),
            rule_id: evaluation
                .and_then(|evaluation| evaluation.rule_id.as_deref())
                .unwrap_or_default(),
            rule_passed: evaluation
                .and_then(|evaluation| evaluation.passed)
                .map(BoolString),
            reason: lookup.details.reason(),
            lcut: lookup.details.lcut().map(DisplayString),
            received_at: lookup.details.received_at().map(DisplayString),
            bootstrap_metadata: lookup.details.bootstrap_metadata(),
            is_manual_exposure: manual_exposure_value(trigger),
        },
        secondary_exposures,
        time,
    }
    .serialize(serializer)
}

#[derive(Serialize)]
struct ConfigExposureEvent<'a> {
    #[serde(rename = "eventName")]
    event_name: &'static str,
    user: LoggableUserRef<'a>,
    value: (),
    metadata: ConfigExposureMetadata<'a>,
    #[serde(rename = "secondaryExposures")]
    secondary_exposures: &'a [Value],
    time: u64,
}

#[derive(Serialize)]
struct ConfigExposureMetadata<'a> {
    config: &'a str,
    #[serde(rename = "ruleID")]
    rule_id: &'a str,
    #[serde(rename = "rulePassed", skip_serializing_if = "Option::is_none")]
    rule_passed: Option<BoolString>,
    reason: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    lcut: Option<DisplayString<u64>>,
    #[serde(rename = "receivedAt", skip_serializing_if = "Option::is_none")]
    received_at: Option<DisplayString<u64>>,
    #[serde(rename = "bootstrapMetadata", skip_serializing_if = "Option::is_none")]
    bootstrap_metadata: Option<&'a crate::evaluations::source_info::BootstrapMetadata>,
    #[serde(rename = "isManualExposure", skip_serializing_if = "Option::is_none")]
    is_manual_exposure: Option<&'static str>,
}
