use std::sync::Arc;

use serde::{Serialize, Serializer};
use serde_json::Value;

use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::FeatureGateEvaluation;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

use super::serde_helpers::{BoolString, DisplayString, LoggableUserRef, manual_exposure_value};
use super::{ExposureTrigger, GATE_EXPOSURE_EVENT_NAME};

pub(super) fn serialize_gate_exposure<S>(
    user: &Arc<StatsigUserInternal>,
    name: &StatsigName,
    lookup: &EvaluationLookup<FeatureGateEvaluation>,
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

    GateExposureEvent {
        event_name: GATE_EXPOSURE_EVENT_NAME,
        user: LoggableUserRef(user.as_ref()),
        value: (),
        metadata: GateExposureMetadata {
            gate: name.as_str(),
            gate_value: BoolString(evaluation.is_some_and(|evaluation| evaluation.value)),
            rule_id: evaluation
                .and_then(|evaluation| evaluation.rule_id.as_deref())
                .unwrap_or_default(),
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
struct GateExposureEvent<'a> {
    #[serde(rename = "eventName")]
    event_name: &'static str,
    user: LoggableUserRef<'a>,
    value: (),
    metadata: GateExposureMetadata<'a>,
    #[serde(rename = "secondaryExposures")]
    secondary_exposures: &'a [Value],
    time: u64,
}

#[derive(Serialize)]
struct GateExposureMetadata<'a> {
    gate: &'a str,
    #[serde(rename = "gateValue")]
    gate_value: BoolString,
    #[serde(rename = "ruleID")]
    rule_id: &'a str,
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
