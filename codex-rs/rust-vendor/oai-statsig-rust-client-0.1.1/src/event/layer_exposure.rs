use std::sync::Arc;

use serde::{Serialize, Serializer};
use serde_json::Value;

use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::LayerEvaluation;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

use super::serde_helpers::{BoolString, DisplayString, LoggableUserRef, manual_exposure_value};
use super::{ExposureTrigger, LAYER_EXPOSURE_EVENT_NAME};

#[cfg(test)]
pub(crate) struct LayerExposureEventData {
    pub(crate) config: String,
    pub(crate) parameter_name: String,
    pub(crate) rule_id: Option<String>,
    pub(crate) allocated_experiment: Option<String>,
    pub(crate) is_explicit_parameter: bool,
    pub(crate) reason: String,
    pub(crate) lcut: Option<u64>,
    pub(crate) received_at: Option<u64>,
    pub(crate) secondary_exposures: Vec<Value>,
}

pub(super) fn serialize_layer_exposure<S>(
    user: &Arc<StatsigUserInternal>,
    name: &StatsigName,
    lookup: &EvaluationLookup<LayerEvaluation>,
    parameter_name: &StatsigName,
    trigger: ExposureTrigger,
    time: u64,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let evaluation = lookup.evaluation.as_deref();
    let parameter_name = parameter_name.as_str();
    let is_explicit_parameter = evaluation.is_some_and(|evaluation| {
        evaluation
            .explicit_parameters
            .iter()
            .any(|parameter| parameter == parameter_name)
    });
    let secondary_exposures = evaluation
        .map(|evaluation| {
            if is_explicit_parameter {
                evaluation.secondary_exposures.as_slice()
            } else {
                evaluation.undelegated_secondary_exposures.as_slice()
            }
        })
        .unwrap_or_default();

    LayerExposureEvent {
        event_name: LAYER_EXPOSURE_EVENT_NAME,
        user: LoggableUserRef(user.as_ref()),
        value: (),
        metadata: LayerExposureMetadata {
            config: name.as_str(),
            rule_id: evaluation
                .and_then(|evaluation| layer_rule_id(evaluation, parameter_name))
                .unwrap_or_default(),
            allocated_experiment: if is_explicit_parameter {
                evaluation
                    .and_then(|evaluation| evaluation.allocated_experiment_name.as_deref())
                    .unwrap_or_default()
            } else {
                ""
            },
            parameter_name,
            is_explicit_parameter: BoolString(is_explicit_parameter),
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

fn layer_rule_id<'a>(evaluation: &'a LayerEvaluation, parameter_name: &str) -> Option<&'a str> {
    evaluation
        .parameter_rule_ids
        .get(parameter_name)
        .map(String::as_str)
        .or(evaluation.rule_id.as_deref())
}

#[derive(Serialize)]
struct LayerExposureEvent<'a> {
    #[serde(rename = "eventName")]
    event_name: &'static str,
    user: LoggableUserRef<'a>,
    value: (),
    metadata: LayerExposureMetadata<'a>,
    #[serde(rename = "secondaryExposures")]
    secondary_exposures: &'a [Value],
    time: u64,
}

#[derive(Serialize)]
struct LayerExposureMetadata<'a> {
    config: &'a str,
    #[serde(rename = "ruleID")]
    rule_id: &'a str,
    #[serde(rename = "allocatedExperiment")]
    allocated_experiment: &'a str,
    #[serde(rename = "parameterName")]
    parameter_name: &'a str,
    #[serde(rename = "isExplicitParameter")]
    is_explicit_parameter: BoolString,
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
