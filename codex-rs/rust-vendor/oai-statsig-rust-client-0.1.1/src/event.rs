use ahash::AHashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::diagnostics::DiagnosticsMetadata;
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, LayerEvaluation,
};
use crate::options::ExposureLoggingMode;
use crate::statsig_name::StatsigName;
#[cfg(test)]
use crate::user::StatsigUser;
use crate::user_internal::StatsigUserInternal;

mod config_exposure;
mod custom;
mod diagnostics;
mod gate_exposure;
mod layer_exposure;
mod non_exposed_checks;
mod serde_helpers;

#[cfg(test)]
pub(crate) use config_exposure::ConfigExposureEventData;
use config_exposure::serialize_config_exposure;
use custom::{CustomStatsigEvent, serialize_custom_event};
pub use custom::{LogEvent, LogEventValue};
use diagnostics::serialize_diagnostics;
use gate_exposure::serialize_gate_exposure;
#[cfg(test)]
pub(crate) use layer_exposure::LayerExposureEventData;
use layer_exposure::serialize_layer_exposure;
use non_exposed_checks::serialize_non_exposed_checks;

const GATE_EXPOSURE_EVENT_NAME: &str = "statsig::gate_exposure";
const CONFIG_EXPOSURE_EVENT_NAME: &str = "statsig::config_exposure";
const LAYER_EXPOSURE_EVENT_NAME: &str = "statsig::layer_exposure";
const NON_EXPOSED_CHECKS_EVENT_NAME: &str = "statsig::non_exposed_checks";
const DIAGNOSTICS_EVENT_NAME: &str = "statsig::diagnostics";

type EventMetadata = Map<String, Value>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExposureTrigger {
    Auto(ExposureLoggingMode),
    Manual,
}

impl ExposureTrigger {
    pub(crate) fn should_record_exposure(self) -> bool {
        matches!(self, Self::Manual | Self::Auto(ExposureLoggingMode::Auto))
    }

    fn is_manual(self) -> bool {
        self == Self::Manual
    }
}

/// Event payload passed to event logging adapter stages.
///
/// Custom events retain caller-provided payload data. SDK-generated exposure
/// events retain shared evaluation handles and serialize from those handles when
/// a delivery or backlog sink serializes the event.
#[derive(Clone, Debug)]
pub struct StatsigEvent {
    kind: StatsigEventKind,
}

#[derive(Clone, Debug)]
enum StatsigEventKind {
    Custom(CustomStatsigEvent),
    GateExposure {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    },
    DynamicConfigExposure {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    },
    ExperimentExposure {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    },
    LayerExposure {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<LayerEvaluation>,
        parameter_name: StatsigName,
        trigger: ExposureTrigger,
        time: u64,
    },
    NonExposedChecks {
        checks: AHashMap<StatsigName, usize>,
        time: u64,
    },
    Diagnostics {
        user: Arc<StatsigUserInternal>,
        metadata: Box<DiagnosticsMetadata>,
        time: u64,
    },
    Serialized(Value),
}

#[derive(Clone)]
pub(crate) enum QueuedEvent {
    Custom {
        user: Arc<StatsigUserInternal>,
        event: LogEvent,
    },
    Diagnostics {
        user: Arc<StatsigUserInternal>,
        metadata: Box<DiagnosticsMetadata>,
    },
}

pub(crate) struct StatsigEventUser {
    user: Arc<StatsigUserInternal>,
}

impl StatsigEventUser {
    fn into_arc(self) -> Arc<StatsigUserInternal> {
        self.user
    }
}

impl From<Arc<StatsigUserInternal>> for StatsigEventUser {
    fn from(user: Arc<StatsigUserInternal>) -> Self {
        Self { user }
    }
}

impl From<StatsigUserInternal> for StatsigEventUser {
    fn from(user: StatsigUserInternal) -> Self {
        Self {
            user: Arc::new(user),
        }
    }
}

impl StatsigEvent {
    pub(crate) fn event_name(&self) -> &str {
        match &self.kind {
            StatsigEventKind::Custom(event) => &event.event_name,
            StatsigEventKind::GateExposure { .. } => GATE_EXPOSURE_EVENT_NAME,
            StatsigEventKind::DynamicConfigExposure { .. }
            | StatsigEventKind::ExperimentExposure { .. } => CONFIG_EXPOSURE_EVENT_NAME,
            StatsigEventKind::LayerExposure { .. } => LAYER_EXPOSURE_EVENT_NAME,
            StatsigEventKind::NonExposedChecks { .. } => NON_EXPOSED_CHECKS_EVENT_NAME,
            StatsigEventKind::Diagnostics { .. } => DIAGNOSTICS_EVENT_NAME,
            StatsigEventKind::Serialized(value) => value["eventName"]
                .as_str()
                .unwrap_or("statsig::unknown_event"),
        }
    }

    pub(crate) fn from_log_event(user: &Arc<StatsigUserInternal>, event: LogEvent) -> Self {
        Self::custom(Arc::clone(user), event)
    }

    pub(crate) fn from_gate_exposure(
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    ) -> Self {
        Self {
            kind: StatsigEventKind::GateExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            },
        }
    }

    pub(crate) fn from_dynamic_config_exposure(
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    ) -> Self {
        Self {
            kind: StatsigEventKind::DynamicConfigExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            },
        }
    }

    pub(crate) fn from_experiment_exposure(
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time: u64,
    ) -> Self {
        Self {
            kind: StatsigEventKind::ExperimentExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            },
        }
    }

    pub(crate) fn from_layer_parameter_exposure(
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<LayerEvaluation>,
        parameter_name: StatsigName,
        trigger: ExposureTrigger,
        time: u64,
    ) -> Self {
        Self {
            kind: StatsigEventKind::LayerExposure {
                user,
                name,
                lookup,
                parameter_name,
                trigger,
                time,
            },
        }
    }

    pub(crate) fn custom(user: impl Into<StatsigEventUser>, event: LogEvent) -> Self {
        Self {
            kind: StatsigEventKind::Custom(CustomStatsigEvent::from_log_event(user, event)),
        }
    }

    pub(crate) fn non_exposed_checks(checks: AHashMap<StatsigName, usize>) -> Self {
        Self {
            kind: StatsigEventKind::NonExposedChecks {
                checks,
                time: current_time_ms(),
            },
        }
    }
}

impl QueuedEvent {
    pub(crate) fn from_log_event(user: &Arc<StatsigUserInternal>, event: LogEvent) -> Self {
        Self::Custom {
            user: Arc::clone(user),
            event,
        }
    }

    pub(crate) fn from_diagnostics(
        user: &Arc<StatsigUserInternal>,
        metadata: DiagnosticsMetadata,
    ) -> Self {
        Self::Diagnostics {
            user: Arc::clone(user),
            metadata: Box::new(metadata),
        }
    }

    pub(crate) fn into_statsig_event(self) -> StatsigEvent {
        match self {
            Self::Custom { user, event } => StatsigEvent::from_log_event(&user, event),
            Self::Diagnostics { user, metadata } => StatsigEvent {
                kind: StatsigEventKind::Diagnostics {
                    user,
                    metadata,
                    time: current_time_ms(),
                },
            },
        }
    }
}

impl Serialize for StatsigEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match &self.kind {
            StatsigEventKind::Custom(event) => serialize_custom_event(event, serializer),
            StatsigEventKind::GateExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            } => serialize_gate_exposure(user, name, lookup, *trigger, *time, serializer),
            StatsigEventKind::DynamicConfigExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            }
            | StatsigEventKind::ExperimentExposure {
                user,
                name,
                lookup,
                trigger,
                time,
            } => serialize_config_exposure(user, name, lookup, *trigger, *time, serializer),
            StatsigEventKind::LayerExposure {
                user,
                name,
                lookup,
                parameter_name,
                trigger,
                time,
            } => serialize_layer_exposure(
                user,
                name,
                lookup,
                parameter_name,
                *trigger,
                *time,
                serializer,
            ),
            StatsigEventKind::NonExposedChecks { checks, time } => {
                serialize_non_exposed_checks(checks, *time, serializer)
            }
            StatsigEventKind::Diagnostics {
                user,
                metadata,
                time,
            } => serialize_diagnostics(user, metadata, *time, serializer),
            StatsigEventKind::Serialized(value) => value.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for StatsigEvent {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Self {
            kind: StatsigEventKind::Serialized(Value::deserialize(deserializer)?),
        })
    }
}

pub(crate) fn current_time_ms() -> u64 {
    system_time_ms(SystemTime::now())
}

#[cfg(test)]
impl From<StatsigUser> for StatsigEventUser {
    fn from(user: StatsigUser) -> Self {
        Self {
            user: Arc::new(StatsigUserInternal::new("", user, None)),
        }
    }
}

#[cfg(test)]
impl StatsigEvent {
    pub(crate) fn diagnostics(
        user: impl Into<StatsigEventUser>,
        metadata: DiagnosticsMetadata,
    ) -> Self {
        Self {
            kind: StatsigEventKind::Diagnostics {
                user: user.into().into_arc(),
                metadata: Box::new(metadata),
                time: current_time_ms(),
            },
        }
    }

    pub(crate) fn with_time(mut self, time: u64) -> Self {
        match &mut self.kind {
            StatsigEventKind::Custom(event) => event.time = time,
            StatsigEventKind::GateExposure {
                time: event_time, ..
            }
            | StatsigEventKind::DynamicConfigExposure {
                time: event_time, ..
            }
            | StatsigEventKind::ExperimentExposure {
                time: event_time, ..
            }
            | StatsigEventKind::LayerExposure {
                time: event_time, ..
            }
            | StatsigEventKind::NonExposedChecks {
                time: event_time, ..
            }
            | StatsigEventKind::Diagnostics {
                time: event_time, ..
            } => *event_time = time,
            StatsigEventKind::Serialized(value) => {
                if let Some(object) = value.as_object_mut() {
                    object.insert("time".to_string(), Value::from(time));
                }
            }
        }
        self
    }

    pub(crate) fn gate_exposure(
        user: impl Into<StatsigEventUser>,
        gate: &str,
        gate_value: bool,
        rule_id: Option<&str>,
        reason: &str,
        lcut: Option<u64>,
        received_at: Option<u64>,
    ) -> Self {
        let user = user.into().into_arc();
        let mut metadata = serde_json::json!({
            "gate": gate,
            "gateValue": if gate_value { "true" } else { "false" },
            "ruleID": rule_id.unwrap_or_default(),
            "reason": reason,
        });
        insert_optional_metadata_string(&mut metadata, "lcut", lcut);
        insert_optional_metadata_string(&mut metadata, "receivedAt", received_at);

        Self {
            kind: StatsigEventKind::Serialized(serde_json::json!({
                "eventName": GATE_EXPOSURE_EVENT_NAME,
                "user": user.for_logging(),
                "value": Value::Null,
                "metadata": metadata,
                "secondaryExposures": [],
                "time": current_time_ms(),
            })),
        }
    }

    pub(crate) fn config_exposure(
        user: impl Into<StatsigEventUser>,
        exposure: ConfigExposureEventData<'_>,
    ) -> Self {
        let user = user.into().into_arc();
        let mut metadata = serde_json::json!({
            "config": exposure.config,
            "ruleID": exposure.rule_id.unwrap_or_default(),
            "reason": exposure.reason,
        });
        insert_optional_metadata_string(&mut metadata, "lcut", exposure.lcut);
        if let Some(rule_passed) = exposure.rule_passed
            && let Some(metadata) = metadata.as_object_mut()
        {
            metadata.insert(
                "rulePassed".to_string(),
                Value::String(rule_passed.to_string()),
            );
        }
        insert_optional_metadata_string(&mut metadata, "receivedAt", exposure.received_at);

        Self {
            kind: StatsigEventKind::Serialized(serde_json::json!({
                "eventName": CONFIG_EXPOSURE_EVENT_NAME,
                "user": user.for_logging(),
                "value": Value::Null,
                "metadata": metadata,
                "secondaryExposures": exposure.secondary_exposures,
                "time": current_time_ms(),
            })),
        }
    }

    pub(crate) fn layer_exposure(
        user: impl Into<StatsigEventUser>,
        exposure: LayerExposureEventData,
    ) -> Self {
        let user = user.into().into_arc();
        let mut metadata = serde_json::json!({
            "config": exposure.config,
            "ruleID": exposure.rule_id.as_deref().unwrap_or_default(),
            "allocatedExperiment": exposure.allocated_experiment.as_deref().unwrap_or_default(),
            "parameterName": exposure.parameter_name,
            "isExplicitParameter": exposure.is_explicit_parameter.to_string(),
            "reason": exposure.reason,
        });
        insert_optional_metadata_string(&mut metadata, "lcut", exposure.lcut);
        insert_optional_metadata_string(&mut metadata, "receivedAt", exposure.received_at);

        Self {
            kind: StatsigEventKind::Serialized(serde_json::json!({
                "eventName": LAYER_EXPOSURE_EVENT_NAME,
                "user": user.for_logging(),
                "value": Value::Null,
                "metadata": metadata,
                "secondaryExposures": exposure.secondary_exposures,
                "time": current_time_ms(),
            })),
        }
    }
}

#[cfg(test)]
fn insert_optional_metadata_string(metadata: &mut Value, key: &str, value: Option<u64>) {
    let Some(value) = value else {
        return;
    };
    let Some(metadata) = metadata.as_object_mut() else {
        return;
    };

    metadata.insert(key.to_string(), Value::String(value.to_string()));
}

fn system_time_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}
