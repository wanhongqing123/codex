use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use ahash::AHashMap;
use serde::de::{self, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::internal::hashing::djb2_u32;
use crate::options::InitializeHashAlgorithm;
use crate::user::StatsigUser;

use super::JsonObject;

#[derive(Debug, Deserialize)]
pub(crate) struct InitializeResponseData {
    #[serde(deserialize_with = "deserialize_has_updates_true")]
    has_updates: bool,
    #[serde(default)]
    hash_used: InitializeHashAlgorithm,
    #[serde(default)]
    pub(crate) time: Option<u64>,
    #[serde(default)]
    pub(crate) derived_fields: JsonObject,
    #[serde(default)]
    pub(crate) full_checksum: Option<String>,
    #[serde(default)]
    pub(crate) user: Option<Arc<StatsigUser>>,
    #[serde(default, rename = "sdkInfo")]
    pub(crate) sdk_info: Option<Arc<JsonObject>>,
    #[serde(deserialize_with = "deserialize_dynamic_config_evaluations")]
    pub(crate) dynamic_configs: IndexedEvaluations<DynamicConfigEvaluation>,
    #[serde(deserialize_with = "deserialize_feature_gate_evaluations")]
    pub(crate) feature_gates: IndexedEvaluations<FeatureGateEvaluation>,
    #[serde(deserialize_with = "deserialize_layer_evaluations")]
    pub(crate) layer_configs: IndexedEvaluations<LayerEvaluation>,
    #[serde(default, deserialize_with = "deserialize_parameter_store_configs")]
    pub(crate) param_stores: IndexedEvaluations<ParameterStoreConfig>,
}

impl InitializeResponseData {
    pub(crate) fn has_updates(&self) -> bool {
        self.has_updates
    }

    pub(crate) fn hash_used(&self) -> InitializeHashAlgorithm {
        self.hash_used
    }

    pub(crate) fn lcut(&self) -> Option<u64> {
        self.time
    }

    pub(crate) fn since_time(&self) -> Option<u64> {
        self.time
    }

    pub(crate) fn derived_fields(&self) -> Option<&JsonObject> {
        if self.derived_fields.is_empty() {
            return None;
        }

        Some(&self.derived_fields)
    }

    pub(crate) fn full_checksum(&self) -> Option<&str> {
        self.full_checksum.as_deref()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct IndexedEvaluations<T> {
    by_name: AHashMap<Arc<str>, Arc<T>>,
    by_djb2_hash: AHashMap<u32, Arc<T>>,
}

impl<T> IndexedEvaluations<T> {
    pub(crate) fn get_by_name(&self, name: &str) -> Option<Arc<T>> {
        self.by_name.get(name).map(Arc::clone)
    }

    pub(crate) fn get_by_name_or_hash(&self, name: &str) -> Option<Arc<T>> {
        self.by_name
            .get(name)
            .or_else(|| self.by_djb2_hash.get(&djb2_u32(name)))
            .map(Arc::clone)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            by_name: AHashMap::with_capacity(capacity),
            by_djb2_hash: AHashMap::with_capacity(capacity),
        }
    }

    fn insert(&mut self, name: String, evaluation: Arc<T>) {
        let hash = name.parse::<u32>().ok();
        let name = Arc::<str>::from(name);

        if let Some(hash) = hash {
            self.by_djb2_hash.insert(hash, Arc::clone(&evaluation));
        }

        self.by_name.insert(name, evaluation);
    }
}

impl<T> Default for IndexedEvaluations<T> {
    fn default() -> Self {
        Self {
            by_name: AHashMap::new(),
            by_djb2_hash: AHashMap::new(),
        }
    }
}

impl<T> Deref for IndexedEvaluations<T> {
    type Target = AHashMap<Arc<str>, Arc<T>>;

    fn deref(&self) -> &Self::Target {
        &self.by_name
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FeatureGateEvaluation {
    pub(crate) value: bool,
    pub(crate) rule_id: Option<Arc<str>>,
    pub(crate) id_type: Option<Arc<str>>,
    pub(crate) secondary_exposures: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DynamicConfigEvaluation {
    pub(crate) value: JsonObject,
    pub(crate) rule_id: Option<Arc<str>>,
    pub(crate) id_type: Option<Arc<str>>,
    pub(crate) group_name: Option<String>,
    pub(crate) secondary_exposures: Vec<Value>,
    pub(crate) is_experiment_active: Option<bool>,
    pub(crate) is_user_in_experiment: Option<bool>,
    pub(crate) passed: Option<bool>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LayerEvaluation {
    pub(crate) value: JsonObject,
    pub(crate) rule_id: Option<Arc<str>>,
    pub(crate) id_type: Option<Arc<str>>,
    pub(crate) group_name: Option<String>,
    pub(crate) allocated_experiment_name: Option<Arc<str>>,
    pub(crate) explicit_parameters: Vec<String>,
    pub(crate) secondary_exposures: Vec<Value>,
    pub(crate) undelegated_secondary_exposures: Vec<Value>,
    pub(crate) parameter_rule_ids: AHashMap<String, String>,
    pub(crate) is_experiment_active: Option<bool>,
    pub(crate) is_user_in_experiment: Option<bool>,
}

#[derive(Deserialize)]
struct FeatureGateEvaluationWire {
    id_type: Option<Arc<str>>,
    rule_id: Option<Arc<str>>,
    secondary_exposures: Option<Vec<Value>>,
    value: Option<bool>,
}

#[derive(Deserialize)]
struct DynamicConfigEvaluationWire {
    group_name: Option<String>,
    id_type: Option<Arc<str>>,
    is_experiment_active: Option<bool>,
    is_user_in_experiment: Option<bool>,
    passed: Option<bool>,
    rule_id: Option<Arc<str>>,
    secondary_exposures: Option<Vec<Value>>,
    value: Option<JsonObject>,
}

#[derive(Deserialize)]
struct LayerEvaluationWire {
    allocated_experiment_name: Option<Arc<str>>,
    explicit_parameters: Option<Vec<String>>,
    group_name: Option<String>,
    id_type: Option<Arc<str>>,
    is_experiment_active: Option<bool>,
    is_user_in_experiment: Option<bool>,
    parameter_rule_ids: Option<AHashMap<String, String>>,
    rule_id: Option<Arc<str>>,
    secondary_exposures: Option<Vec<Value>>,
    undelegated_secondary_exposures: Option<Vec<Value>>,
    value: Option<JsonObject>,
}

impl From<FeatureGateEvaluationWire> for FeatureGateEvaluation {
    fn from(evaluation: FeatureGateEvaluationWire) -> Self {
        Self {
            value: evaluation.value.unwrap_or(false),
            rule_id: evaluation.rule_id,
            id_type: evaluation.id_type,
            secondary_exposures: evaluation.secondary_exposures.unwrap_or_default(),
        }
    }
}

impl From<DynamicConfigEvaluationWire> for DynamicConfigEvaluation {
    fn from(evaluation: DynamicConfigEvaluationWire) -> Self {
        Self {
            value: evaluation.value.unwrap_or_default(),
            rule_id: evaluation.rule_id,
            id_type: evaluation.id_type,
            group_name: evaluation.group_name,
            secondary_exposures: evaluation.secondary_exposures.unwrap_or_default(),
            is_experiment_active: evaluation.is_experiment_active,
            is_user_in_experiment: evaluation.is_user_in_experiment,
            passed: evaluation.passed,
        }
    }
}

impl From<LayerEvaluationWire> for LayerEvaluation {
    fn from(evaluation: LayerEvaluationWire) -> Self {
        Self {
            value: evaluation.value.unwrap_or_default(),
            rule_id: evaluation.rule_id,
            id_type: evaluation.id_type,
            group_name: evaluation.group_name,
            allocated_experiment_name: evaluation.allocated_experiment_name,
            explicit_parameters: evaluation.explicit_parameters.unwrap_or_default(),
            secondary_exposures: evaluation.secondary_exposures.unwrap_or_default(),
            undelegated_secondary_exposures: evaluation
                .undelegated_secondary_exposures
                .unwrap_or_default(),
            parameter_rule_ids: evaluation.parameter_rule_ids.unwrap_or_default(),
            is_experiment_active: evaluation.is_experiment_active,
            is_user_in_experiment: evaluation.is_user_in_experiment,
        }
    }
}

pub(crate) type ParameterStoreConfig = AHashMap<Arc<str>, ParameterStoreParam>;

struct ParameterStoreConfigWire(ParameterStoreConfig);

impl From<ParameterStoreConfigWire> for ParameterStoreConfig {
    fn from(wire: ParameterStoreConfigWire) -> Self {
        wire.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ParameterStoreParam {
    Static {
        param_type: ParameterType,
        value: Value,
    },
    Gate {
        param_type: ParameterType,
        gate_name: Arc<str>,
        pass_value: Value,
        fail_value: Value,
    },
    DynamicConfig {
        param_type: ParameterType,
        config_name: Arc<str>,
        param_name: Arc<str>,
    },
    Experiment {
        param_type: ParameterType,
        experiment_name: Arc<str>,
        param_name: Arc<str>,
    },
    Layer {
        param_type: ParameterType,
        layer_name: Arc<str>,
        param_name: Arc<str>,
    },
    Unsupported,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParameterType {
    Boolean,
    Number,
    String,
    Array,
    Object,
}

impl ParameterType {
    pub(crate) fn matches_value(self, value: &Value) -> bool {
        match self {
            Self::Boolean => value.is_boolean(),
            Self::Number => value.is_number(),
            Self::String => value.is_string(),
            Self::Array => value.is_array(),
            Self::Object => value.is_object(),
        }
    }

    fn from_str(value: &str) -> Option<Self> {
        match value {
            "boolean" => Some(Self::Boolean),
            "number" => Some(Self::Number),
            "string" => Some(Self::String),
            "array" => Some(Self::Array),
            "object" => Some(Self::Object),
            _ => None,
        }
    }
}

fn deserialize_feature_gate_evaluations<'de, D>(
    deserializer: D,
) -> Result<IndexedEvaluations<FeatureGateEvaluation>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_indexed_evaluations::<D, FeatureGateEvaluationWire, FeatureGateEvaluation>(
        deserializer,
    )
}

fn deserialize_dynamic_config_evaluations<'de, D>(
    deserializer: D,
) -> Result<IndexedEvaluations<DynamicConfigEvaluation>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_indexed_evaluations::<D, DynamicConfigEvaluationWire, DynamicConfigEvaluation>(
        deserializer,
    )
}

fn deserialize_layer_evaluations<'de, D>(
    deserializer: D,
) -> Result<IndexedEvaluations<LayerEvaluation>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_indexed_evaluations::<D, LayerEvaluationWire, LayerEvaluation>(deserializer)
}

fn deserialize_parameter_store_configs<'de, D>(
    deserializer: D,
) -> Result<IndexedEvaluations<ParameterStoreConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_indexed_evaluations::<D, ParameterStoreConfigWire, ParameterStoreConfig>(
        deserializer,
    )
}

fn deserialize_has_updates_true<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let has_updates = bool::deserialize(deserializer)?;
    if has_updates {
        return Ok(true);
    }

    Err(de::Error::custom("expected has_updates to be true"))
}

fn deserialize_indexed_evaluations<'de, D, W, T>(
    deserializer: D,
) -> Result<IndexedEvaluations<T>, D::Error>
where
    D: Deserializer<'de>,
    W: Deserialize<'de>,
    T: From<W>,
{
    deserializer.deserialize_map(IndexedEvaluationsVisitor::<W, T> {
        marker: PhantomData,
    })
}

struct IndexedEvaluationsVisitor<W, T> {
    marker: PhantomData<fn() -> (W, T)>,
}

impl<'de, W, T> Visitor<'de> for IndexedEvaluationsVisitor<W, T>
where
    W: Deserialize<'de>,
    T: From<W>,
{
    type Value = IndexedEvaluations<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a map of evaluation names to evaluation values")
    }

    fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut indexed = IndexedEvaluations::with_capacity(access.size_hint().unwrap_or_default());

        while let Some((name, wire)) = access.next_entry::<String, W>()? {
            indexed.insert(name, Arc::new(T::from(wire)));
        }

        Ok(indexed)
    }
}

impl<'de> Deserialize<'de> for ParameterStoreConfigWire {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(ParameterStoreConfigVisitor)
    }
}

struct ParameterStoreConfigVisitor;

impl<'de> Visitor<'de> for ParameterStoreConfigVisitor {
    type Value = ParameterStoreConfigWire;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a map of parameter names to parameter definitions")
    }

    fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut config = AHashMap::with_capacity(access.size_hint().unwrap_or_default());

        while let Some((name, parameter)) = access.next_entry::<String, ParameterStoreParam>()? {
            config.insert(Arc::<str>::from(name), parameter);
        }

        Ok(ParameterStoreConfigWire(config))
    }
}

impl<'de> Deserialize<'de> for ParameterStoreParam {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(ParameterStoreParamVisitor)
    }
}

struct ParameterStoreParamVisitor;

impl<'de> Visitor<'de> for ParameterStoreParamVisitor {
    type Value = ParameterStoreParam;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a parameter store parameter definition")
    }

    fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut ref_type = None;
        let mut param_type = None;
        let mut value = None;
        let mut gate_name = None;
        let mut pass_value = None;
        let mut fail_value = None;
        let mut config_name = None;
        let mut experiment_name = None;
        let mut layer_name = None;
        let mut param_name = None;

        while let Some(key) = access.next_key::<String>()? {
            match key.as_str() {
                "ref_type" => ref_type = Some(access.next_value::<String>()?),
                "param_type" => {
                    let param_type_value = access.next_value::<String>()?;
                    param_type = ParameterType::from_str(&param_type_value);
                }
                "value" => value = Some(access.next_value::<Value>()?),
                "gate_name" => gate_name = Some(access.next_value::<Arc<str>>()?),
                "pass_value" => pass_value = Some(access.next_value::<Value>()?),
                "fail_value" => fail_value = Some(access.next_value::<Value>()?),
                "config_name" => config_name = Some(access.next_value::<Arc<str>>()?),
                "experiment_name" => experiment_name = Some(access.next_value::<Arc<str>>()?),
                "layer_name" => layer_name = Some(access.next_value::<Arc<str>>()?),
                "param_name" => param_name = Some(access.next_value::<Arc<str>>()?),
                _ => {
                    let _ = access.next_value::<IgnoredAny>()?;
                }
            }
        }

        Ok(parameter_store_param_from_fields(
            ParameterStoreParamFields {
                ref_type,
                param_type,
                value,
                gate_name,
                pass_value,
                fail_value,
                config_name,
                experiment_name,
                layer_name,
                param_name,
            },
        ))
    }
}

struct ParameterStoreParamFields {
    ref_type: Option<String>,
    param_type: Option<ParameterType>,
    value: Option<Value>,
    gate_name: Option<Arc<str>>,
    pass_value: Option<Value>,
    fail_value: Option<Value>,
    config_name: Option<Arc<str>>,
    experiment_name: Option<Arc<str>>,
    layer_name: Option<Arc<str>>,
    param_name: Option<Arc<str>>,
}

fn parameter_store_param_from_fields(fields: ParameterStoreParamFields) -> ParameterStoreParam {
    let Some(ref_type) = fields.ref_type.as_deref() else {
        return ParameterStoreParam::Unsupported;
    };
    let Some(param_type) = fields.param_type else {
        return ParameterStoreParam::Unsupported;
    };

    match ref_type {
        "static" => match fields.value {
            Some(value) => ParameterStoreParam::Static { param_type, value },
            None => ParameterStoreParam::Unsupported,
        },
        "gate" => match (fields.gate_name, fields.pass_value, fields.fail_value) {
            (Some(gate_name), Some(pass_value), Some(fail_value)) => ParameterStoreParam::Gate {
                param_type,
                gate_name,
                pass_value,
                fail_value,
            },
            _ => ParameterStoreParam::Unsupported,
        },
        "dynamic_config" => match (fields.config_name, fields.param_name) {
            (Some(config_name), Some(param_name)) => ParameterStoreParam::DynamicConfig {
                param_type,
                config_name,
                param_name,
            },
            _ => ParameterStoreParam::Unsupported,
        },
        "experiment" => match (fields.experiment_name, fields.param_name) {
            (Some(experiment_name), Some(param_name)) => ParameterStoreParam::Experiment {
                param_type,
                experiment_name,
                param_name,
            },
            _ => ParameterStoreParam::Unsupported,
        },
        "layer" => match (fields.layer_name, fields.param_name) {
            (Some(layer_name), Some(param_name)) => ParameterStoreParam::Layer {
                param_type,
                layer_name,
                param_name,
            },
            _ => ParameterStoreParam::Unsupported,
        },
        _ => ParameterStoreParam::Unsupported,
    }
}
