use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value};

use crate::client::{LayerLookup, StatsigClient};
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, ParameterStoreConfig, ParameterStoreParam,
    ParameterType,
};
use crate::options::{
    DynamicConfigEvaluationOpts, ExperimentEvaluationOpts, FeatureGateEvaluationOpts,
    LayerEvaluationOpts, ParameterStoreEvaluationOpts,
};
use crate::statsig_name::StatsigName;

const PARAMETER_STORE_PARAMETER_OPERATION: &str = "parameter_store_parameter";

/// Immutable parameter store mapping for a single parameter store name.
///
/// Static parameters are resolved from the retained store mapping. Parameters
/// mapped to gates, configs, experiments, or layers resolve through the live
/// client each time the parameter is read.
#[derive(Clone)]
pub struct ParameterStore {
    name: StatsigName,
    lookup: EvaluationLookup<ParameterStoreConfig>,
    client: StatsigClient,
    opts: ParameterStoreEvaluationOpts,
}

/// Resolved parameter store value that keeps any mapped evaluation lookup alive.
///
/// Use this handle when callers need borrowed access to a parameter value. The
/// handle should be retained for at least as long as any value borrowed from it.
pub struct ResolvedParameter<'a> {
    inner: ResolvedParameterInner<'a>,
}

enum ResolvedParameterInner<'a> {
    Static(&'a Value),
    Gate {
        _lookup: EvaluationLookup<FeatureGateEvaluation>,
        value: &'a Value,
    },
    DynamicConfig {
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        param_name: Arc<str>,
    },
    Experiment {
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        param_name: Arc<str>,
    },
    Layer {
        lookup: LayerLookup,
        param_name: StatsigName,
    },
}

impl ParameterStore {
    /// Parameter store name that was requested.
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Describes which data source was used and whether the store was recognized when applicable.
    pub fn details(&self) -> &super::EvaluationDetails {
        &self.lookup.details
    }

    /// Deserializes a parameter into an owned `T`.
    ///
    /// Mapped parameters resolve through live client calls, so borrowed return
    /// types are not supported by this API.
    pub fn get_typed<T>(&self, parameter_name: impl Into<StatsigName>) -> Option<T>
    where
        T: DeserializeOwned,
    {
        let resolved = self.get_resolved(parameter_name)?;
        T::deserialize(resolved.value()?).ok()
    }

    /// Returns a boolean parameter when present and of the expected type.
    pub fn get_bool(&self, parameter_name: impl Into<StatsigName>) -> Option<bool> {
        self.get_resolved(parameter_name)?.as_bool()
    }

    /// Returns an unsigned integer parameter when present and of the expected type.
    pub fn get_u64(&self, parameter_name: impl Into<StatsigName>) -> Option<u64> {
        self.get_resolved(parameter_name)?.as_u64()
    }

    /// Returns a signed integer parameter when present and of the expected type.
    pub fn get_i64(&self, parameter_name: impl Into<StatsigName>) -> Option<i64> {
        self.get_resolved(parameter_name)?.as_i64()
    }

    /// Returns a floating-point parameter when present and of the expected type.
    pub fn get_f64(&self, parameter_name: impl Into<StatsigName>) -> Option<f64> {
        self.get_resolved(parameter_name)?.as_f64()
    }

    /// Returns a string parameter when present and of the expected type.
    pub fn get_string(&self, parameter_name: impl Into<StatsigName>) -> Option<String> {
        self.get_resolved(parameter_name)?
            .as_str()
            .map(str::to_owned)
    }

    /// Returns an array parameter when present and of the expected type.
    pub fn get_array(&self, parameter_name: impl Into<StatsigName>) -> Option<Vec<Value>> {
        self.get_resolved(parameter_name)?
            .as_array()
            .map(<[_]>::to_vec)
    }

    /// Returns an object parameter when present and of the expected type.
    pub fn get_object(&self, parameter_name: impl Into<StatsigName>) -> Option<Map<String, Value>> {
        self.get_resolved(parameter_name)?.as_object().cloned()
    }

    /// Returns a JSON parameter value when present and of the expected type.
    pub fn get_value(&self, parameter_name: impl Into<StatsigName>) -> Option<Value> {
        self.get_resolved(parameter_name)?.value().cloned()
    }

    /// Resolves a parameter and returns a handle for borrowed value access.
    ///
    /// Static parameters borrow from this parameter store. Mapped parameters
    /// evaluate through the live client and keep their returned lookup alive in
    /// the resolved handle.
    pub fn get_resolved(
        &self,
        parameter_name: impl Into<StatsigName>,
    ) -> Option<ResolvedParameter<'_>> {
        self.resolve_parameter(parameter_name.into())
    }

    pub(crate) fn from(
        name: StatsigName,
        lookup: EvaluationLookup<ParameterStoreConfig>,
        client: StatsigClient,
        opts: ParameterStoreEvaluationOpts,
    ) -> Self {
        Self {
            name,
            lookup,
            client,
            opts,
        }
    }

    fn resolve_parameter<'a>(
        &'a self,
        parameter_name: StatsigName,
    ) -> Option<ResolvedParameter<'a>> {
        let parameter = self
            .lookup
            .evaluation
            .as_ref()?
            .get(parameter_name.as_str())?;

        match parameter {
            ParameterStoreParam::Static { param_type, value } => {
                ResolvedParameter::from_static(*param_type, value)
            }
            ParameterStoreParam::Gate {
                param_type,
                gate_name,
                pass_value,
                fail_value,
            } => self.resolve_gate_parameter(*param_type, gate_name, pass_value, fail_value),
            ParameterStoreParam::DynamicConfig {
                param_type,
                config_name,
                param_name,
            } => self.resolve_dynamic_config_parameter(*param_type, config_name, param_name),
            ParameterStoreParam::Experiment {
                param_type,
                experiment_name,
                param_name,
            } => self.resolve_experiment_parameter(*param_type, experiment_name, param_name),
            ParameterStoreParam::Layer {
                param_type,
                layer_name,
                param_name,
            } => self.resolve_layer_parameter(*param_type, layer_name, param_name),
            ParameterStoreParam::Unsupported => None,
        }
    }

    fn resolve_gate_parameter<'a>(
        &self,
        param_type: ParameterType,
        gate_name: &Arc<str>,
        pass_value: &'a Value,
        fail_value: &'a Value,
    ) -> Option<ResolvedParameter<'a>> {
        let gate_name = StatsigName::from(Arc::clone(gate_name));
        let lookup = self.client.lookup_feature_gate(
            &gate_name,
            self.feature_gate_opts(),
            PARAMETER_STORE_PARAMETER_OPERATION,
        );
        let value = if lookup
            .evaluation
            .as_ref()
            .is_some_and(|evaluation| evaluation.value)
        {
            pass_value
        } else {
            fail_value
        };

        ResolvedParameter::from_gate(param_type, lookup, value)
    }

    fn resolve_dynamic_config_parameter(
        &self,
        param_type: ParameterType,
        config_name: &Arc<str>,
        param_name: &Arc<str>,
    ) -> Option<ResolvedParameter<'_>> {
        let config_name = StatsigName::from(Arc::clone(config_name));
        let lookup = self.client.lookup_dynamic_config(
            &config_name,
            self.dynamic_config_opts(),
            PARAMETER_STORE_PARAMETER_OPERATION,
        );

        ResolvedParameter::from_dynamic_config(param_type, lookup, Arc::clone(param_name))
    }

    fn resolve_experiment_parameter(
        &self,
        param_type: ParameterType,
        experiment_name: &Arc<str>,
        param_name: &Arc<str>,
    ) -> Option<ResolvedParameter<'_>> {
        let experiment_name = StatsigName::from(Arc::clone(experiment_name));
        let lookup = self.client.lookup_experiment(
            &experiment_name,
            self.experiment_opts(),
            PARAMETER_STORE_PARAMETER_OPERATION,
        );

        ResolvedParameter::from_experiment(param_type, lookup, Arc::clone(param_name))
    }

    fn resolve_layer_parameter(
        &self,
        param_type: ParameterType,
        layer_name: &Arc<str>,
        param_name: &Arc<str>,
    ) -> Option<ResolvedParameter<'_>> {
        let layer_name = StatsigName::from(Arc::clone(layer_name));
        let param_name = StatsigName::from(Arc::clone(param_name));
        let lookup = self.client.lookup_layer(
            &layer_name,
            self.layer_opts(),
            PARAMETER_STORE_PARAMETER_OPERATION,
        );

        ResolvedParameter::from_layer(param_type, lookup, layer_name, param_name, &self.client)
    }

    fn feature_gate_opts(&self) -> FeatureGateEvaluationOpts {
        FeatureGateEvaluationOpts {
            exposure_logging_mode: self.opts.exposure_logging_mode,
        }
    }

    fn dynamic_config_opts(&self) -> DynamicConfigEvaluationOpts {
        DynamicConfigEvaluationOpts {
            exposure_logging_mode: self.opts.exposure_logging_mode,
        }
    }

    fn experiment_opts(&self) -> ExperimentEvaluationOpts {
        ExperimentEvaluationOpts {
            exposure_logging_mode: self.opts.exposure_logging_mode,
        }
    }

    fn layer_opts(&self) -> LayerEvaluationOpts {
        LayerEvaluationOpts {
            exposure_logging_mode: self.opts.exposure_logging_mode,
        }
    }
}

impl<'a> ResolvedParameter<'a> {
    /// Returns the resolved JSON value by reference.
    pub fn value(&self) -> Option<&Value> {
        match &self.inner {
            ResolvedParameterInner::Static(value) => Some(value),
            ResolvedParameterInner::Gate { value, .. } => Some(value),
            ResolvedParameterInner::DynamicConfig { lookup, param_name }
            | ResolvedParameterInner::Experiment { lookup, param_name } => lookup
                .evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.value.get(param_name.as_ref())),
            ResolvedParameterInner::Layer { lookup, param_name } => lookup
                .lookup
                .evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.value.get(param_name.as_str())),
        }
    }

    /// Deserializes the resolved parameter into `T`.
    ///
    /// `T` may borrow from this resolved handle when supported by the target type.
    pub fn get_typed<'de, T>(&'de self) -> Option<T>
    where
        T: Deserialize<'de>,
    {
        T::deserialize(self.value()?).ok()
    }

    /// Returns the resolved parameter as a boolean when it has boolean type.
    pub fn as_bool(&self) -> Option<bool> {
        self.value().and_then(Value::as_bool)
    }

    /// Returns the resolved parameter as an unsigned integer when it has numeric type.
    pub fn as_u64(&self) -> Option<u64> {
        self.value().and_then(Value::as_u64)
    }

    /// Returns the resolved parameter as a signed integer when it has numeric type.
    pub fn as_i64(&self) -> Option<i64> {
        self.value().and_then(Value::as_i64)
    }

    /// Returns the resolved parameter as a floating-point value when it has numeric type.
    pub fn as_f64(&self) -> Option<f64> {
        self.value().and_then(Value::as_f64)
    }

    /// Returns the resolved parameter as a string slice when it has string type.
    pub fn as_str(&self) -> Option<&str> {
        self.value().and_then(Value::as_str)
    }

    /// Returns the resolved parameter as an array slice when it has array type.
    pub fn as_array(&self) -> Option<&[Value]> {
        self.value().and_then(Value::as_array).map(Vec::as_slice)
    }

    /// Returns the resolved parameter as an object when it has object type.
    pub fn as_object(&self) -> Option<&Map<String, Value>> {
        self.value().and_then(Value::as_object)
    }

    fn from_static(param_type: ParameterType, value: &'a Value) -> Option<Self> {
        if !param_type.matches_value(value) {
            return None;
        }

        Some(Self {
            inner: ResolvedParameterInner::Static(value),
        })
    }

    fn from_gate(
        param_type: ParameterType,
        lookup: EvaluationLookup<FeatureGateEvaluation>,
        value: &'a Value,
    ) -> Option<Self> {
        if !param_type.matches_value(value) {
            return None;
        }

        Some(Self {
            inner: ResolvedParameterInner::Gate {
                _lookup: lookup,
                value,
            },
        })
    }

    fn from_dynamic_config(
        param_type: ParameterType,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        param_name: Arc<str>,
    ) -> Option<Self> {
        if !lookup_contains_typed_value(&lookup, param_name.as_ref(), param_type) {
            return None;
        }

        Some(Self {
            inner: ResolvedParameterInner::DynamicConfig { lookup, param_name },
        })
    }

    fn from_experiment(
        param_type: ParameterType,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        param_name: Arc<str>,
    ) -> Option<Self> {
        if !lookup_contains_typed_value(&lookup, param_name.as_ref(), param_type) {
            return None;
        }

        Some(Self {
            inner: ResolvedParameterInner::Experiment { lookup, param_name },
        })
    }

    fn from_layer(
        param_type: ParameterType,
        lookup: LayerLookup,
        layer_name: StatsigName,
        param_name: StatsigName,
        client: &StatsigClient,
    ) -> Option<Self> {
        if !lookup
            .lookup
            .evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.value.get(param_name.as_str()))
            .is_some_and(|value| param_type.matches_value(value))
        {
            return None;
        }

        client.expose_layer_parameter(
            &lookup.user,
            &layer_name,
            &lookup.lookup,
            &param_name,
            lookup.opts,
        );

        Some(Self {
            inner: ResolvedParameterInner::Layer { lookup, param_name },
        })
    }
}

impl fmt::Debug for ResolvedParameter<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedParameter")
            .field("value", &self.value())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for ParameterStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ParameterStore")
            .field("name", &self.name)
            .field("configuration", &self.lookup.evaluation)
            .field("details", &self.lookup.details)
            .field("opts", &self.opts)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ParameterStore {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.lookup == other.lookup && self.opts == other.opts
    }
}

fn lookup_contains_typed_value(
    lookup: &EvaluationLookup<DynamicConfigEvaluation>,
    param_name: &str,
    param_type: ParameterType,
) -> bool {
    lookup
        .evaluation
        .as_ref()
        .and_then(|evaluation| evaluation.value.get(param_name))
        .is_some_and(|value| param_type.matches_value(value))
}
