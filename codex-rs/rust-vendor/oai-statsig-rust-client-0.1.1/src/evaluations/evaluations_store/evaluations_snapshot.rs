use std::sync::Arc;

use serde_json::{Map, Value};

use crate::EvaluationDetails;
use crate::LoadingStatus;
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, IndexedEvaluations, InitializeResponse,
    InitializeResponseData, LayerEvaluation, ParameterStoreConfig,
};
use crate::evaluations::source_info::{BootstrapMetadata, EvaluationsSource, SourceInfo};
use crate::options::InitializeHashAlgorithm;
use crate::update::BootstrapValidationIssue;

#[derive(Clone, Debug)]
pub(crate) struct EvaluationLookup<T> {
    pub(crate) evaluation: Option<Arc<T>>,
    pub(crate) details: EvaluationDetails,
    pub(crate) source_info: SourceInfo,
}

impl<T: PartialEq> PartialEq for EvaluationLookup<T> {
    fn eq(&self, other: &Self) -> bool {
        self.evaluation == other.evaluation && self.details == other.details
    }
}

pub(crate) struct PreviousEvaluationsMetadata<'a> {
    pub(crate) since_time: u64,
    pub(crate) full_checksum: Option<&'a str>,
    pub(crate) previous_derived_fields: Option<&'a Map<String, Value>>,
}

#[derive(Clone, Default)]
pub(crate) struct EvaluationsSnapshot {
    values: Option<Arc<InitializeResponseData>>,
    source_info: SourceInfo,
}

pub(crate) enum EvaluationsLoadResult {
    Updated(Arc<EvaluationsSnapshot>),
    NoUpdates(EvaluationsSource),
}

impl EvaluationsSnapshot {
    pub(crate) fn from_initialize_response(
        response: InitializeResponse,
        source: EvaluationsSource,
    ) -> Option<Self> {
        match response {
            InitializeResponse::NoUpdates => None,
            InitializeResponse::Update(response) => {
                Some(Self::from_update_response(*response, source))
            }
        }
    }

    pub(crate) fn gate(&self, name: &str) -> EvaluationLookup<FeatureGateEvaluation> {
        let evaluation = self
            .values
            .as_ref()
            .and_then(|values| find_evaluation(values, &values.feature_gates, name));

        self.lookup(evaluation)
    }

    pub(crate) fn dynamic_config(&self, name: &str) -> EvaluationLookup<DynamicConfigEvaluation> {
        let evaluation = self
            .values
            .as_ref()
            .and_then(|values| find_evaluation(values, &values.dynamic_configs, name));

        self.lookup(evaluation)
    }

    pub(crate) fn layer(&self, name: &str) -> EvaluationLookup<LayerEvaluation> {
        let evaluation = self
            .values
            .as_ref()
            .and_then(|values| find_evaluation(values, &values.layer_configs, name));

        self.lookup(evaluation)
    }

    pub(crate) fn parameter_store(&self, name: &str) -> EvaluationLookup<ParameterStoreConfig> {
        let evaluation = self
            .values
            .as_ref()
            .and_then(|values| find_evaluation(values, &values.param_stores, name));

        self.lookup(evaluation)
    }

    pub(crate) fn gate_count(&self) -> usize {
        self.values
            .as_ref()
            .map(|values| values.feature_gates.len())
            .unwrap_or_default()
    }

    pub(crate) fn dynamic_config_count(&self) -> usize {
        self.values
            .as_ref()
            .map_or(0, |values| values.dynamic_configs.len())
    }

    pub(crate) fn has_update_payload(&self) -> bool {
        self.values.is_some()
    }

    pub(crate) fn is_cacheable_update(&self) -> bool {
        self.values
            .as_ref()
            .is_some_and(|values| values.has_updates())
    }

    pub(crate) fn source_info(&self) -> &SourceInfo {
        &self.source_info
    }

    pub(crate) fn previous_evaluations_metadata(&self) -> Option<PreviousEvaluationsMetadata<'_>> {
        let values = self.values.as_ref()?;
        let since_time = values.since_time()?;

        Some(PreviousEvaluationsMetadata {
            since_time,
            full_checksum: values.full_checksum(),
            previous_derived_fields: values.derived_fields(),
        })
    }

    pub(crate) fn with_source(&self, source: EvaluationsSource) -> Self {
        Self {
            values: self.values.as_ref().map(Arc::clone),
            source_info: self.source_info.with_source(source),
        }
    }

    pub(crate) fn with_bootstrap_validation_issue(
        &self,
        issue: Option<BootstrapValidationIssue>,
    ) -> Self {
        Self {
            values: self.values.as_ref().map(Arc::clone),
            source_info: self.source_info.with_bootstrap_validation_issue(issue),
        }
    }

    fn from_update_response(response: InitializeResponseData, source: EvaluationsSource) -> Self {
        let lcut = response.lcut();
        let bootstrap_metadata = if source == EvaluationsSource::Bootstrap {
            BootstrapMetadata::from_initialize_response(&response).map(Arc::new)
        } else {
            None
        };

        Self {
            values: Some(Arc::new(response)),
            source_info: SourceInfo::with_lcut(source, lcut)
                .with_bootstrap_metadata(bootstrap_metadata),
        }
    }

    fn lookup<T>(&self, evaluation: Option<Arc<T>>) -> EvaluationLookup<T> {
        EvaluationLookup {
            details: EvaluationDetails::from(
                LoadingStatus::Ready,
                &self.source_info,
                evaluation.as_ref(),
            ),
            evaluation,
            source_info: self.source_info.clone(),
        }
    }
}

impl<T> EvaluationLookup<T> {
    pub(crate) fn with_details(self, details: EvaluationDetails) -> Self {
        Self { details, ..self }
    }
}

#[cfg(test)]
impl EvaluationsSnapshot {
    pub(crate) fn shares_values_with(&self, other: &Self) -> bool {
        match (&self.values, &other.values) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }
}

fn find_evaluation<T>(
    values: &InitializeResponseData,
    evaluations: &IndexedEvaluations<T>,
    name: &str,
) -> Option<Arc<T>> {
    match values.hash_used() {
        InitializeHashAlgorithm::Djb2 => evaluations.get_by_name_or_hash(name),
        InitializeHashAlgorithm::None => evaluations.get_by_name(name),
    }
}
