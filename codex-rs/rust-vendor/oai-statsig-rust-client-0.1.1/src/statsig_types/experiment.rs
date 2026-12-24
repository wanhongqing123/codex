use serde_json::Value;

use super::type_accessors::{
    ConfigValues, add_common_accessors, add_convenience_accessors, empty_config_values,
};
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::DynamicConfigEvaluation;
use crate::statsig_name::StatsigName;

/// Immutable experiment snapshot for a single experiment name.
///
/// Experiments share the same parameter model as dynamic configs but include
/// experiment-specific metadata such as group name.
#[derive(Clone, Debug, PartialEq)]
pub struct Experiment {
    name: StatsigName,
    lookup: EvaluationLookup<DynamicConfigEvaluation>,
}

impl Experiment {
    add_common_accessors!(
        name_doc: "Experiment name that was requested.",
        rule_doc: "Identifies the Statsig rule that assigned this experiment, when present.",
        id_type_doc: "Identifies which user ID field Statsig used for this experiment, when present.",
        details_doc: "Describes which data source was used and whether the experiment was recognized when applicable."
    );

    add_convenience_accessors!(
        value_accessor: value,
        logger: None,
        borrow_doc: "When `T` supports borrowed data such as `&str`, the returned value may borrow from this experiment."
    );

    /// Returns all parameters for this experiment.
    ///
    /// Missing experiments return an empty map.
    pub fn value(&self) -> &ConfigValues {
        match &self.lookup.evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        }
    }

    /// Names the experiment group assigned to the user, when Statsig returned one.
    pub fn group_name(&self) -> Option<&str> {
        self.lookup
            .evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.group_name.as_deref())
    }

    pub(crate) fn from(
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
    ) -> Self {
        Self { name, lookup }
    }
}
