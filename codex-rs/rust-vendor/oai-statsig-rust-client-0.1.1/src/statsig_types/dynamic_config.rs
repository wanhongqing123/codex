use serde_json::Value;

use super::type_accessors::{
    ConfigValues, add_common_accessors, add_convenience_accessors, empty_config_values,
};
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::DynamicConfigEvaluation;
use crate::statsig_name::StatsigName;

/// Immutable dynamic config snapshot for a single config name.
///
/// Missing or uninitialized configs use an empty parameter map and carry
/// [`crate::EvaluationDetails`] describing the backing source and recognition state.
#[derive(Clone, Debug, PartialEq)]
pub struct DynamicConfig {
    name: StatsigName,
    lookup: EvaluationLookup<DynamicConfigEvaluation>,
}

impl DynamicConfig {
    add_common_accessors!(
        name_doc: "Config name that was requested.",
        rule_doc: "Identifies the Statsig rule that produced this config, when present.",
        id_type_doc: "Identifies which user ID field Statsig used for this config, when present.",
        details_doc: "Describes which data source was used and whether the config was recognized when applicable."
    );

    add_convenience_accessors!(
        value_accessor: value,
        logger: None,
        borrow_doc: "When `T` supports borrowed data such as `&str`, the returned value may borrow from this config."
    );

    /// Returns all parameters for this config.
    ///
    /// Missing configs return an empty map.
    pub fn value(&self) -> &ConfigValues {
        match &self.lookup.evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        }
    }

    pub(crate) fn from(
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
    ) -> Self {
        Self { name, lookup }
    }
}
