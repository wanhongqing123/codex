use std::sync::Arc;

use serde_json::Value;

use super::type_accessors::{
    ConfigValues, add_common_accessors, add_convenience_accessors, empty_config_values,
};
use crate::client::StatsigClient;
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::LayerEvaluation;
use crate::options::LayerEvaluationOpts;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

/// Immutable layer snapshot for a single layer name.
///
/// Layers include merged parameter values plus evaluation metadata for the
/// requested user.
#[derive(Clone)]
pub struct Layer {
    name: StatsigName,
    lookup: EvaluationLookup<LayerEvaluation>,
    client: StatsigClient,
    user: Arc<StatsigUserInternal>,
    opts: LayerEvaluationOpts,
}

impl Layer {
    add_common_accessors!(
        name_doc: "Layer name that was requested.",
        rule_doc: "Identifies the Statsig rule that assigned this layer, when present.",
        id_type_doc: "Identifies which user ID field Statsig used for this layer, when present.",
        details_doc: "Describes which data source was used and whether the layer was recognized when applicable."
    );

    add_convenience_accessors!(
        value_accessor: parameter_values,
        logger: Some(log_parameter_exposure),
        borrow_doc: "When `T` supports borrowed data such as `&str`, the returned value may borrow from this layer.\n\nSuccessful parameter lookups queue a layer exposure event when layer exposure logging is enabled."
    );

    /// Names the layer group assigned to the user, when Statsig returned one.
    pub fn group_name(&self) -> Option<&str> {
        self.lookup
            .evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.group_name.as_deref())
    }

    pub(crate) fn from(
        name: StatsigName,
        lookup: EvaluationLookup<LayerEvaluation>,
        client: StatsigClient,
        user: Arc<StatsigUserInternal>,
        opts: LayerEvaluationOpts,
    ) -> Self {
        Self {
            name,
            lookup,
            client,
            user,
            opts,
        }
    }

    pub(crate) fn parameter_values(&self) -> &ConfigValues {
        match &self.lookup.evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        }
    }

    fn log_parameter_exposure(&self, parameter_name: &StatsigName) {
        self.client.expose_layer_parameter(
            &self.user,
            &self.name,
            &self.lookup,
            parameter_name,
            self.opts,
        );
    }
}

impl std::fmt::Debug for Layer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Layer")
            .field("name", &self.name)
            .field("evaluation", &self.lookup.evaluation)
            .field("details", &self.lookup.details)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Layer {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.lookup == other.lookup
    }
}
