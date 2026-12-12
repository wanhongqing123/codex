use super::type_accessors::add_common_accessors;
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::FeatureGateEvaluation;
use crate::statsig_name::StatsigName;

/// Immutable feature gate snapshot for a single gate name.
#[derive(Clone, Debug, PartialEq)]
pub struct FeatureGate {
    name: StatsigName,
    lookup: EvaluationLookup<FeatureGateEvaluation>,
}

impl FeatureGate {
    add_common_accessors!(
        name_doc: "Gate name that was requested.",
        rule_doc: "Identifies the Statsig rule that produced this gate, when present.",
        id_type_doc: "Identifies which user ID field Statsig used for this gate, when present.",
        details_doc: "Describes which data source was used and whether the gate was recognized when applicable."
    );

    /// Evaluated gate value.
    ///
    /// Missing gates and uninitialized clients use `false`.
    pub fn value(&self) -> bool {
        self.lookup
            .evaluation
            .as_ref()
            .is_some_and(|evaluation| evaluation.value)
    }

    pub(crate) fn from(name: StatsigName, lookup: EvaluationLookup<FeatureGateEvaluation>) -> Self {
        Self { name, lookup }
    }
}
