mod initialize_response_data;
mod initialize_response_parser;

#[cfg(test)]
mod __tests__;

use serde_json::{Map, Value};

pub(crate) use initialize_response_data::{
    DynamicConfigEvaluation, FeatureGateEvaluation, IndexedEvaluations, InitializeResponseData,
    LayerEvaluation, ParameterStoreConfig, ParameterStoreParam, ParameterType,
};
pub(crate) use initialize_response_parser::InitializeResponseParser;

pub(crate) type JsonObject = Map<String, Value>;

#[derive(Debug)]
pub(crate) enum InitializeResponse {
    NoUpdates,
    Update(Box<InitializeResponseData>),
}
