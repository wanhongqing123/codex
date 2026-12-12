use crate::StatsigError;

use serde::Deserialize;

use super::{InitializeResponse, InitializeResponseData};

pub(crate) struct InitializeResponseParser;

#[derive(Deserialize)]
struct NoUpdatesResponse {
    has_updates: bool,
}

impl InitializeResponseParser {
    pub(crate) fn parse(body: &[u8]) -> Result<InitializeResponse, StatsigError> {
        let update_error = match serde_json::from_slice::<InitializeResponseData>(body) {
            Ok(response) => return Ok(InitializeResponse::Update(Box::new(response))),
            Err(error) => error,
        };

        if serde_json::from_slice::<NoUpdatesResponse>(body)
            .map(|response| !response.has_updates)
            .unwrap_or(false)
        {
            return Ok(InitializeResponse::NoUpdates);
        }

        Err(StatsigError::from(update_error))
    }
}
