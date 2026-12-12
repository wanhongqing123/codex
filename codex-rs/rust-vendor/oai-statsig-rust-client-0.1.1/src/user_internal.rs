use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::internal::cache::default_evaluations_cache_key_with_environment;
use crate::internal::hashing::Djb2Hasher;
use crate::options::{StatsigEnvironment, StatsigOptions};
use crate::user::{
    StatsigUser, StatsigUserAnalyticsOnlyMetadata, StatsigUserAttributes, StatsigUserCustomIds,
    StatsigUserPrivateAttributes,
};

#[derive(Clone, Debug)]
pub(crate) struct StatsigUserInternal {
    inner: Arc<StatsigUser>,
    environment: Option<Arc<StatsigEnvironment>>,
    evaluations_cache_key: Option<Arc<str>>,
    evaluation_identity_hash: Option<Arc<str>>,
}

impl StatsigUserInternal {
    pub(crate) fn new(
        sdk_key: &str,
        inner: StatsigUser,
        environment: Option<Arc<StatsigEnvironment>>,
    ) -> Self {
        let evaluations_cache_key = Some(Arc::from(
            default_evaluations_cache_key_with_environment(sdk_key, &inner, environment.as_deref()),
        ));
        let evaluation_identity_hash =
            evaluation_identity_hash(&inner, environment.as_deref()).map(Arc::from);

        Self {
            inner: Arc::new(inner),
            environment,
            evaluations_cache_key,
            evaluation_identity_hash,
        }
    }

    pub(crate) fn new_with_options(
        sdk_key: &str,
        inner: StatsigUser,
        options: &StatsigOptions,
    ) -> Self {
        let environment = options.statsig_environment_arc();
        let evaluations_cache_key = if options.disable_all_caching {
            None
        } else if let Some(generator) = options.initialization.cache_key_generator.as_ref() {
            Some(Arc::from(generator(
                sdk_key,
                &inner,
                environment.as_deref(),
            )))
        } else {
            Some(Arc::from(default_evaluations_cache_key_with_environment(
                sdk_key,
                &inner,
                environment.as_deref(),
            )))
        };
        let evaluation_identity_hash =
            evaluation_identity_hash(&inner, environment.as_deref()).map(Arc::from);

        Self {
            inner: Arc::new(inner),
            environment,
            evaluations_cache_key,
            evaluation_identity_hash,
        }
    }

    pub(crate) fn inner(&self) -> &StatsigUser {
        &self.inner
    }

    pub(crate) fn statsig_environment(&self) -> Option<&StatsigEnvironment> {
        self.environment.as_deref()
    }

    pub(crate) fn evaluations_cache_key(&self) -> Option<Arc<str>> {
        self.evaluations_cache_key.clone()
    }

    pub(crate) fn evaluation_identity_hash(&self) -> Option<Arc<str>> {
        self.evaluation_identity_hash.clone()
    }

    pub(crate) fn for_logging(&self) -> StatsigUserForLogging<'_> {
        StatsigUserForLogging::from_user_and_environment(self.inner(), self.statsig_environment())
    }

    pub(crate) fn is_same_for_evaluation_as(&self, other: &Self) -> bool {
        is_same_user_for_evaluation(self.inner(), other.inner())
            && self.environment == other.environment
    }

    pub(crate) fn is_exact_same_as(&self, other: &Self) -> bool {
        self.inner.is_exact_same_as(other.inner()) && self.environment == other.environment
    }
}

fn is_same_user_for_evaluation(left: &StatsigUser, right: &StatsigUser) -> bool {
    let StatsigUser {
        user_id,
        custom_ids,
        email,
        ip,
        user_agent,
        country,
        locale,
        app_version,
        custom,
        private_attributes,
        analytics_only_metadata: _,
    } = left;
    let StatsigUser {
        user_id: other_user_id,
        custom_ids: other_custom_ids,
        email: other_email,
        ip: other_ip,
        user_agent: other_user_agent,
        country: other_country,
        locale: other_locale,
        app_version: other_app_version,
        custom: other_custom,
        private_attributes: other_private_attributes,
        analytics_only_metadata: _,
    } = right;

    user_id == other_user_id
        && custom_ids == other_custom_ids
        && email == other_email
        && ip == other_ip
        && user_agent == other_user_agent
        && country == other_country
        && locale == other_locale
        && app_version == other_app_version
        && custom == other_custom
        && private_attributes == other_private_attributes
}

fn evaluation_identity_hash(
    user: &StatsigUser,
    environment: Option<&StatsigEnvironment>,
) -> Option<String> {
    let value = serde_json::to_value(StatsigUserForEvaluations::from_user_and_environment(
        user,
        environment,
    ))
    .ok()?;
    let mut hasher = Djb2Hasher::default();
    append_canonical_json_hash(&value, &mut hasher)?;

    Some(hasher.finish().to_string())
}

fn append_canonical_json_hash(value: &Value, hasher: &mut Djb2Hasher) -> Option<()> {
    match value {
        Value::Null => hasher.update("null"),
        Value::Bool(value) => hasher.update(if *value { "true" } else { "false" }),
        Value::Number(value) => hasher.update(&value.to_string()),
        Value::String(value) => hasher.update(&serde_json::to_string(value).ok()?),
        Value::Array(values) => {
            hasher.update("[");
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    hasher.update(",");
                }
                append_canonical_json_hash(value, hasher)?;
            }
            hasher.update("]");
        }
        Value::Object(values) => {
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_by_key(|(key, _)| *key);

            hasher.update("{");
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    hasher.update(",");
                }
                hasher.update(&serde_json::to_string(key).ok()?);
                hasher.update(":");
                append_canonical_json_hash(value, hasher)?;
            }
            hasher.update("}");
        }
    }

    Some(())
}

#[serde_with::skip_serializing_none]
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatsigUserForEvaluations<'a> {
    #[serde(rename = "userID")]
    user_id: Option<&'a String>,
    #[serde(rename = "customIDs")]
    custom_ids: Option<&'a StatsigUserCustomIds>,
    email: Option<&'a String>,
    ip: Option<&'a String>,
    user_agent: Option<&'a String>,
    country: Option<&'a String>,
    locale: Option<&'a String>,
    app_version: Option<&'a String>,
    custom: Option<&'a StatsigUserAttributes>,
    private_attributes: Option<&'a StatsigUserPrivateAttributes>,
    #[serde(rename = "statsigEnvironment")]
    statsig_environment: Option<&'a StatsigEnvironment>,
}

impl<'a> StatsigUserForEvaluations<'a> {
    pub(crate) fn from_user_and_environment(
        user: &'a StatsigUser,
        environment: Option<&'a StatsigEnvironment>,
    ) -> Self {
        Self {
            user_id: user.user_id.as_ref(),
            custom_ids: user.custom_ids.as_ref(),
            email: user.email.as_ref(),
            ip: user.ip.as_ref(),
            user_agent: user.user_agent.as_ref(),
            country: user.country.as_ref(),
            locale: user.locale.as_ref(),
            app_version: user.app_version.as_ref(),
            custom: user.custom.as_ref(),
            private_attributes: user.private_attributes.as_ref(),
            statsig_environment: environment,
        }
    }
}

#[serde_with::skip_serializing_none]
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatsigUserForLogging<'a> {
    #[serde(rename = "userID")]
    user_id: Option<&'a String>,
    #[serde(rename = "customIDs")]
    custom_ids: Option<&'a StatsigUserCustomIds>,
    email: Option<&'a String>,
    ip: Option<&'a String>,
    user_agent: Option<&'a String>,
    country: Option<&'a String>,
    locale: Option<&'a String>,
    app_version: Option<&'a String>,
    custom: Option<&'a StatsigUserAttributes>,
    analytics_only_metadata: Option<&'a StatsigUserAnalyticsOnlyMetadata>,
    #[serde(rename = "statsigEnvironment")]
    statsig_environment: Option<&'a StatsigEnvironment>,
}

impl<'a> StatsigUserForLogging<'a> {
    fn from_user_and_environment(
        user: &'a StatsigUser,
        environment: Option<&'a StatsigEnvironment>,
    ) -> Self {
        Self {
            user_id: user.user_id.as_ref(),
            custom_ids: user.custom_ids.as_ref(),
            email: user.email.as_ref(),
            ip: user.ip.as_ref(),
            user_agent: user.user_agent.as_ref(),
            country: user.country.as_ref(),
            locale: user.locale.as_ref(),
            app_version: user.app_version.as_ref(),
            custom: user.custom.as_ref(),
            analytics_only_metadata: user.analytics_only_metadata.as_ref(),
            statsig_environment: environment,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatsigUserInternalSerde {
    #[serde(flatten)]
    inner: StatsigUser,
    #[serde(rename = "statsigEnvironment")]
    statsig_environment: Option<StatsigEnvironment>,
}

impl<'de> Deserialize<'de> for StatsigUserInternal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = StatsigUserInternalSerde::deserialize(deserializer)?;
        Ok(Self::new(
            "",
            value.inner,
            value.statsig_environment.map(Arc::new),
        ))
    }
}

#[cfg(test)]
#[path = "__tests__/user_internal_tests.rs"]
mod user_internal_tests;
