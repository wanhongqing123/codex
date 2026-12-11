//! The model route comes from MaiChat, never a Codex login/provider selection.
use std::path::PathBuf;

use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_core::config::ConfigOverrides;
use codex_features::Feature;
use serde::Deserialize;
use toml::Value;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaichatModel {
    pub id: String,
    pub base_url: String,
    pub wire_api: String,
}

impl MaichatModel {
    pub fn is_supported(&self) -> bool {
        !self.id.is_empty()
            && self.wire_api == "responses"
            && (self.base_url.starts_with("https://") || self.base_url.starts_with("http://"))
    }
    pub fn config_builder(
        &self,
        storage: PathBuf,
        workspace: PathBuf,
        helper: Option<PathBuf>,
    ) -> ConfigBuilder {
        let provider = Value::Table(toml::map::Map::from_iter([
            ("name".to_owned(), Value::String("MaiChat".to_owned())),
            ("base_url".to_owned(), Value::String(self.base_url.clone())),
            ("wire_api".to_owned(), Value::String("responses".to_owned())),
            ("requires_openai_auth".to_owned(), Value::Boolean(true)),
            ("supports_websockets".to_owned(), Value::Boolean(false)),
        ]));
        ConfigBuilder::default()
            .codex_home(storage)
            .harness_overrides(ConfigOverrides {
                cwd: Some(workspace),
                model: Some(self.id.clone()),
                model_provider: Some("maichat".to_owned()),
                codex_self_exe: helper,
                ..Default::default()
            })
            .cli_overrides(vec![
                ("model_providers.maichat".to_owned(), provider),
                // MaiChat owns a live question/reply port in ordinary chats;
                // do not require a TUI/plan-mode client to make it available.
                (
                    "features.default_mode_request_user_input".to_owned(),
                    Value::Boolean(true),
                ),
                ("features.apps".to_owned(), Value::Boolean(false)),
                (
                    "features.codex_apps_mcp_2026_07_28".to_owned(),
                    Value::Boolean(false),
                ),
                (
                    "features.use_agent_identity".to_owned(),
                    Value::Boolean(false),
                ),
                (
                    "features.runtime_agent_instances".to_owned(),
                    Value::Boolean(false),
                ),
            ])
    }
}

pub(crate) fn validate(config: &Config) -> anyhow::Result<()> {
    let provider = &config.model_provider;
    let alternate_auth = provider.env_key.is_some()
        || provider.auth.is_some()
        || provider.experimental_bearer_token.is_some()
        || provider.gateway_oauth.is_some()
        || provider.aws.is_some()
        || provider.credential_file.is_some()
        || provider.env_http_headers.is_some()
        || provider.http_headers.is_some()
        || provider.query_params.is_some()
        || provider.model_catalog_url.is_some()
        || provider.usage_url.is_some();
    if config.model_provider_id != "maichat"
        || !provider.requires_openai_auth
        || alternate_auth
        || config.features.enabled(Feature::Apps)
        || config.features.enabled(Feature::CodexAppsMcp20260728)
        || config.features.enabled(Feature::UseAgentIdentity)
        || config.features.enabled(Feature::RuntimeAgentInstances)
    {
        anyhow::bail!("MaiChat host-managed model and credentials are required");
    }
    Ok(())
}
