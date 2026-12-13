//! The model route comes from MaiChat, never a Codex login/provider selection.
use std::path::PathBuf;

use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_core::config::ConfigOverrides;
use codex_features::Feature;
use codex_protocol::openai_models::{
    InputModality, ModelsResponse, ReasoningEffort, ReasoningEffortPreset,
};
use serde::Deserialize;
use toml::Value;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaichatModel {
    pub id: String,
    pub base_url: String,
    pub wire_api: String,
    #[serde(default)]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default)]
    pub context_window: Option<i64>,
    #[serde(default)]
    pub reasoning_efforts: Vec<ReasoningEffort>,
    #[serde(default)]
    pub supports_images: bool,
}

impl MaichatModel {
    pub fn is_supported(&self) -> bool {
        !self.id.is_empty()
            && self
                .context_window
                .is_none_or(|value| (1..=64 * 1024 * 1024).contains(&value))
            && self.wire_api == "responses"
            && (self.base_url.starts_with("https://") || self.base_url.starts_with("http://"))
    }
    /// Apply after the normal original config loader. Model semantics come from
    /// the selected host catalog, not stale per-Codex defaults on disk. None
    /// means the host has no explicit override, not "reuse Codex login config".
    pub fn apply_model_settings(&self, config: &mut Config) {
        config.model_context_window = self.context_window;
        config.model_reasoning_effort = self.reasoning_effort.clone();
        // Preserve the original Core's prompts/tools, but replace its unknown-
        // model metadata with the actual selected host catalog. Otherwise its
        // fallback max window clamps even an explicit larger host window.
        let mut info = codex_models_manager::model_info::model_info_from_slug(&self.id);
        if let Some(window) = self.context_window {
            info.context_window = Some(window);
            info.max_context_window = Some(window);
        }
        // Host suppliers expose effort in the shared catalog, not OpenAI's
        // reasoning-summary protocol. Do not infer support for that extra key.
        info.supports_reasoning_summary_parameter = false;
        info.default_reasoning_level = self.reasoning_effort.clone();
        let mut efforts = self.reasoning_efforts.clone();
        if let Some(selected) = self.reasoning_effort.clone() {
            if !efforts.contains(&selected) {
                efforts.push(selected);
            }
        }
        info.supported_reasoning_levels = efforts
            .into_iter()
            .map(|effort| ReasoningEffortPreset {
                description: effort.as_str().to_owned(),
                effort,
            })
            .collect();
        info.supports_reasoning_effort_updates = !info.supported_reasoning_levels.is_empty();
        info.input_modalities = vec![InputModality::Text];
        if self.supports_images {
            info.input_modalities.push(InputModality::Image);
        }
        config.model_catalog = Some(ModelsResponse { models: vec![info] });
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
        // This host's account root owns every DB/log path. CODEX_SQLITE_HOME
        // may be inherited from a developer shell and is not an account scope.
        let sqlite_home = storage.to_string_lossy().into_owned();
        let log_dir = storage.join("log").to_string_lossy().into_owned();
        ConfigBuilder::default()
            .codex_home(storage)
            .harness_overrides(ConfigOverrides {
                cwd: Some(workspace),
                // New host conversations start restricted, independently of
                // desktop preferences from another engine or identity.
                approval_policy: Some(crate::policy::Policy::Ask.settings().0),
                permission_profile: Some(crate::policy::Policy::Ask.settings().1),
                approvals_reviewer: Some(codex_protocol::config_types::ApprovalsReviewer::User),
                model: Some(self.id.clone()),
                model_provider: Some("maichat".to_owned()),
                codex_self_exe: helper,
                ..Default::default()
            })
            .cli_overrides(vec![
                ("model_providers.maichat".to_owned(), provider),
                ("sqlite_home".to_owned(), Value::String(sqlite_home)),
                ("log_dir".to_owned(), Value::String(log_dir)),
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
    // Validate before init_state_db/ThreadStoreBuilder. Unknown managed paths
    // or non-UTF8 override mismatches must fail before opening any foreign DB.
    anyhow::ensure!(
        config.sqlite.home() == config.codex_home.as_path()
            && config.log_dir == config.codex_home.join("log").to_path_buf()
            && config
                .sqlite
                .logs_db_path()
                .starts_with(config.codex_home.as_path()),
        "MaiChat account-owned database and log roots are required"
    );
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
