use std::sync::Arc;
use std::time::Duration;

use codex_core::StartThreadOptions;
use codex_exec_server::EnvironmentManager;
use codex_extension_api::ExtensionRegistryBuilder;
use codex_maichat_agent::MaichatEngine;
use codex_maichat_agent::credentials::{CredentialFuture, MaichatCredentials};
use codex_maichat_agent::host_model::MaichatModel;
struct OwnedCredentials;
impl MaichatCredentials for OwnedCredentials {
    fn credential(&self, _: bool) -> CredentialFuture<'_> {
        Box::pin(async { Ok("owned-loopback-not-a-real-key".to_owned()) })
    }
}
use tempfile::TempDir;

/// An owned backend startup/shutdown control. Never submits a model prompt,
/// reads the user's Codex home, or starts app-server/CLI transport.
#[test]
fn owned_engine_starts_and_shuts_down_without_host_transport() -> anyhow::Result<()> {
    // Same 8MiB host/worker stack and pinned-root contract used by
    // core/tests/common/test_codex.rs::run_test_with_large_stack.
    std::thread::Builder::new()
        .name("maichat-owned-lifecycle".to_owned())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()?;
            runtime.block_on(Box::pin(owned_lifecycle()))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("owned lifecycle worker panicked"))?
}

async fn owned_lifecycle() -> anyhow::Result<()> {
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    std::fs::write(
        home.path().join("config.toml"),
        r#"
model = "owned-model"
model_provider = "owned"
[model_providers.owned]
name = "Owned non-model lifecycle control"
base_url = "http://127.0.0.1:9/v1"
wire_api = "responses"
requires_openai_auth = false
"#,
    )?;
    // This startup-only control explicitly offers no shell/filesystem executor.
    // Actual host execution is a separate capability, not a fabricated helper path.
    std::fs::write(
        home.path().join("environments.toml"),
        r#"default = "none"
include_local = false
"#,
    )?;
    let model = MaichatModel {
        id: "owned-model".to_owned(),
        base_url: "http://127.0.0.1:9/v1".to_owned(),
        wire_api: "responses".to_owned(),
        reasoning_effort: None,
        context_window: None,
        reasoning_efforts: Vec::new(),
        supports_images: false,
    };
    let config = model
        .config_builder(
            home.path().to_path_buf(),
            workspace.path().to_path_buf(),
            None,
        )
        .build()
        .await?;
    let environments = Arc::new(
        EnvironmentManager::from_codex_home(
            config.codex_home.clone(),
            None,
            config.http_client_factory(),
        )
        .await?,
    );
    let engine = MaichatEngine::from_config(
        &config,
        environments,
        Arc::new(ExtensionRegistryBuilder::new().build()),
        Arc::new(OwnedCredentials),
    )
    .await?;
    let agent = tokio::time::timeout(
        Duration::from_secs(10),
        engine.start(StartThreadOptions::new(config)),
    )
    .await??;
    let (commands, _events) = agent.into_parts();
    assert_eq!(
        commands.thread_id(),
        commands.configured().session_id.into()
    );
    tokio::time::timeout(Duration::from_secs(10), commands.shutdown()).await??;
    Ok(())
}
