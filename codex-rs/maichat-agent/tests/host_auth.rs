use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use codex_login::{
    AuthManager, AuthRuntimeConfig, CodexAuth, ExternalAuth, ExternalAuthFuture,
    ExternalAuthRefreshContext,
};
use codex_maichat_agent::host_model::MaichatModel;
use tempfile::TempDir;

struct Host {
    state: AtomicUsize,
}
impl ExternalAuth for Host {
    fn resolve(&self) -> ExternalAuthFuture<'_, CodexAuth> {
        Box::pin(async move {
            match self.state.load(Ordering::SeqCst) {
                0 => Ok(CodexAuth::from_api_key("owned-host-A")),
                1 => Ok(CodexAuth::from_api_key("owned-host-B")),
                _ => Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "owned host revoked",
                )),
            }
        })
    }
    fn refresh(&self, _: ExternalAuthRefreshContext) -> ExternalAuthFuture<'_, CodexAuth> {
        self.resolve()
    }
}

#[test]
fn host_credentials_never_fall_back_to_codex_login_file() -> anyhow::Result<()> {
    std::thread::Builder::new()
        .name("maichat-owned-auth".to_owned())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()?;
            runtime.block_on(Box::pin(control()))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("owned auth control panicked"))?
}

async fn control() -> anyhow::Result<()> {
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    // A different owned credential is deliberately available in the legacy
    // file. Revocation must never reveal/use it as an ambient fallback.
    let legacy = r#"{"OPENAI_API_KEY":"owned-codex-file-must-not-be-used"}"#;
    std::fs::write(home.path().join("auth.json"), legacy)?;
    let config = MaichatModel {
        id: "owned-model".to_owned(),
        base_url: "http://127.0.0.1:9/v1".to_owned(),
        wire_api: "responses".to_owned(),
        reasoning_effort: None,
        context_window: None,
        reasoning_efforts: Vec::new(),
        supports_images: false,
    }
    .config_builder(
        home.path().to_path_buf(),
        workspace.path().to_path_buf(),
        None,
    )
    .build()
    .await?;
    let host = Arc::new(Host {
        state: AtomicUsize::new(0),
    });
    let manager = AuthManager::host_owned_with_runtime(
        host.clone(),
        AuthRuntimeConfig {
            codex_home: home.path().to_path_buf(),
            auth_route_config: config.auth_route_config(),
        },
    );
    assert!(manager.auth_cached().is_none());
    assert_eq!(
        manager.auth().await.unwrap().api_key(),
        Some("owned-host-A")
    );
    host.state.store(1, Ordering::SeqCst);
    assert_eq!(
        manager.auth().await.unwrap().api_key(),
        Some("owned-host-B")
    );
    host.state.store(2, Ordering::SeqCst);
    assert!(manager.auth().await.is_none());
    assert!(manager.auth_cached().is_none());
    host.state.store(0, Ordering::SeqCst);
    assert_eq!(
        manager.auth().await.unwrap().api_key(),
        Some("owned-host-A")
    );
    host.state.store(2, Ordering::SeqCst);
    assert!(manager.refresh_token_from_authority().await.is_err());
    assert!(manager.auth_cached().is_none());
    host.state.store(0, Ordering::SeqCst);
    assert!(manager.set_external_auth(host.clone()).await.is_ok());
    assert!(manager.auth().await.is_some());
    let revoked = Arc::new(Host {
        state: AtomicUsize::new(2),
    });
    assert!(manager.set_external_auth(revoked).await.is_err());
    assert!(manager.auth().await.is_none());
    assert!(manager.auth_cached().is_none());
    assert_eq!(
        std::fs::read_to_string(home.path().join("auth.json"))?,
        legacy
    );
    assert!(!home.path().join("auth.json.tmp").exists());
    Ok(())
}

#[test]
fn host_model_metadata_overrides_existing_codex_defaults() -> anyhow::Result<()> {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| -> anyhow::Result<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(Box::pin(async {
                use codex_protocol::openai_models::ReasoningEffort;
                let home = TempDir::new()?;
                let workspace = TempDir::new()?;
                std::fs::write(
                    home.path().join("config.toml"),
                    "model_reasoning_effort=\"low\"\nmodel_context_window=4096\n[features]\ninstant_interrupt=true\n",
                )?;
                let selected: MaichatModel = serde_json::from_value(serde_json::json!({
                    "id":"owned-model","base_url":"http://127.0.0.1:9/v1","wire_api":"responses",
                    "reasoning_effort":"high", "context_window":1048576, "reasoning_efforts":["low","high","max"], "supports_images":false
                }))?;
                assert!(selected.is_supported());
                let mut config = selected
                    .config_builder(home.path().to_owned(), workspace.path().to_owned(), None)
                    .build()
                    .await?;
                assert_eq!(config.sqlite.home(), config.codex_home.as_path());
                assert_eq!(config.log_dir, home.path().join("log"));
                assert!(config.sqlite.logs_db_path().starts_with(home.path()));
                assert_eq!(config.model_reasoning_effort, Some(ReasoningEffort::Low));
                assert_eq!(config.model_context_window, Some(4096));
                assert!(!config.features.enabled(codex_features::Feature::InstantInterrupt));
                selected.apply_model_settings(&mut config);
                assert_eq!(config.model_reasoning_effort, Some(ReasoningEffort::High));
                assert_eq!(config.model_context_window, Some(1048576));
            let selected_info = &config.model_catalog.as_ref().unwrap().models[0];
            assert_eq!(selected_info.slug, "owned-model");
            assert_eq!(selected_info.max_context_window, Some(1048576));
            assert_eq!(selected_info.input_modalities, vec![codex_protocol::openai_models::InputModality::Text]);
            assert_eq!(selected_info.supported_reasoning_levels.len(), 3);
                let absent: MaichatModel = serde_json::from_value(serde_json::json!({
                    "id":"owned-model","base_url":"http://127.0.0.1:9/v1","wire_api":"responses"
                }))?;
                absent.apply_model_settings(&mut config);
                assert!(
                    config.model_reasoning_effort.is_none()
                        && config.model_context_window.is_none()
                );
                std::fs::write(home.path().join("environments.toml"), "default=\"none\"\ninclude_local=false\n")?;
                let other_home = TempDir::new()?;
                let other = selected.config_builder(other_home.path().to_owned(), workspace.path().to_owned(), None).build().await?;
                let foreign_db = other.sqlite.state_db_path();
                assert!(!foreign_db.exists());
                let environments = Arc::new(codex_exec_server::EnvironmentManager::from_codex_home(
                    config.codex_home.clone(), None, config.http_client_factory()).await?);
                config.sqlite = other.sqlite;
                struct UnusedCredential;
                impl codex_maichat_agent::credentials::MaichatCredentials for UnusedCredential {
                    fn credential(&self, _: bool) -> codex_maichat_agent::credentials::CredentialFuture<'_> {
                        Box::pin(async { Err(codex_maichat_agent::credentials::CredentialError::Unavailable) })
                    }
                }
                assert!(codex_maichat_agent::MaichatEngine::from_config(&config, environments,
                    Arc::new(codex_extension_api::ExtensionRegistryBuilder::new().build()), Arc::new(UnusedCredential)).await.is_err());
                assert!(!foreign_db.exists(), "foreign database opened before owner validation");
                Ok(())
            }))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("Owned host metadata test panicked"))?
}
