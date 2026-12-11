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
