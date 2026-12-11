//! MaiChat-owned model credentials. No Codex login, auth.json, keyring or
//! credential-command fallback is selected by this entry point.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use codex_core::config::Config;
use codex_login::AuthManager;
use codex_login::AuthRuntimeConfig;
use codex_login::CodexAuth;
use codex_login::ExternalAuth;
use codex_login::ExternalAuthFuture;
use codex_login::ExternalAuthRefreshContext;
use codex_login::RefreshTokenError;
use codex_protocol::auth::RefreshTokenFailedError;
use codex_protocol::auth::RefreshTokenFailedReason;

/// Errors carry no token or supplier response body.
#[derive(Clone, Copy, Debug)]
pub enum CredentialError {
    Unavailable,
    Revoked,
    Canceled,
}
pub type CredentialFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, CredentialError>> + Send + 'a>>;

/// Implemented by MaiChat's account/model service. Resolve and refresh must
/// validate the captured account generation; logout/replacement returns Revoked.
/// Return only the selected supplier's ephemeral API credential, never a Codex
/// login/session token. The implementation owns fetching and refresh policy.
pub trait MaichatCredentials: Send + Sync {
    fn credential(&self, refresh: bool) -> CredentialFuture<'_>;
}

pub(crate) struct HostAuth(pub(crate) Arc<dyn MaichatCredentials>);
impl ExternalAuth for HostAuth {
    fn resolve(&self) -> ExternalAuthFuture<'_, CodexAuth> {
        Box::pin(async { resolve(self.0.as_ref(), false).await })
    }
    fn refresh(&self, _: ExternalAuthRefreshContext) -> ExternalAuthFuture<'_, CodexAuth> {
        Box::pin(async { resolve(self.0.as_ref(), true).await })
    }
    fn classify_error(&self, error: std::io::Error) -> RefreshTokenError {
        if matches!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Interrupted
        ) {
            RefreshTokenError::Permanent(RefreshTokenFailedError::new(
                RefreshTokenFailedReason::Revoked,
                "MaiChat credentials were revoked or canceled",
            ))
        } else {
            RefreshTokenError::Transient(error)
        }
    }
}

async fn resolve(provider: &dyn MaichatCredentials, refresh: bool) -> std::io::Result<CodexAuth> {
    let value = provider.credential(refresh).await.map_err(|error| {
        let kind = match error {
            CredentialError::Unavailable => std::io::ErrorKind::WouldBlock,
            CredentialError::Revoked => std::io::ErrorKind::PermissionDenied,
            CredentialError::Canceled => std::io::ErrorKind::Interrupted,
        };
        std::io::Error::new(kind, "MaiChat credential provider unavailable")
    })?;
    if value.is_empty() || value.len() > 65536 || value.contains(['\r', '\n', '\0']) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Invalid MaiChat credential",
        ));
    }
    Ok(CodexAuth::from_api_key(&value))
}

pub(crate) fn manager(config: &Config, provider: Arc<dyn MaichatCredentials>) -> Arc<AuthManager> {
    AuthManager::host_owned_with_runtime(
        Arc::new(HostAuth(provider)),
        AuthRuntimeConfig {
            codex_home: config.codex_home.to_path_buf(),
            auth_route_config: config.auth_route_config(),
        },
    )
}
