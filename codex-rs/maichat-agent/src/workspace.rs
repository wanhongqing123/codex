//! Host-only controls for a live root. Workspace changes use the original
//! settings queue, and remove remembered approvals from the previous directory.
use crate::MaichatAgentCommands;
use codex_protocol::protocol::{ThreadSettingsOverrides, TurnEnvironmentRequests};
use codex_utils_absolute_path::AbsolutePathBuf;
use std::path::Path;

pub(crate) fn directory(path: &Path) -> anyhow::Result<AbsolutePathBuf> {
    anyhow::ensure!(path.is_absolute() && path.is_dir(), "invalid directory");
    let canonical = path.canonicalize()?;
    anyhow::ensure!(canonical.parent().is_some(), "root directory");
    Ok(AbsolutePathBuf::from_absolute_path(canonical)?)
}

pub(crate) fn owned_image(cwd: &Path, path: &Path) -> bool {
    let Ok(root) = cwd.canonicalize() else {
        return false;
    };
    let Ok(file) = path.canonicalize() else {
        return false;
    };
    file.is_file() && file.parent() == Some(root.join(".maichat/session-attachments").as_path())
}

impl MaichatAgentCommands {
    pub(crate) async fn manage_session(
        &self,
        action: &str,
        value: Option<&str>,
    ) -> anyhow::Result<AbsolutePathBuf> {
        let current = self.thread.configured_snapshot().await;
        anyhow::ensure!(current.parent_thread_id.is_none(), "not a root");
        match action {
            "workspace" => return Ok(current.cwd().clone()),
            "persist" => {
                self.thread.ensure_rollout_materialized().await;
                self.thread.checkpoint_thread_settings().await?;
            }
            "rename" => {
                let name = value.unwrap_or_default().trim();
                anyhow::ensure!(
                    !name.is_empty()
                        && name.chars().count() <= 120
                        && !name.chars().any(char::is_control),
                    "invalid title"
                );
                self.thread.ensure_rollout_materialized().await;
                self.thread
                    .update_thread_metadata(
                        codex_thread_store::ThreadMetadataPatch {
                            name: Some(Some(name.to_owned())),
                            ..Default::default()
                        },
                        false,
                    )
                    .await?;
            }
            "set_workspace" => {
                anyhow::ensure!(!self.thread.has_active_turn().await, "thread busy");
                let cwd = directory(Path::new(value.unwrap_or_default()))?;
                let requests = current
                    .environment_selections()
                    .iter()
                    .cloned()
                    .map(|selection| {
                        let mut request = selection.into_request();
                        request.cwd = cwd.clone().into();
                        request.workspace_roots = vec![cwd.clone().into()];
                        request
                    })
                    .collect();
                self.thread.ensure_rollout_materialized().await;
                self.thread
                    .update_thread_settings(ThreadSettingsOverrides {
                        environments: Some(TurnEnvironmentRequests::new(cwd.clone(), requests)),
                        runtime_workspace_roots: Some(vec![cwd.clone()]),
                        ..Default::default()
                    })
                    .await?;
                self.thread.clear_cached_tool_approvals().await;
                self.thread.checkpoint_thread_settings().await?;
                anyhow::ensure!(
                    self.thread.configured_snapshot().await.cwd() == &cwd,
                    "directory change rejected"
                );
                return Ok(cwd);
            }
            _ => anyhow::bail!("unknown host operation"),
        }
        Ok(current.cwd().clone())
    }
}
