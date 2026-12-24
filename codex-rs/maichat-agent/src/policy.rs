//! Trusted desktop settings for one original native thread. The engine owns
//! the accepted policy, constraints and durable thread metadata.
use crate::MaichatAgentCommands;
use codex_protocol::config_types::ApprovalsReviewer;
use codex_protocol::models::PermissionProfile;
use codex_protocol::protocol::{AskForApproval, ThreadSettingsOverrides};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Policy {
    Ask,
    Assisted,
    FullAccess,
}

impl Policy {
    pub(crate) fn settings(self) -> (AskForApproval, PermissionProfile) {
        match self {
            Self::Ask => (
                AskForApproval::UnlessTrusted,
                PermissionProfile::read_only(),
            ),
            Self::Assisted => (AskForApproval::OnRequest, PermissionProfile::read_only()),
            Self::FullAccess => (AskForApproval::Never, PermissionProfile::Disabled),
        }
    }

    pub(crate) fn from_settings(
        policy: AskForApproval,
        profile: &PermissionProfile,
    ) -> Option<Self> {
        [Self::Ask, Self::Assisted, Self::FullAccess]
            .into_iter()
            .find(|mode| {
                let (expected, permissions) = mode.settings();
                expected == policy && profile == &permissions
            })
    }
}

impl MaichatAgentCommands {
    pub(crate) async fn policy(&self) -> Option<Policy> {
        let current = self.thread.configured_snapshot().await;
        if current.approvals_reviewer != ApprovalsReviewer::User {
            return None;
        }
        Policy::from_settings(current.approval_policy, &current.permission_profile)
    }

    pub(crate) async fn select_policy(&self, mode: Policy) -> anyhow::Result<()> {
        // Never change a running turn or answer its outstanding approval.
        anyhow::ensure!(!self.thread.has_active_turn().await, "thread busy");
        anyhow::ensure!(self.policy().await.is_some(), "unmanaged policy required");
        let (approval_policy, permission_profile) = mode.settings();
        self.thread
            .update_thread_settings(ThreadSettingsOverrides {
                approval_policy: Some(approval_policy),
                approvals_reviewer: Some(ApprovalsReviewer::User),
                permission_profile: Some(permission_profile),
                ..Default::default()
            })
            .await?;
        self.thread.clear_cached_tool_approvals().await;
        anyhow::ensure!(self.policy().await == Some(mode), "policy constrained");
        Ok(())
    }
}
