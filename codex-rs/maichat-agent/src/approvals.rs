//! UI metadata over original live Core reply handles. No policy or writable
//! approval state is mirrored here; Core claims the original callback nonce.
use crate::MaichatAgentCommands;
use codex_core::{ApprovalReply, ReplyTo};
use codex_protocol::approvals::{
    ApplyPatchApprovalRequestEvent, ExecApprovalRequestEvent, NetworkPolicyRuleAction,
};
use codex_protocol::protocol::ReviewDecision;
use codex_protocol::request_permissions::{
    PermissionGrantScope, RequestPermissionProfile, RequestPermissionsEvent,
    RequestPermissionsResponse,
};
use serde::Serialize;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use tokio::sync::Mutex;

type Closed = Pin<Box<dyn Future<Output = ()> + Send>>;
#[derive(Clone, Serialize)]
pub(crate) struct Choice {
    pub key: String,
    pub title: String,
    pub kind: &'static str,
}
#[derive(Clone, Serialize)]
pub(crate) struct LiveApproval {
    pub id: String,
    pub call_id: String,
    pub turn_id: String,
    pub title: &'static str,
    pub summary: String,
    pub choices: Vec<Choice>,
}
enum Reply {
    Decision(ApprovalReply, Vec<ReviewDecision>),
    Permissions(
        ReplyTo<RequestPermissionsResponse>,
        RequestPermissionProfile,
    ),
}
struct Pending {
    display: LiveApproval,
    reply: Reply,
}
#[derive(Default)]
pub(crate) struct Approvals {
    entries: Mutex<HashMap<String, Pending>>,
}
fn choice(decision: &ReviewDecision, index: usize) -> Choice {
    let (title, kind) = match decision {
        ReviewDecision::Approved => ("Allow once", "approve"),
        ReviewDecision::ApprovedForSession => ("Allow for this session", "remember"),
        ReviewDecision::ApprovedExecpolicyAmendment { .. } => {
            ("Allow and save command rule", "remember")
        }
        ReviewDecision::ApprovedMcpPolicyAmendment => ("Allow and save tool policy", "remember"),
        ReviewDecision::NetworkPolicyAmendment {
            network_policy_amendment,
        } => {
            if network_policy_amendment.action == NetworkPolicyRuleAction::Allow {
                ("Save network allow rule", "remember")
            } else {
                ("Save network deny rule", "reject")
            }
        }
        ReviewDecision::Abort => ("Stop", "reject"),
        _ => ("Deny", "reject"),
    };
    Choice {
        key: index.to_string(),
        title: title.to_owned(),
        kind,
    }
}
impl Approvals {
    async fn retain(
        &self,
        display: LiveApproval,
        reply: Reply,
        closed: Closed,
    ) -> anyhow::Result<Option<(LiveApproval, Closed)>> {
        let mut entries = self.entries.lock().await;
        // Rejecting an over-budget handle releases its original Core wait.
        anyhow::ensure!(
            entries.len() < 64
                && display.summary.len() <= 256 * 1024
                && !display.choices.is_empty(),
            "Approval display budget exceeded"
        );
        if entries.contains_key(&display.id) {
            return Ok(None);
        }
        entries.insert(
            display.id.clone(),
            Pending {
                display: display.clone(),
                reply,
            },
        );
        Ok(Some((display, closed)))
    }
    pub async fn bind_exec(
        &self,
        commands: &MaichatAgentCommands,
        request: &ExecApprovalRequestEvent,
    ) -> anyhow::Result<Option<(LiveApproval, Closed)>> {
        let Some(id) = request.reply_id else {
            return Ok(None);
        };
        let Some(reply) = commands.exec_approval_reply(request).await else {
            return Ok(None);
        };
        let closed = Box::pin(reply.closed());
        let decisions = request
            .effective_available_decisions()
            .into_iter()
            .filter(|d| !matches!(d, ReviewDecision::TimedOut))
            .collect::<Vec<_>>();
        let mut summary = format!(
            "Command arguments:\n{}\n\nWorking directory:\n{}",
            serde_json::to_string_pretty(&request.command)?,
            request.cwd
        );
        if let Some(reason) = &request.reason {
            summary.push_str(&format!("\n\nReason:\n{reason}"));
        }
        if let Some(permissions) = &request.additional_permissions {
            summary.push_str(&format!(
                "\n\nRequested permissions:\n{}",
                serde_json::to_string_pretty(permissions)?
            ));
        }
        if let Some(network) = &request.network_approval_context {
            summary.push_str(&format!(
                "\n\nNetwork destination:\n{}",
                serde_json::to_string_pretty(network)?
            ));
        }
        if let Some(rule) = &request.proposed_execpolicy_amendment {
            summary.push_str(&format!(
                "\n\nProposed remembered command prefix:\n{}",
                serde_json::to_string_pretty(rule.command())?
            ));
        }
        let display = LiveApproval {
            id: id.to_string(),
            call_id: request.call_id.clone(),
            turn_id: request.turn_id.clone(),
            title: "Command approval",
            summary,
            choices: decisions
                .iter()
                .enumerate()
                .map(|(i, d)| choice(d, i))
                .collect(),
        };
        self.retain(display, Reply::Decision(reply, decisions), closed)
            .await
    }
    pub async fn bind_patch(
        &self,
        commands: &MaichatAgentCommands,
        request: &ApplyPatchApprovalRequestEvent,
    ) -> anyhow::Result<Option<(LiveApproval, Closed)>> {
        let Some(id) = request.reply_id else {
            return Ok(None);
        };
        let Some(reply) = commands.patch_approval_reply(request).await else {
            return Ok(None);
        };
        let closed = Box::pin(reply.closed());
        // Only an ordinary file change can use Core's per-file session
        // cache. Retries, escalations and directory grants remain one-shot.
        let remember = request.grant_root.is_none()
            && request.reason.is_none()
            && !request.changes.is_empty()
            && commands.policy().await == Some(crate::policy::Policy::Assisted);
        let mut decisions = vec![
            ReviewDecision::Approved,
            ReviewDecision::denied("User denied file changes"),
            ReviewDecision::Abort,
        ];
        if remember {
            // Keep the less permissive one-time action available too.
            decisions.insert(0, ReviewDecision::ApprovedForSession);
        }
        let display = LiveApproval {
            id: id.to_string(),
            call_id: request.call_id.clone(),
            turn_id: request.turn_id.clone(),
            title: "File change approval",
            summary: format!(
                "{}\n{}",
                request.reason.as_deref().unwrap_or_default(),
                serde_json::to_string_pretty(&request.changes)?
            ),
            choices: decisions
                .iter()
                .enumerate()
                .map(|(i, d)| choice(d, i))
                .collect(),
        };
        self.retain(display, Reply::Decision(reply, decisions), closed)
            .await
    }
    pub async fn bind_permissions(
        &self,
        commands: &MaichatAgentCommands,
        request: &RequestPermissionsEvent,
    ) -> anyhow::Result<Option<(LiveApproval, Closed)>> {
        let Some(id) = request.reply_id else {
            return Ok(None);
        };
        let Some(reply) = commands.permissions_reply(request).await else {
            return Ok(None);
        };
        let closed = Box::pin(reply.closed());
        let display = LiveApproval {
            id: id.to_string(),
            call_id: request.call_id.clone(),
            turn_id: request.turn_id.clone(),
            title: "Permission request",
            summary: format!(
                "{}\n{}",
                request.reason.as_deref().unwrap_or_default(),
                serde_json::to_string_pretty(&request.permissions)?
            ),
            choices: vec![
                Choice {
                    key: "allow_turn".to_owned(),
                    title: "Allow for this turn".to_owned(),
                    kind: "approve",
                },
                Choice {
                    key: "deny".to_owned(),
                    title: "Deny".to_owned(),
                    kind: "reject",
                },
            ],
        };
        self.retain(
            display,
            Reply::Permissions(reply, request.permissions.clone()),
            closed,
        )
        .await
    }
    pub async fn remove_closed_and_publish(&self, id: &str, publish: impl FnOnce()) {
        let mut entries = self.entries.lock().await;
        entries.remove(id);
        publish();
    }
    pub async fn publish_snapshot(&self, mut publish: impl FnMut(&LiveApproval)) {
        let entries = self.entries.lock().await;
        for pending in entries.values() {
            publish(&pending.display);
        }
    }
    pub async fn decide(&self, id: &str, key: &str) -> anyhow::Result<()> {
        let mut entries = self.entries.lock().await;
        let pending = entries
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Approval is no longer live"))?;
        let index = pending
            .display
            .choices
            .iter()
            .position(|choice| choice.key == key)
            .ok_or_else(|| anyhow::anyhow!("Unknown approval choice"))?;
        let pending = entries.remove(id).expect("same lock checked entry");
        drop(entries);
        match pending.reply {
            Reply::Decision(reply, decisions) => reply.send(decisions[index].clone()).await?,
            Reply::Permissions(reply, permissions) => {
                reply
                    .send(RequestPermissionsResponse {
                        permissions: if key == "allow_turn" {
                            permissions
                        } else {
                            RequestPermissionProfile::default()
                        },
                        scope: PermissionGrantScope::Turn,
                        strict_auto_review: false,
                    })
                    .await?
            }
        }
        Ok(())
    }
}
