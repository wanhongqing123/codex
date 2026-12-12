//! Original Core dynamic-tool waiters, with one-use host identities. History
//! items cannot recreate execution or approval authority. No MCP transport.
use crate::MaichatAgentCommands;
use codex_protocol::dynamic_tools::{
    DynamicToolCallResult, DynamicToolFunctionSpec, DynamicToolSpec,
};
use codex_protocol::items::DynamicToolCallItem;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as SyncMutex};
use tokio::sync::{Mutex, oneshot};

static NEXT: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Definition {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
    pub requires_approval: bool,
}
pub(crate) fn validate(definitions: &[Definition]) -> bool {
    let mut names = HashSet::new();
    definitions.len() <= 64
        && definitions.iter().all(|d| {
            !d.name.is_empty()
                && d.name.len() <= 128
                && d.name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                && names.insert(&d.name)
                && !d.description.is_empty()
                && d.description.len() <= 8192
                && d.input_schema.is_object()
        })
}
pub(crate) fn specs(definitions: &[Definition]) -> Vec<DynamicToolSpec> {
    definitions
        .iter()
        .map(|d| {
            DynamicToolSpec::Function(DynamicToolFunctionSpec {
                name: d.name.clone(),
                description: d.description.clone(),
                input_schema: d.input_schema.clone(),
                output_schema: None,
                defer_loading: false,
            })
        })
        .collect()
}

#[derive(Clone, Serialize)]
pub(crate) struct Request {
    pub id: String,
    pub call_id: String,
    pub turn_id: String,
    pub tool: String,
    pub arguments: serde_json::Value,
    pub approval_granted: bool,
}
pub(crate) type LiveReply = Arc<SyncMutex<Option<codex_core::DynamicToolReply>>>;

fn reply_open(reply: &LiveReply) -> bool {
    reply
        .lock()
        .ok()
        .is_some_and(|r| r.as_ref().is_some_and(|r| !r.is_closed()))
}

struct Pending {
    request: Request,
    approved: bool,
    requires_approval: bool,
    response: oneshot::Sender<DynamicToolCallResult>,
    reply: LiveReply,
}
#[derive(Default)]
pub(crate) struct HostTools {
    entries: Mutex<HashMap<String, Pending>>,
}
pub(crate) struct Bound {
    pub request: Request,
    pub requires_approval: bool,
    pub reply: LiveReply,
    pub response: oneshot::Receiver<DynamicToolCallResult>,
}
impl HostTools {
    pub async fn bind(
        &self,
        commands: &MaichatAgentCommands,
        turn: &str,
        item: &DynamicToolCallItem,
        definitions: &[Definition],
    ) -> Option<Bound> {
        if item.namespace.is_some() {
            return None;
        }
        let definition = definitions.iter().find(|d| d.name == item.tool)?;
        let mut entries = self.entries.lock().await;
        let reply = commands.claim_dynamic_tool_reply(turn, &item.id).await?;
        if reply.is_closed() {
            return None;
        }
        if entries.len() >= 64
            || item.id.is_empty()
            || item.id.len() > 512
            || turn.is_empty()
            || turn.len() > 512
            || !item.arguments.is_object()
            || serde_json::to_vec(&item.arguments).ok()?.len() > 65536
        {
            let _ = reply.send(DynamicToolCallResult::Error {
                error_message: "Host tool call exceeds the admission budget".into(),
            });
            return None;
        }
        let reply = Arc::new(SyncMutex::new(Some(reply)));
        let nonce = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .ok()?;
        let request = Request {
            id: format!("host-tool-{nonce}"),
            call_id: item.id.clone(),
            turn_id: turn.to_owned(),
            tool: item.tool.clone(),
            arguments: item.arguments.clone(),
            approval_granted: false,
        };
        let (sender, response) = oneshot::channel();
        entries.insert(
            request.id.clone(),
            Pending {
                request: request.clone(),
                approved: !definition.requires_approval,
                requires_approval: definition.requires_approval,
                response: sender,
                reply: Arc::clone(&reply),
            },
        );
        Some(Bound {
            request,
            requires_approval: definition.requires_approval,
            reply,
            response,
        })
    }
    pub async fn publish_pending(&self, mut publish: impl FnMut(&Request)) {
        for entry in self.entries.lock().await.values() {
            if entry.requires_approval && !entry.approved && reply_open(&entry.reply) {
                publish(&entry.request);
            }
        }
    }
    pub async fn decide(&self, id: &str, choice: &str) -> anyhow::Result<Option<Request>> {
        let mut entries = self.entries.lock().await;
        let entry = entries
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("Host approval is no longer live"))?;
        anyhow::ensure!(
            entry.requires_approval
                && !entry.approved
                && !entry.response.is_closed()
                && reply_open(&entry.reply),
            "Host approval is no longer live"
        );
        match choice {
            "allow" => {
                entry.approved = true;
                entry.request.approval_granted = true;
                Ok(Some(entry.request.clone()))
            }
            "deny" => {
                let entry = entries.remove(id).expect("checked under lock");
                let _ = entry.response.send(DynamicToolCallResult::Error {
                    error_message: "The user denied this tool call. Do not repeat the same action."
                        .into(),
                });
                Ok(None)
            }
            _ => anyhow::bail!("Unknown host approval choice"),
        }
    }
    pub async fn complete(&self, id: &str, result: DynamicToolCallResult) -> anyhow::Result<()> {
        let mut entries = self.entries.lock().await;
        let entry = entries
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Host tool is no longer live"))?;
        anyhow::ensure!(
            entry.approved && !entry.response.is_closed() && reply_open(&entry.reply),
            "Host tool has not been approved or was canceled"
        );
        let entry = entries.remove(id).expect("checked under lock");
        entry
            .response
            .send(result)
            .map_err(|_| anyhow::anyhow!("Host tool was canceled"))
    }
    pub async fn remove(&self, id: &str) {
        self.entries.lock().await.remove(id);
    }
    pub async fn cancel_all(&self) {
        self.entries.lock().await.clear();
    }
}

pub(crate) async fn wait_closed(reply: &LiveReply) {
    let closed = reply.lock().ok().and_then(|reply| {
        reply
            .as_ref()
            .filter(|reply| !reply.is_closed())
            .map(|reply| reply.closed())
    });
    if let Some(closed) = closed {
        closed.await;
    }
}
pub(crate) fn send_reply(reply: &LiveReply, result: DynamicToolCallResult) {
    if let Ok(mut reply) = reply.lock() {
        if let Some(reply) = reply.take() {
            let _ = reply.send(result);
        }
    }
}
