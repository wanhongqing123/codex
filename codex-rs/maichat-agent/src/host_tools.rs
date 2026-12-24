//! Core owns the dynamic-tool waiter. Only active events create host tickets. History
//! items cannot recreate execution or approval authority. No MCP transport.
use crate::MaichatAgentCommands;
use codex_protocol::dynamic_tools::{
    DynamicToolCallResult, DynamicToolFunctionSpec, DynamicToolSpec,
};
use codex_protocol::items::DynamicToolCallItem;
use codex_protocol::items::TurnItem;
use codex_protocol::protocol::{EventMsg, Op};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;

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
    // An unprotected read never carries a write grant across the ABI.
    #[serde(skip)]
    pub requires_approval: bool,
}

#[derive(Default)]
struct State {
    // The key is host-generated and never supplied by the model. Provider
    // call IDs alone are not unique across turns.
    entries: HashMap<String, Request>,
    interrupted: Option<String>,
}

#[derive(Default)]
pub(crate) struct HostTools {
    state: Mutex<State>,
}

async fn respond(
    commands: &MaichatAgentCommands,
    turn: &str,
    id: String,
    response: DynamicToolCallResult,
) -> anyhow::Result<()> {
    // Submit to the same native control queue as Stop and Send. Never spawn
    // a detached reply task that can outlive this turn or the host owner.
    anyhow::ensure!(
        commands.thread.current_turn_id().await.as_deref() == Some(turn),
        "Host call belongs to a finished turn"
    );
    commands
        .submit(Op::DynamicToolResult { id, response })
        .await?;
    Ok(())
}

impl HostTools {
    pub async fn bind(
        &self,
        commands: &MaichatAgentCommands,
        turn: &str,
        item: &DynamicToolCallItem,
        definitions: &[Definition],
    ) -> Option<Request> {
        if item.namespace.is_some() {
            return None;
        }
        let definition = definitions.iter().find(|d| d.name == item.tool);
        let mut state = self.state.lock().await;
        if state.interrupted.as_deref() == Some(turn)
            || commands.thread.current_turn_id().await.as_deref() != Some(turn)
        {
            return None;
        }
        if definition.is_none()
            || state.entries.len() >= 64
            || item.id.is_empty()
            || item.id.len() > 512
            || turn.is_empty()
            || turn.len() > 512
            || !item.arguments.is_object()
            || serde_json::to_vec(&item.arguments).ok()?.len() > 65536
        {
            drop(state);
            let _ = respond(
                commands,
                turn,
                item.id.clone(),
                DynamicToolCallResult::Error {
                    error_message: "Host tool is unavailable or exceeds its admission budget"
                        .into(),
                },
            )
            .await;
            return None;
        }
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
            requires_approval: definition?.requires_approval,
        };
        state.entries.insert(request.id.clone(), request.clone());
        Some(request)
    }

    pub async fn publish_pending(&self, mut publish: impl FnMut(&Request)) {
        for request in self.state.lock().await.entries.values() {
            if request.requires_approval && !request.approval_granted {
                publish(request);
            }
        }
    }

    pub async fn decide(
        &self,
        commands: &MaichatAgentCommands,
        id: &str,
        choice: &str,
    ) -> anyhow::Result<Option<Request>> {
        let mut state = self.state.lock().await;
        let request = state
            .entries
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("Host approval is no longer live"))?;
        anyhow::ensure!(
            request.requires_approval && !request.approval_granted
                && commands.thread.current_turn_id().await.as_ref() == Some(&request.turn_id),
            "Host approval is no longer live"
        );
        match choice {
            "allow" => {
                request.approval_granted = true;
                Ok(Some(request.clone()))
            }
            "deny" => {
                let request = state.entries.remove(id).expect("checked under lock");
                drop(state);
                respond(
                    commands,
                    &request.turn_id,
                    request.call_id,
                    DynamicToolCallResult::Error {
                        error_message:
                            "The user denied this tool call. Do not repeat the same action.".into(),
                    },
                )
                .await?;
                Ok(None)
            }
            _ => anyhow::bail!("Unknown host approval choice"),
        }
    }

    pub async fn complete(
        &self,
        commands: &MaichatAgentCommands,
        id: &str,
        result: DynamicToolCallResult,
    ) -> anyhow::Result<()> {
        let mut state = self.state.lock().await;
        anyhow::ensure!(
            state
                .entries
                .get(id)
                .is_some_and(|entry| !entry.requires_approval || entry.approval_granted),
            "Host tool is no longer live or was not approved"
        );
        let request = state.entries.remove(id).expect("checked under lock");
        drop(state);
        respond(commands, &request.turn_id, request.call_id, result).await
    }

    // Core publishes ItemCompleted even when an individual call is canceled
    // without stopping the turn. Retire outstanding work on terminal events too.
    pub async fn retire(&self, event: &EventMsg) -> Vec<String> {
        let (turn, call) = match event {
            EventMsg::ItemCompleted(e) => match &e.item {
                TurnItem::DynamicToolCall(item) => (Some(&e.turn_id), Some(&item.id)),
                _ => return vec![],
            },
            EventMsg::TurnComplete(e) => (Some(&e.turn_id), None),
            EventMsg::TurnAborted(e) => (e.turn_id.as_ref(), None),
            EventMsg::ShutdownComplete => (None, None),
            _ => return vec![],
        };
        let mut state = self.state.lock().await;
        let mut ids = Vec::new();
        state.entries.retain(|id, entry| {
            let remove = turn.is_none_or(|t| *t == entry.turn_id)
                && call.is_none_or(|c| *c == entry.call_id);
            if remove {
                ids.push(id.clone());
            }
            !remove
        });
        ids
    }

    pub async fn cancel_all(&self, commands: &MaichatAgentCommands) -> Vec<String> {
        let mut state = self.state.lock().await;
        state.interrupted = commands.thread.current_turn_id().await;
        state.entries.drain().map(|(id, _)| id).collect()
    }
}
