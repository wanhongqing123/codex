//! Bounded, display-only projection of the current turn. Durable history and all
//! execution/reply authority stay in Core. Snapshot publication shares a fence
//! with original event publication so a host can resume without missing or
//! duplicating deltas. Never replay input receipts or terminal command outcomes.
use crate::history::HistoryItem;
use codex_protocol::ThreadId;
use codex_protocol::items::{AgentMessageContent, TurnItem};
use codex_protocol::protocol::EventMsg;
use codex_protocol::user_input::UserInput;
use serde::Serialize;
use serde_json::{Value, json};

const MAX_ITEMS: usize = 150;
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Serialize)]
pub(crate) struct Snapshot<'a> {
    pub items: &'a [HistoryItem],
    pub running_turn: &'a Option<String>,
    pub history_ready: bool,
}
pub(crate) struct LiveProjection {
    owner: ThreadId,
    items: Vec<HistoryItem>,
    bytes: usize,
    running_turn: Option<String>,
    available: bool,
    history_ready: bool,
}
impl LiveProjection {
    pub fn new(owner: ThreadId, history_ready: bool) -> Self {
        Self {
            owner,
            items: Vec::new(),
            bytes: 0,
            running_turn: None,
            available: true,
            history_ready,
        }
    }
    pub fn snapshot(&self) -> Option<Snapshot<'_>> {
        self.available.then_some(Snapshot {
            items: &self.items,
            running_turn: &self.running_turn,
            history_ready: self.history_ready,
        })
    }
    fn clear(&mut self) {
        self.items.clear();
        self.bytes = 0;
        self.available = true;
    }
    fn replace(&mut self, turn: &str, item: &TurnItem, started: i64, completed: i64) {
        if !self.available || self.running_turn.as_deref() != Some(turn) {
            return;
        }
        let value = match item {
            TurnItem::UserMessage(item) => {
                let content = item
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        UserInput::Text { text, .. } => Some(json!({"type":"text", "text":text})),
                        UserInput::LocalImage { path, .. } => crate::history::desktop_image(path),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                json!({"type":"UserMessage", "id":item.id, "content":content})
            }
            TurnItem::AgentMessage(item) => {
                let text = item
                    .content
                    .iter()
                    .map(|part| match part {
                        AgentMessageContent::Text { text } => text.as_str(),
                    })
                    .collect::<String>();
                json!({"type":"AgentMessage", "id":item.id,
                       "content":[{"type":"Text", "text":text}], "moderation":item.moderation})
            }
            TurnItem::FileChange(item) => {
                json!({"type":"FileChange", "id":item.id, "status":item.status})
            }
            TurnItem::CommandExecution(item) => {
                json!({"type":"CommandExecution", "id":item.id, "status":item.status, "source":item.source})
            }
            TurnItem::McpToolCall(item) => {
                json!({"type":"McpToolCall", "id":item.id, "status":item.status, "tool":item.tool, "server":item.server})
            }
            TurnItem::DynamicToolCall(item) => {
                json!({"type":"DynamicToolCall", "id":item.id, "status":item.status, "tool":item.tool})
            }
            _ => return,
        };
        let id = value["id"].as_str().unwrap_or_default();
        let previous = self.items.iter().position(|entry| entry.item["id"] == id);
        let old_bytes = previous
            .map(|index| self.items[index].item.to_string().len() + 128)
            .unwrap_or(0);
        let new_bytes = value.to_string().len() + 128;
        let total = self
            .bytes
            .saturating_sub(old_bytes)
            .saturating_add(new_bytes);
        if total > MAX_BYTES || (previous.is_none() && self.items.len() >= MAX_ITEMS) {
            self.clear();
            self.available = false;
            return;
        }
        self.bytes = total;
        let mut entry = HistoryItem {
            turn_id: turn.to_owned(),
            started_at_ms: started,
            completed_at_ms: completed,
            item: value,
        };
        if let Some(index) = previous {
            if entry.started_at_ms == 0 {
                entry.started_at_ms = self.items[index].started_at_ms;
            }
            self.items[index] = entry;
        } else {
            self.items.push(entry);
        }
    }
    pub fn observe(&mut self, event: &EventMsg) {
        match event {
            EventMsg::TurnStarted(event) => {
                self.clear();
                self.running_turn = Some(event.turn_id.clone());
            }
            EventMsg::TurnComplete(event)
                if self.running_turn.as_deref() == Some(&event.turn_id) =>
            {
                self.clear();
                self.running_turn = None;
                self.history_ready = true;
            }
            EventMsg::TurnAborted(event)
                if event.turn_id.is_none() || event.turn_id == self.running_turn =>
            {
                let had_turn = self.running_turn.is_some();
                self.clear();
                self.running_turn = None;
                self.history_ready |= had_turn;
            }
            EventMsg::ItemStarted(event) if event.thread_id == self.owner => {
                self.replace(&event.turn_id, &event.item, event.started_at_ms, 0)
            }
            EventMsg::ItemCompleted(event) if event.thread_id == self.owner => self.replace(
                &event.turn_id,
                &event.item,
                event.started_at_ms.unwrap_or(0),
                event.completed_at_ms,
            ),
            EventMsg::AgentMessageContentDelta(event)
                if event.thread_id == self.owner.to_string()
                    && self.running_turn.as_deref() == Some(&event.turn_id)
                    && self.available =>
            {
                let cost = serde_json::to_string(&event.delta)
                    .map(|value| value.len().saturating_sub(2))
                    .unwrap_or(MAX_BYTES);
                if self.bytes.saturating_add(cost) > MAX_BYTES {
                    self.clear();
                    self.available = false;
                    return;
                }
                if let Some(entry) = self
                    .items
                    .iter_mut()
                    .find(|entry| entry.item["id"] == event.item_id)
                {
                    if let Some(Value::String(text)) = entry
                        .item
                        .get_mut("content")
                        .and_then(Value::as_array_mut)
                        .and_then(|parts| parts.first_mut())
                        .and_then(|part| part.get_mut("text"))
                    {
                        text.push_str(&event.delta);
                        self.bytes += cost;
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_protocol::protocol::{AgentMessageContentDeltaEvent, ItemStartedEvent};
    fn owner() -> ThreadId {
        ThreadId::from_string("00000000-0000-0000-0000-000000000001").unwrap()
    }
    fn started(id: &str, kind: &str, text: &str) -> EventMsg {
        let content = if kind == "UserMessage" {
            json!([{"type":"text", "text":text}])
        } else {
            json!([{"type":"Text", "text":text}])
        };
        let item: TurnItem = serde_json::from_value(json!({"type":kind,"id":id,
            "client_id":"owned-private-receipt", "content":content}))
        .unwrap();
        EventMsg::ItemStarted(ItemStartedEvent {
            thread_id: owner(),
            turn_id: "owned-turn".to_owned(),
            item,
            started_at_ms: 10,
        })
    }
    #[test]
    fn snapshot_preserves_local_image_key_without_workspace_or_client_id() {
        let mut projection = LiveProjection::new(owner(), false);
        projection.running_turn = Some("owned-turn".to_owned());
        let mut event = started("owned-photo", "UserMessage", "caption");
        let EventMsg::ItemStarted(start) = &mut event else {
            unreachable!();
        };
        let TurnItem::UserMessage(user) = &mut start.item else {
            unreachable!();
        };
        user.content.push(UserInput::LocalImage {
            path: std::env::temp_dir()
                .join("owned-workspace/.maichat/session-attachments/image-123456ABCdef.png"),
            detail: None,
        });
        projection.observe(&event);
        let snapshot = projection.snapshot().unwrap();
        let item = &snapshot.items[0].item;
        assert_eq!(
            item["content"],
            json!([
                {"type":"text", "text":"caption"},
                {"type":"desktop_image", "key":"123456ABCdef"}
            ])
        );
        assert!(item.get("client_id").is_none());
    }

    #[test]
    fn snapshot_keeps_original_text_and_ids_without_receipts_or_foreign_items() {
        let mut projection = LiveProjection::new(owner(), false);
        projection.running_turn = Some("owned-turn".to_owned());
        projection.observe(&started("owned-user", "UserMessage", "Owned input"));
        projection.observe(&started("owned-agent", "AgentMessage", "Owned prefix "));
        projection.observe(&EventMsg::AgentMessageContentDelta(
            AgentMessageContentDeltaEvent {
                thread_id: owner().to_string(),
                turn_id: "owned-turn".to_owned(),
                item_id: "owned-agent".to_owned(),
                delta: "middle".to_owned(),
            },
        ));
        let mut foreign = started("foreign-item", "AgentMessage", "Must not appear");
        if let EventMsg::ItemStarted(event) = &mut foreign {
            event.thread_id =
                ThreadId::from_string("00000000-0000-0000-0000-000000000002").unwrap();
        }
        projection.observe(&foreign);
        let value = serde_json::to_value(projection.snapshot().unwrap()).unwrap();
        assert_eq!(value["items"][1]["item"]["id"], "owned-agent");
        assert_eq!(
            value["items"][1]["item"]["content"][0]["text"],
            "Owned prefix middle"
        );
        assert_eq!(value["running_turn"], "owned-turn");
        for private in [
            "client_id",
            "owned-private-receipt",
            "foreign-item",
            "terminal",
            "input_receipt",
        ] {
            assert!(!value.to_string().contains(private));
        }
    }
    #[test]
    fn over_budget_live_text_is_unavailable_instead_of_a_truncated_baseline() {
        let mut projection = LiveProjection::new(owner(), false);
        projection.running_turn = Some("owned-turn".to_owned());
        projection.observe(&started("owned-agent", "AgentMessage", "Owned prefix"));
        projection.observe(&EventMsg::AgentMessageContentDelta(
            AgentMessageContentDeltaEvent {
                thread_id: owner().to_string(),
                turn_id: "owned-turn".to_owned(),
                item_id: "owned-agent".to_owned(),
                delta: "x".repeat(MAX_BYTES),
            },
        ));
        assert!(projection.snapshot().is_none());
    }
}
