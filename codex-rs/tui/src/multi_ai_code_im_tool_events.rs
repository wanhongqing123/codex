//! Additive, bounded tool telemetry on the existing authenticated IM data channel.
//! Keep upstream item fields intact; do not scrape terminal cells or expose reasoning.

use codex_app_server_protocol::ThreadItemPayload;
use serde_json::Value;
use serde_json::json;

pub(crate) const TOOL_OUTPUT_CHUNK_BYTES: usize = 16 * 1024;
const MAX_TOOL_SNAPSHOT_BYTES: usize = 256 * 1024;

pub(crate) struct ToolEventContext<'a> {
    pub thread_id: &'a str,
    pub turn_id: &'a str,
    pub item_id: &'a str,
    pub reply_id: &'a str,
    pub task_id: Option<&'a str>,
    pub sequence: u64,
}

pub(crate) fn tool_item_type(item: &ThreadItemPayload) -> Option<&'static str> {
    match item {
        ThreadItemPayload::CommandExecution { .. } => Some("commandExecution"),
        ThreadItemPayload::FileChange { .. } => Some("fileChange"),
        ThreadItemPayload::McpToolCall { .. } => Some("mcpToolCall"),
        ThreadItemPayload::DynamicToolCall { .. } => Some("dynamicToolCall"),
        ThreadItemPayload::WebSearch(_) => Some("webSearch"),
        ThreadItemPayload::ImageGeneration(_) => Some("imageGeneration"),
        ThreadItemPayload::CollabAgentToolCall { .. } => Some("collabAgentToolCall"),
        ThreadItemPayload::ImageView { .. } => Some("imageView"),
        ThreadItemPayload::Sleep(_) => Some("sleep"),
        _ => None,
    }
}

fn envelope(context: &ToolEventContext<'_>, kind: &str, tool_type: &str) -> Value {
    let mut payload = json!({
        "kind": kind,
        "protocolVersion": 1,
        // Old hosts only ack events with nonempty text. Their unknown-kind guard
        // discards this label, while new hosts deliver a separate typed tool stream.
        "text": tool_type,
        "toolType": tool_type,
        "threadId": context.thread_id,
        "turnId": context.turn_id,
        "itemId": context.item_id,
        "replyId": context.reply_id,
        "sequence": context.sequence,
    });
    if let Some(task_id) = context.task_id {
        payload["taskId"] = task_id.into();
    }
    payload
}

pub(crate) fn send_tool_snapshot(
    context: &ToolEventContext<'_>,
    item: &ThreadItemPayload,
    completed: bool,
) {
    let Some(tool_type) = tool_item_type(item) else {
        return;
    };
    let Ok(mut snapshot) = serde_json::to_value(item) else {
        return;
    };
    let original_bytes = serde_json::to_vec(&snapshot).map_or(0, |bytes| bytes.len());
    let truncated = original_bytes > MAX_TOOL_SNAPSHOT_BYTES;
    if truncated {
        // Huge images/results must not monopolize the IPC queue. Preserve identity
        // and small presentation/status fields, explicitly marking omitted detail.
        let mut summary = json!({"id": context.item_id, "type": tool_type});
        for key in [
            "command",
            "cwd",
            "server",
            "tool",
            "namespace",
            "status",
            "source",
            "exitCode",
            "durationMs",
            "success",
            "processId",
        ] {
            if let Some(value) = snapshot.get(key)
                && serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() <= 8 * 1024)
            {
                summary[key] = value.clone();
            }
        }
        snapshot = summary;
    }
    let kind = if completed {
        "tool_completed"
    } else {
        "tool_started"
    };
    let mut payload = envelope(context, kind, tool_type);
    payload["item"] = snapshot;
    payload["truncated"] = truncated.into();
    payload["originalBytes"] = original_bytes.into();
    super::send_reliable_payload(payload, super::next_message_id());
}

/// Split by UTF-8 byte budget without corrupting multibyte output.
pub(crate) fn tool_output_chunks(mut text: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let mut end = text.len().min(TOOL_OUTPUT_CHUNK_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let (chunk, rest) = text.split_at(end);
        text = rest;
        Some(chunk)
    })
}

pub(crate) fn send_tool_output(
    context: &ToolEventContext<'_>,
    tool_type: &str,
    delta: &str,
    progress: bool,
) {
    let mut payload = envelope(context, "tool_output_delta", tool_type);
    payload["delta"] = delta.into();
    payload["outputKind"] = if progress { "progress" } else { "output" }.into();
    super::send_reliable_payload(payload, super::next_message_id());
}
