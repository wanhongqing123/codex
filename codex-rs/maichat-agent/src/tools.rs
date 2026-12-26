//! Explicit bounded field reads over the original item store. Ordinary history
//! never includes these payloads. Cursors bind target, field and store revision;
//! they are display continuation, never execution or permission authority.
use codex_thread_store::StoredThreadItem;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolField {
    Input,
    WorkingDirectory,
    Output,
    Error,
}
#[derive(Serialize)]
pub struct ToolPage {
    pub message_id: String,
    pub turn_id: String,
    pub field: ToolField,
    pub text: String,
    pub next_cursor: Option<String>,
    pub total_bytes: usize,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    thread: String,
    turn: String,
    item: String,
    field: ToolField,
    #[serde(default)]
    structured: bool,
    revision: u64,
    offset: usize,
}

pub(crate) fn project(
    thread: &str,
    row: StoredThreadItem,
    field: ToolField,
    cursor: Option<&str>,
    max_bytes: usize,
    structured: bool,
) -> anyhow::Result<ToolPage> {
    anyhow::ensure!(
        (256..=32768).contains(&max_bytes),
        "Tool page budget must be 256..32768 bytes"
    );
    anyhow::ensure!(
        row.item_json.len() <= 4 * 1024 * 1024,
        "Tool item exceeds preparation budget"
    );
    let raw: Value = serde_json::from_slice(&row.item_json)?;
    anyhow::ensure!(
        raw["id"].as_str() == Some(row.item_id.as_str()),
        "Stored tool identity mismatch"
    );
    // Remote viewers expose cwd alongside the command in the input field.
    // Keep this projection out of history and out of local plain-text reads.
    let input;
    let value = match (raw["type"].as_str(), field) {
        // File patches use the same bounded, revision-bound field reader.
        // Ordinary history carries only the tool identity and completion state.
        (Some("fileChange"), ToolField::Input) => raw.get("changes"),
        (Some("fileChange"), ToolField::Error) => raw.get("stderr"),
        (Some("fileChange"), ToolField::Output) => raw.get("stdout"),
        (Some("fileChange"), ToolField::WorkingDirectory) => None,
        (Some("commandExecution"), ToolField::Input) if structured => {
            input = serde_json::json!({"cmd":raw["command"], "workdir":raw["cwd"]});
            Some(&input)
        }
        (Some("commandExecution"), ToolField::Input) => raw.get("command"),
        (Some("commandExecution"), ToolField::WorkingDirectory) => raw.get("cwd"),
        (Some("commandExecution"), ToolField::Output) => raw.get("aggregatedOutput"),
        (Some("commandExecution"), ToolField::Error) => None, // Original output combines stdout/stderr.
        (Some("mcpToolCall") | Some("dynamicToolCall"), ToolField::Input) => raw.get("arguments"),
        (Some("mcpToolCall"), ToolField::Output) => raw.get("result"),
        (Some("mcpToolCall"), ToolField::Error) => raw.get("error"),
        (Some("dynamicToolCall"), ToolField::Output) => raw.get("contentItems"),
        (
            Some("mcpToolCall") | Some("dynamicToolCall"),
            ToolField::WorkingDirectory | ToolField::Error,
        ) => None,
        _ => anyhow::bail!("Unsupported tool item"),
    };
    let content = match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(value) => serde_json::to_string_pretty(value)?,
    };
    let mut current = Cursor {
        thread: thread.to_owned(),
        turn: row.turn_id.clone(),
        item: row.item_id.clone(),
        field,
        structured,
        revision: row.updated_at_ordinal,
        offset: 0,
    };
    if let Some(encoded) = cursor {
        anyhow::ensure!(encoded.len() <= 4096, "Tool cursor exceeds budget");
        let old: Cursor = serde_json::from_str(encoded)?;
        anyhow::ensure!(
            old.thread == current.thread
                && old.turn == current.turn
                && old.item == current.item
                && old.field == field
                && old.structured == current.structured
                && old.revision == current.revision,
            "Tool changed; restart field read"
        );
        current.offset = old.offset;
    }
    anyhow::ensure!(
        current.offset <= content.len() && content.is_char_boundary(current.offset),
        "Invalid tool cursor offset"
    );
    let mut end = current.offset.saturating_add(max_bytes).min(content.len());
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    let text = content[current.offset..end].to_owned();
    current.offset = end;
    let next_cursor = (end < content.len())
        .then(|| serde_json::to_string(&current))
        .transpose()?;
    Ok(ToolPage {
        message_id: row.item_id,
        turn_id: row.turn_id,
        field,
        text,
        next_cursor,
        total_bytes: content.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn file_change_is_read_only_as_a_bounded_field() {
        let mut item = row();
        item.item_json = serde_json::to_vec(&serde_json::json!({
            "id":"owned-tool", "type":"fileChange",
            "changes":[{"path":"owned.cpp","kind":{"type":"update"},"diff":"@@ -1 +1 @@\n-a\n+b"}]
        })).unwrap();
        let page = project("owned", item, ToolField::Input, None, 4096, false).unwrap();
        assert!(page.text.contains("owned.cpp"));
        assert!(page.next_cursor.is_none());
    }

    fn row() -> StoredThreadItem {
        StoredThreadItem {
            turn_id: "owned-turn".into(),
            item_id: "owned-tool".into(),
            updated_at_ordinal: 4,
            created_at_ms: 1,
            started_at_ms: Some(1),
            completed_at_ms: Some(2),
            item_json: serde_json::to_vec(
                &serde_json::json!({"id":"owned-tool","type":"commandExecution",
            "command":"owned-command", "cwd":"/owned/work", "aggregatedOutput":"界".repeat(300)}),
            )
            .unwrap(),
        }
    }
    #[test]
    fn field_pages_preserve_utf8_and_bind_revision_target_and_field() {
        let first = project("owner", row(), ToolField::Output, None, 256, false).unwrap();
        assert_eq!(first.text.len(), 255);
        assert_eq!(first.total_bytes, 900);
        let input = project("owner", row(), ToolField::Input, None, 256, true).unwrap();
        let value: Value = serde_json::from_str(&input.text).unwrap();
        assert_eq!(value["cmd"], "owned-command");
        assert_eq!(value["workdir"], "/owned/work");
        let next = first.next_cursor.as_deref();
        let second = project("owner", row(), ToolField::Output, next, 256, false).unwrap();
        assert_eq!(second.text.len(), 255);
        let mut changed = row();
        changed.updated_at_ordinal += 1;
        assert!(project("owner", changed, ToolField::Output, next, 256, false).is_err());
        assert!(project("other", row(), ToolField::Output, next, 256, false).is_err());
        assert!(project("owner", row(), ToolField::Input, next, 256, false).is_err());
        assert_eq!(
            project(
                "owner",
                row(),
                ToolField::WorkingDirectory,
                None,
                256,
                false
            )
            .unwrap()
            .text,
            "/owned/work"
        );
        assert_eq!(
            project("owner", row(), ToolField::Error, None, 256, false)
                .unwrap()
                .text,
            ""
        );
    }
}
