//! Display-only history over Core's original projection store. No secondary
//! store/cache is created, and opaque cursors are never reconstructed by a host.
use codex_thread_store::ItemPage;
use codex_thread_store::StoredThreadItem;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

// The desktop stages pasted images as image-<12 random ASCII characters>.png.
// Retain only that opaque key from a typed local image, never a path, arbitrary
// file name, inline pixels or an ID inferred from user-authored text.
pub(crate) fn desktop_image(path: &std::path::Path) -> Option<Value> {
    if !path.is_absolute() || !path.parent()?.ends_with(".maichat/session-attachments") {
        return None;
    }
    let key = path
        .file_name()?
        .to_str()?
        .strip_prefix("image-")?
        .strip_suffix(".png")?;
    if key.len() != 12 || !key.bytes().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    Some(json!({"type":"desktop_image","key":key}))
}

const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Serialize)]
pub struct HistoryPage {
    pub items: Vec<HistoryItem>,
    pub next_cursor: Option<String>,
}

#[derive(Serialize)]
pub struct HistoryItem {
    pub turn_id: String,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
    pub item: Value,
}

pub(crate) fn project(page: ItemPage) -> anyhow::Result<HistoryPage> {
    anyhow::ensure!(
        page.items
            .iter()
            .map(|item| item.item_json.len())
            .sum::<usize>()
            <= MAX_PAGE_BYTES,
        "History page exceeds the display preparation budget"
    );
    let items = page
        .items
        .into_iter()
        .map(project_item)
        .collect::<anyhow::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    Ok(HistoryPage {
        items,
        next_cursor: page.next_cursor,
    })
}

fn project_item(source: StoredThreadItem) -> anyhow::Result<Option<HistoryItem>> {
    let raw: Value = serde_json::from_slice(&source.item_json)?;
    anyhow::ensure!(
        raw["id"].as_str() == Some(source.item_id.as_str()),
        "Stored item identity mismatch"
    );
    let item = match raw["type"].as_str() {
        Some("userMessage") => {
            let content = raw["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| match part["type"].as_str()? {
                    "text" => Some(json!({"type":"text", "text":part["text"]})),
                    "localImage" => desktop_image(std::path::Path::new(part["path"].as_str()?)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            json!({"type":"UserMessage", "id":source.item_id, "content":content})
        }
        Some("agentMessage") => json!({
            "type":"AgentMessage", "id":source.item_id,
            "content":[{"type":"Text", "text":raw["text"]}],
            "moderation":raw["moderation"]
        }),
        Some("fileChange") => json!({
            "type":"FileChange", "id":source.item_id, "status":raw["status"]
        }),
        Some("commandExecution") => json!({
            "type":"CommandExecution", "id":source.item_id,
            "status":raw["status"], "source":raw["source"]
        }),
        Some("mcpToolCall") => json!({
            "type":"McpToolCall", "id":source.item_id,
            "tool":raw["tool"], "server":raw["server"], "status":raw["status"]
        }),
        Some("dynamicToolCall") => json!({
            "type":"DynamicToolCall", "id":source.item_id,
            "tool":raw["tool"], "status":raw["status"]
        }),
        _ => return Ok(None), // No private reasoning, paths or raw tool fields in the UI page.
    };
    Ok(Some(HistoryItem {
        turn_id: source.turn_id,
        started_at_ms: source.started_at_ms.unwrap_or(source.created_at_ms),
        completed_at_ms: source.completed_at_ms.unwrap_or(0),
        item,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn original(item: Value) -> StoredThreadItem {
        StoredThreadItem {
            turn_id: "owned-turn".to_owned(),
            item_id: "owned-tool".to_owned(),
            updated_at_ordinal: 8,
            created_at_ms: 100,
            started_at_ms: Some(101),
            completed_at_ms: Some(102),
            item_json: serde_json::to_vec(&item).unwrap(),
        }
    }

    #[test]
    fn display_history_preserves_original_identity_without_lazy_fields() {
        let source = original(
            json!({"type":"mcpToolCall","id":"owned-tool","server":"owned-server",
            "tool":"owned-tool-name","status":"completed","arguments":{"private":"owned-secret"},
            "result":{"path":"/owned/private/file","text":"owned-full-output"}}),
        );
        let result = project(ItemPage {
            items: vec![source],
            next_cursor: Some("original-opaque-cursor".to_owned()),
            backwards_cursor: None,
        })
        .unwrap();
        assert_eq!(
            result.next_cursor.as_deref(),
            Some("original-opaque-cursor")
        );
        assert_eq!(result.items[0].item["id"], "owned-tool");
        assert_eq!(result.items[0].started_at_ms, 101);
        let bytes = serde_json::to_string(&result).unwrap();
        for private in [
            "owned-secret",
            "owned-full-output",
            "/owned/private/file",
            "arguments",
            "result",
        ] {
            assert!(!bytes.contains(private));
        }
    }

    #[test]
    fn history_keeps_only_a_managed_image_key() {
        let root = std::env::temp_dir().join("owned-project");
        let dir = root.join(".maichat/session-attachments");
        let item = original(json!({"type":"userMessage","id":"owned-tool","content":[
            {"type":"text","text":"caption"},
            {"type":"localImage","path":dir.join("image-Abc123Def456.png")},
            {"type":"localImage","path":root.join("image-Abc123Def456.png")},
            {"type":"localImage","path":dir.join("private-original.png")},
            {"type":"image","url":"data:image/png;base64,private"}
        ]}));
        let projected = project_item(item).unwrap().unwrap();
        assert_eq!(
            projected.item["content"],
            json!([
                {"type":"text","text":"caption"},
                {"type":"desktop_image","key":"Abc123Def456"}
            ])
        );
    }

    #[test]
    fn mismatched_stored_identity_fails_instead_of_creating_a_display_id() {
        assert!(
            project(ItemPage {
                items: vec![original(
                    json!({"type":"agentMessage","id":"wrong-id","text":"Owned"})
                )],
                next_cursor: None,
                backwards_cursor: None
            })
            .is_err()
        );
    }
}
