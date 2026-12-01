//! Tool telemetry exercises the same notification path as live app-server items.
//! Captures stop at the existing reliable transport boundary, without global sockets.

use super::*;
use crate::boxed_future;
use crate::multi_ai_code_im_bridge as bridge;
use crate::multi_ai_code_im_bridge::test_capture::Capture;
use codex_app_server_protocol::CommandExecutionOutputDeltaNotification;
use codex_app_server_protocol::McpToolCallProgressNotification;
use serde_json::Value;
use serde_json::json;

const THREAD: &str = "018f4a01-1111-7777-8888-123456789abc";
const TURN: &str = "remote-tool-turn";

fn activate_remote_route(chat: &mut ChatWidget) {
    chat.thread_id = Some(ThreadId::from_string(THREAD).unwrap());
    chat.submit_user_message_from_remote_im(
        "Inspect the repository".to_string(),
        "Inspect the repository".to_string(),
        Vec::new(),
        /*remote_im_input*/ true,
        /*preserve_remote_im_route*/ false,
        Some("tool-reply".to_string()),
        Some("tool-task".to_string()),
    )
    .unwrap();
    handle_turn_started(chat, TURN);
    assert!(chat.remote_im_route_for_turn(TURN).is_some());
}

fn command_item(id: &str, status: &str, output: Option<&str>) -> AppServerThreadItemPayload {
    serde_json::from_value(json!({
        "type": "commandExecution", "id": id, "command": "printf '工具 output\\n'",
        "cwd": "/tmp", "status": status, "commandActions": [],
        "aggregatedOutput": output,
        "exitCode": if status == "failed" { Some(7) } else { None },
        "durationMs": if status == "inProgress" { None } else { Some(42) },
    }))
    .unwrap()
}

fn started(
    chat: &mut ChatWidget,
    thread_id: &str,
    turn_id: &str,
    item: AppServerThreadItemPayload,
    replay: Option<ReplayKind>,
) {
    chat.handle_server_notification(
        ServerNotification::ItemStarted(ItemStartedNotification::new(
            thread_id.to_string(),
            turn_id.to_string(),
            item,
            1000,
        )),
        replay,
    );
}

fn completed(chat: &mut ChatWidget, item: AppServerThreadItemPayload) {
    chat.handle_server_notification(
        ServerNotification::ItemCompleted(ItemCompletedNotification::new(
            THREAD.to_string(),
            TURN.to_string(),
            item,
            Some(1000),
            1042,
        )),
        /*replay_kind*/ None,
    );
}

fn output(chat: &mut ChatWidget, thread_id: &str, turn_id: &str, item_id: &str, delta: &str) {
    chat.handle_server_notification(
        ServerNotification::CommandExecutionOutputDelta(CommandExecutionOutputDeltaNotification {
            thread_id: thread_id.to_string(),
            turn_id: turn_id.to_string(),
            item_id: item_id.to_string(),
            delta: delta.to_string(),
        }),
        /*replay_kind*/ None,
    );
}

fn tool_payloads(capture: &Capture) -> Vec<Value> {
    capture
        .drain()
        .into_iter()
        .map(|(payload, _)| payload)
        .filter(|payload| {
            payload["kind"]
                .as_str()
                .is_some_and(|kind| kind.starts_with("tool_"))
        })
        .collect()
}

#[tokio::test]
async fn remote_im_tool_command_lifecycle_preserves_identity_output_and_failure() {
    let (mut chat, _rx, _op_rx) = boxed_future!(make_chatwidget_manual(None)).await;
    activate_remote_route(&mut chat);
    let capture = Capture::start();

    started(
        &mut chat,
        THREAD,
        TURN,
        command_item("command-1", "inProgress", None),
        None,
    );
    output(
        &mut chat,
        THREAD,
        TURN,
        "command-1",
        "工具 output\nstderr: failed\n",
    );
    completed(
        &mut chat,
        command_item("command-1", "failed", Some("工具 output\nstderr: failed\n")),
    );

    let messages = tool_payloads(&capture);
    assert_eq!(messages.len(), 3);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["tool_started", "tool_output_delta", "tool_completed"]
    );
    for (sequence, message) in messages.iter().enumerate() {
        assert_eq!(message["protocolVersion"], 1);
        assert_eq!(message["threadId"], THREAD);
        assert_eq!(message["turnId"], TURN);
        assert_eq!(message["itemId"], "command-1");
        assert_eq!(message["toolType"], "commandExecution");
        assert_eq!(message["replyId"], "tool-reply");
        assert_eq!(message["taskId"], "tool-task");
        assert_eq!(message["sequence"], sequence as u64);
    }
    assert_eq!(messages[0]["item"]["command"], "printf '工具 output\\n'");
    assert_eq!(messages[1]["delta"], "工具 output\nstderr: failed\n");
    assert_eq!(messages[1]["outputKind"], "output");
    assert_eq!(
        messages[2]["item"]["aggregatedOutput"],
        "工具 output\nstderr: failed\n"
    );
    assert_eq!(messages[2]["item"]["status"], "failed");
    assert_eq!(messages[2]["item"]["exitCode"], 7);
    assert_eq!(messages[2]["item"]["durationMs"], 42);
    assert_eq!(messages[2]["truncated"], false);
}

#[tokio::test]
async fn remote_im_tool_replay_duplicates_wrong_routes_and_late_output_are_not_forwarded() {
    let (mut chat, _rx, _op_rx) = boxed_future!(make_chatwidget_manual(None)).await;
    activate_remote_route(&mut chat);
    let capture = Capture::start();
    let item = command_item("command-1", "inProgress", None);

    started(
        &mut chat,
        THREAD,
        TURN,
        item.clone(),
        Some(ReplayKind::ThreadSnapshot),
    );
    output(&mut chat, "other-thread", TURN, "command-1", "wrong thread");
    output(&mut chat, THREAD, "unbound-turn", "command-1", "wrong turn");
    assert!(tool_payloads(&capture).is_empty());

    started(&mut chat, THREAD, TURN, item.clone(), None);
    started(&mut chat, THREAD, TURN, item.clone(), None);
    completed(
        &mut chat,
        command_item("command-1", "completed", Some("done")),
    );
    completed(
        &mut chat,
        command_item("command-1", "completed", Some("done")),
    );
    output(
        &mut chat,
        THREAD,
        TURN,
        "command-1",
        "late duplicate output",
    );
    started(&mut chat, THREAD, TURN, item, None);
    let messages = tool_payloads(&capture);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["tool_started", "tool_completed"]
    );
    assert_eq!(messages[0]["sequence"], 0);
    assert_eq!(messages[1]["sequence"], 1);
}

#[tokio::test]
async fn remote_im_tool_output_chunks_preserve_utf8_and_sequence() {
    let (mut chat, _rx, _op_rx) = boxed_future!(make_chatwidget_manual(None)).await;
    activate_remote_route(&mut chat);
    let capture = Capture::start();
    let text = "中文😀\n".repeat(6000);

    started(
        &mut chat,
        THREAD,
        TURN,
        command_item("unicode", "inProgress", None),
        None,
    );
    output(&mut chat, THREAD, TURN, "unicode", &text);
    completed(&mut chat, command_item("unicode", "completed", Some(&text)));
    let messages = tool_payloads(&capture);
    let deltas = messages
        .iter()
        .filter(|message| message["kind"] == "tool_output_delta")
        .map(|message| message["delta"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(deltas.len() > 1);
    assert!(deltas.iter().all(|delta| delta.len() <= 16 * 1024));
    assert_eq!(deltas.concat(), text);
    for (sequence, message) in messages.iter().enumerate() {
        assert_eq!(message["sequence"], sequence as u64);
    }
    assert_eq!(messages.last().unwrap()["item"]["aggregatedOutput"], text);
}

#[tokio::test]
async fn remote_im_tool_mcp_progress_and_completed_dynamic_results_remain_structured() {
    let (mut chat, _rx, _op_rx) = boxed_future!(make_chatwidget_manual(None)).await;
    activate_remote_route(&mut chat);
    let capture = Capture::start();
    let mcp = serde_json::from_value(json!({
        "type": "mcpToolCall", "id": "mcp-1", "server": "diagnostics", "tool": "lookup",
        "status": "inProgress", "arguments": {"filter": {"query": "中文", "limit": 2}},
    }))
    .unwrap();
    started(&mut chat, THREAD, TURN, mcp, None);
    chat.handle_server_notification(
        ServerNotification::McpToolCallProgress(McpToolCallProgressNotification {
            thread_id: THREAD.to_string(),
            turn_id: TURN.to_string(),
            item_id: "mcp-1".to_string(),
            message: "scanned 2 files".to_string(),
        }),
        None,
    );
    // A terminal snapshot must work even if the transport missed its start.
    let dynamic = serde_json::from_value(json!({
        "type": "dynamicToolCall", "id": "dynamic-1", "namespace": "workspace", "tool": "inspect",
        "arguments": {"paths": ["one", "two"]}, "status": "completed", "success": true,
        "contentItems": [{"type": "inputText", "text": "42"},
                         {"type": "inputImage", "imageUrl": "data:image/png;base64,AA=="}],
        "durationMs": 17,
    }))
    .unwrap();
    completed(&mut chat, dynamic);

    let messages = tool_payloads(&capture);
    assert_eq!(messages.len(), 3);
    assert_eq!(
        messages[0]["item"]["arguments"],
        json!({"filter": {"query": "中文", "limit": 2}})
    );
    assert_eq!(messages[1]["toolType"], "mcpToolCall");
    assert_eq!(messages[1]["outputKind"], "progress");
    assert_eq!(messages[1]["delta"], "scanned 2 files");
    assert_eq!(messages[2]["toolType"], "dynamicToolCall");
    assert_eq!(messages[2]["sequence"], 0);
    assert_eq!(
        messages[2]["item"]["contentItems"][1]["imageUrl"],
        "data:image/png;base64,AA=="
    );
    assert_eq!(messages[2]["item"]["success"], true);
}

#[tokio::test]
async fn remote_im_tool_state_is_released_with_route_and_local_takeover_stops_delivery() {
    let (mut chat, _rx, _op_rx) = boxed_future!(make_chatwidget_manual(None)).await;
    activate_remote_route(&mut chat);
    let capture = Capture::start();
    started(
        &mut chat,
        THREAD,
        TURN,
        command_item("command-1", "inProgress", None),
        None,
    );
    assert!(!chat.remote_im_tool_calls.is_empty());
    chat.finish_remote_im_turn_route(TURN);
    assert!(chat.remote_im_tool_calls.is_empty());
    output(&mut chat, THREAD, TURN, "command-1", "unbound output");
    assert_eq!(tool_payloads(&capture).len(), 1);

    chat.remember_remote_im_turn_route_if_absent(
        TURN.to_string(),
        RemoteImTurnRoute {
            reply_id: "tool-reply".to_string(),
            task_id: Some("tool-task".to_string()),
            source_routed: true,
        },
    );
    started(
        &mut chat,
        THREAD,
        TURN,
        command_item("command-1", "inProgress", None),
        None,
    );
    assert_eq!(tool_payloads(&capture)[0]["sequence"], 0);
    chat.set_remote_im_input_origin(false);
    output(
        &mut chat,
        THREAD,
        TURN,
        "command-1",
        "local takeover output",
    );
    completed(
        &mut chat,
        command_item("command-1", "completed", Some("done")),
    );
    assert!(tool_payloads(&capture).is_empty());
}

#[test]
fn remote_im_tool_snapshots_preserve_all_nine_upstream_item_shapes() {
    let values = vec![
        serde_json::to_value(command_item("command", "failed", Some("stderr"))).unwrap(),
        json!({"type": "fileChange", "id": "patch", "status": "completed", "changes": [
            {"path": "src/main.rs", "kind": {"type": "update", "movePath": null}, "diff": "+line"}]}),
        json!({"type": "mcpToolCall", "id": "mcp", "server": "server", "tool": "lookup",
            "arguments": {"filter": [1, "中文"]}, "status": "completed", "durationMs": 17,
            "result": {"content": [{"type": "text", "text": "42"}],
                "structuredContent": {"count": 42}, "_meta": {"label": "metadata"}}}),
        json!({"type": "dynamicToolCall", "id": "dynamic", "tool": "lookup", "arguments": {},
            "status": "completed", "contentItems": [{"type": "inputText", "text": "done"}], "success": true}),
        json!({"type": "webSearch", "id": "search", "query": "protocol", "action": {"type": "search",
            "query": "protocol", "queries": ["protocol"]}, "results": [{"title": "result", "url": "https://example.com"}]}),
        json!({"type": "imageGeneration", "id": "image", "status": "completed", "result": "encoded-image",
            "revisedPrompt": "a tree", "transparentBackground": true}),
        json!({"type": "collabAgentToolCall", "id": "agent", "tool": "spawnAgent", "status": "completed",
            "senderThreadId": THREAD, "receiverThreadIds": ["child-thread"], "prompt": "inspect",
            "agentsStates": {"child-thread": {"status": "completed", "message": "done"}}}),
        json!({"type": "imageView", "id": "view", "path": "/tmp/image.png"}),
        json!({"type": "sleep", "id": "sleep", "durationMs": 1000}),
    ];
    let capture = Capture::start();
    let mut expected = Vec::new();
    for value in values {
        let item: AppServerThreadItemPayload = serde_json::from_value(value).unwrap();
        expected.push(serde_json::to_value(&item).unwrap());
        bridge::send_tool_snapshot(
            &bridge::ToolEventContext {
                thread_id: THREAD,
                turn_id: TURN,
                item_id: item.id(),
                reply_id: "tool-reply",
                task_id: Some("tool-task"),
                sequence: 0,
            },
            &item,
            true,
        );
    }
    let messages = tool_payloads(&capture);
    assert_eq!(messages.len(), 9);
    for (message, item) in messages.iter().zip(expected) {
        assert_eq!(message["item"], item);
        assert_eq!(message["toolType"], item["type"]);
        assert_eq!(message["truncated"], false);
        assert_eq!(
            message["originalBytes"],
            serde_json::to_vec(&item).unwrap().len()
        );
    }
}

#[test]
fn remote_im_tool_oversized_snapshot_explicitly_omits_output_but_keeps_completion_identity() {
    let item = command_item("large", "failed", Some(&"x".repeat(300 * 1024)));
    let capture = Capture::start();
    bridge::send_tool_snapshot(
        &bridge::ToolEventContext {
            thread_id: THREAD,
            turn_id: TURN,
            item_id: item.id(),
            reply_id: "tool-reply",
            task_id: Some("tool-task"),
            sequence: 9,
        },
        &item,
        true,
    );
    let messages = tool_payloads(&capture);
    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message["kind"], "tool_completed");
    assert_eq!(message["truncated"], true);
    assert!(message["originalBytes"].as_u64().unwrap() > 256 * 1024);
    assert_eq!(message["item"]["id"], "large");
    assert_eq!(message["item"]["exitCode"], 7);
    assert!(message["item"].get("aggregatedOutput").is_none());
    assert!(serde_json::to_vec(message).unwrap().len() < 16 * 1024);
}
