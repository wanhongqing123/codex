//! Approval RPC failures keep their pending identity without publishing a winning decision.

use super::*;
use crate::app::app_server_requests::BufferedServerRequest;
use codex_app_server_client::AppServerClient;
use codex_app_server_client::CloudClient;
use codex_app_server_client::CloudOperation;
use codex_app_server_protocol::CommandExecutionApprovalDecision;
use codex_app_server_protocol::CommandExecutionRequestApprovalParams;
use codex_app_server_protocol::RequestId as AppServerRequestId;
use pretty_assertions::assert_eq;
use serde_json::json;

fn approval_request(thread_id: ThreadId) -> ServerRequest {
    ServerRequest::CommandExecutionRequestApproval {
        request_id: AppServerRequestId::Integer(7),
        params: CommandExecutionRequestApprovalParams {
            kind: Default::default(),
            thread_id: thread_id.to_string(),
            turn_id: "turn".into(),
            item_id: "command".into(),
            started_at_ms: 0,
            approval_id: Some("approval".into()),
            environment_id: None,
            reason: None,
            network_approval_context: None,
            command: Some("echo private-argument".into()),
            cwd: None,
            command_actions: None,
            additional_permissions: None,
            proposed_execpolicy_amendment: None,
            proposed_network_policy_amendments: None,
            available_decisions: None,
        },
    }
}

#[tokio::test]
async fn failed_exec_reply_restores_pending_and_only_displays_errors_for_its_thread() {
    for is_displayed in [false, true] {
        let (mut app, mut events, _ops) = crate::app::tests::make_test_app_with_channels().await;
        let thread_id = ThreadId::new();
        app.active_thread_id = Some(if is_displayed {
            thread_id
        } else {
            ThreadId::new()
        });
        let (client, mut commands, _server_events) = CloudClient::channel(1);
        let origin = AppServerClient::Cloud(client);
        let request =
            BufferedServerRequest::new(approval_request(thread_id), &origin.request_handle());
        app.threads
            .pending_app_server_requests
            .note_buffered_request(&request);
        while events.try_recv().is_ok() {}
        let op = AppCommand::exec_approval(
            "approval".into(),
            None,
            CommandExecutionApprovalDecision::Decline,
        );
        let (result, ()) = tokio::join!(
            app.try_resolve_app_server_request(
                thread_id,
                &op,
                ExecApprovalResolutionSource::RemoteImInput
            ),
            async {
                let command = commands
                    .recv()
                    .await
                    .expect("approval reply reaches its origin");
                assert!(matches!(command.operation, CloudOperation::Resolve { .. }));
                assert!(
                    command
                        .response
                        .send(Err(std::io::Error::other("approval transport failed")))
                        .is_ok()
                );
            },
        );
        assert!(result.is_err());
        let pending = &app.threads.pending_app_server_requests;
        assert!(pending.has_exec_approval(&thread_id.to_string(), "approval"));
        assert!(
            pending
                .resolved_exec_approval(&thread_id.to_string(), "approval")
                .is_none()
        );
        assert_eq!(
            pending.exec_approval_command_summary(&thread_id.to_string(), "approval"),
            "echo \u{2026}"
        );
        let errors = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                AppEvent::InsertHistoryCell(cell) => Some(
                    cell.display_lines(120)
                        .iter()
                        .map(ToString::to_string)
                        .collect::<String>(),
                ),
                _ => None,
            })
            .filter(|message| message.contains("Failed to resolve app-server request"))
            .count();
        assert_eq!(errors, usize::from(is_displayed));

        // Restoring the pending identity must not reset the origin handle's single-use claim:
        // the first failure may have happened after transmission, so a different decision must
        // fail locally without submitting another RPC or publishing a winning audit.
        let second_decision = AppCommand::exec_approval(
            "approval".into(),
            None,
            CommandExecutionApprovalDecision::Accept,
        );
        let second_error = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            app.try_resolve_app_server_request(
                thread_id,
                &second_decision,
                ExecApprovalResolutionSource::LocalTui,
            ),
        )
        .await
        .expect("a consumed handle must reject locally without waiting for another RPC")
        .expect_err("a failed reply's handle remains consumed");
        assert!(second_error.to_string().contains("already used"));
        assert!(
            commands.try_recv().is_err(),
            "no second approval RPC is emitted"
        );
        let pending = &app.threads.pending_app_server_requests;
        assert!(pending.has_exec_approval(&thread_id.to_string(), "approval"));
        assert!(
            pending
                .resolved_exec_approval(&thread_id.to_string(), "approval")
                .is_none(),
            "neither failed decision records a winner or resolution audit"
        );
        assert_eq!(
            pending.exec_approval_command_summary(&thread_id.to_string(), "approval"),
            "echo \u{2026}"
        );
    }
}

#[tokio::test]
async fn successful_exec_reply_records_source_and_suppresses_duplicate_decisions() {
    let (mut app, _events, _ops) = crate::app::tests::make_test_app_with_channels().await;
    let thread_id = ThreadId::new();
    let (client, mut commands, _server_events) = CloudClient::channel(1);
    let origin = AppServerClient::Cloud(client);
    let request = BufferedServerRequest::new(approval_request(thread_id), &origin.request_handle());
    app.threads
        .pending_app_server_requests
        .note_buffered_request(&request);
    let op = AppCommand::exec_approval(
        "approval".into(),
        None,
        CommandExecutionApprovalDecision::Decline,
    );
    let (result, ()) = tokio::join!(
        app.try_resolve_app_server_request(
            thread_id,
            &op,
            ExecApprovalResolutionSource::RemoteDecision
        ),
        async {
            let command = commands
                .recv()
                .await
                .expect("approval reply reaches its origin");
            let CloudOperation::Resolve { request_id, result } = command.operation else {
                panic!("expected approval reply");
            };
            assert_eq!(request_id, AppServerRequestId::Integer(7));
            assert_eq!(result, json!({"decision": "decline"}));
            assert!(command.response.send(Ok(Ok(json!({})))).is_ok());
        },
    );
    assert!(result.expect("reply succeeds"));
    let winner = app
        .threads
        .pending_app_server_requests
        .resolved_exec_approval(&thread_id.to_string(), "approval")
        .expect("successful reply records winner");
    assert_eq!(winner.decision, CommandExecutionApprovalDecision::Decline);
    assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteDecision);
    let late = AppCommand::exec_approval(
        "approval".into(),
        None,
        CommandExecutionApprovalDecision::Accept,
    );
    assert!(
        !app.try_resolve_app_server_request(
            thread_id,
            &late,
            ExecApprovalResolutionSource::LocalTui
        )
        .await
        .expect("late decision is a no-op")
    );
    assert!(commands.try_recv().is_err());
}

#[tokio::test]
async fn missing_exec_reply_origin_preserves_the_pending_approval() {
    let mut app = crate::app::test_support::make_test_app().await;
    let thread_id = ThreadId::new();
    app.threads
        .pending_app_server_requests
        .note_server_request(&approval_request(thread_id));
    let op = AppCommand::exec_approval(
        "approval".into(),
        None,
        CommandExecutionApprovalDecision::Decline,
    );
    assert!(
        app.try_resolve_app_server_request(thread_id, &op, ExecApprovalResolutionSource::LocalTui)
            .await
            .is_err()
    );
    assert!(
        app.threads
            .pending_app_server_requests
            .has_exec_approval(&thread_id.to_string(), "approval")
    );
    assert!(
        app.threads
            .pending_app_server_requests
            .resolved_exec_approval(&thread_id.to_string(), "approval")
            .is_none()
    );
}
