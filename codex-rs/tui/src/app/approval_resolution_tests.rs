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
        app.bind_thread_view(Some(if is_displayed {
            thread_id
        } else {
            ThreadId::new()
        }));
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
            // Widget history now carries the editor identity. Inspect its payload while
            // preserving the displayed-thread assertion on the actual transport failure.
            .map(|event| match event {
                AppEvent::ThreadViewEvent { event, .. } => *event,
                event => event,
            })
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
    app.bind_thread_view(Some(thread_id));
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

// Exercise origin authority through the normal control event, with a colliding
// foreground approval. Ordinary reliable payloads are captured in memory; security
// publication has no configured endpoint and leaves its pending identity intact.
// The app-server request/reply transport is a local CloudClient channel too.
fn prepare_resident_remote_approval(
    chat: &mut crate::chatwidget::ChatWidget,
    thread_id: ThreadId,
    task_id: &str,
) {
    chat.handle_thread_session(crate::app::tests::test_thread_session(
        thread_id,
        chat.config_ref().cwd.to_path_buf(),
    ));
    chat.submit_user_message_from_remote_im(
        "Inspect the repository".to_string(),
        "Inspect the repository".to_string(),
        Vec::new(),
        /*remote_im_input*/ true,
        /*preserve_remote_im_route*/ false,
        Some(format!("reply-{task_id}")),
        Some(task_id.to_string()),
    )
    .expect("remote submission is admitted");
    chat.handle_server_notification(
        ServerNotification::TurnStarted(codex_app_server_protocol::TurnStartedNotification {
            thread_id: thread_id.to_string(),
            turn: crate::app::tests::test_turn("turn", TurnStatus::InProgress, Vec::new()),
        }),
        /*replay_kind*/ None,
    );
    chat.handle_server_request(approval_request(thread_id), /*replay_kind*/ None);
    chat.validate_remote_im_exec_approval(
        thread_id,
        "turn",
        task_id,
        "approval",
        &CommandExecutionApprovalDecision::Accept,
    )
    .expect("the originating widget retains approval authority");
}

#[tokio::test(flavor = "current_thread")]
async fn remote_im_approval_uses_resident_origin_without_selecting_or_clearing_foreground()
-> color_eyre::Result<()> {
    let capture = crate::multi_ai_code_im_bridge::test_capture::Capture::start();
    let (mut app, _events, _ops) =
        crate::boxed_future!(crate::app::tests::make_test_app_with_channels()).await;
    let mut tui = crate::tui::test_support::make_test_tui()?;
    let backend = app.thread_views.selected_backend_id();
    let origin_thread = ThreadId::new();
    let foreground_thread = ThreadId::new();
    app.app_server_backend_id = Some(backend);
    app.bind_thread_view(Some(foreground_thread));
    prepare_resident_remote_approval(&mut app.chat_widget, foreground_thread, "task-b");
    let foreground_view_id = app.chat_widget.view_id().clone();
    let selected = app.thread_views.current_key();

    let (client, mut commands, _server_events) = CloudClient::channel(1);
    let origin_client = AppServerClient::Cloud(client);
    let request = BufferedServerRequest::new(
        approval_request(origin_thread),
        &origin_client.request_handle(),
    );
    app.threads
        .pending_app_server_requests
        .note_buffered_request(&request);
    let mut server = AppServerSession::new(
        backend,
        origin_client,
        crate::app_server_session::ThreadParamsMode::Cloud,
    );
    let decision = |request_id: &str, value: &str| AppEvent::MultiAiCodeImResolveApproval {
        request_id: request_id.to_string(),
        thread_id: origin_thread.to_string(),
        turn_id: "turn".to_string(),
        task_id: "task-a".to_string(),
        approval_id: "approval".to_string(),
        decision: value.to_string(),
    };

    // A retained RPC alone does not authorize a decision through the foreground widget.
    // Missing origin UI state must reject without consuming the pending reply or its audit.
    crate::boxed_future!(app.handle_event(
        &mut tui,
        &mut server,
        decision("missing-origin", "accept"),
    ))
    .await?;
    assert!(commands.try_recv().is_err());
    assert!(
        app.threads
            .pending_app_server_requests
            .has_exec_approval(&origin_thread.to_string(), "approval",)
    );
    assert!(
        app.threads
            .pending_app_server_requests
            .resolved_exec_approval(&origin_thread.to_string(), "approval",)
            .is_none()
    );

    let (mut origin_widget, _origin_tx, _origin_events, _origin_ops) =
        crate::boxed_future!(crate::chatwidget::tests::make_chatwidget_manual_with_sender()).await;
    prepare_resident_remote_approval(&mut origin_widget, origin_thread, "task-a");
    let origin_key = backend.thread(origin_thread);
    app.thread_views.insert(
        origin_key,
        crate::app::thread_views::ThreadView::new(origin_widget),
    );
    capture.drain();

    // A bounded wait makes the old foreground-only lookup fail instead of hanging on recv.
    // The command must go through A's original reply handle exactly once.
    let (handled, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(
            crate::boxed_future!(app.handle_event(
                &mut tui,
                &mut server,
                decision("accept-origin", "accept"),
            )),
            async {
                let command = commands.recv().await.expect("A emits an approval reply");
                let CloudOperation::Resolve { request_id, result } = command.operation else {
                    panic!("approval must resolve its existing origin RPC");
                };
                assert_eq!(request_id, AppServerRequestId::Integer(7));
                assert_eq!(result, json!({"decision": "accept"}));
                assert!(command.response.send(Ok(Ok(json!({})))).is_ok());
            },
        )
    })
    .await
    .expect("background approval must resolve without selecting its view");
    handled?;
    assert!(
        commands.try_recv().is_err(),
        "no additional app-server operation"
    );
    let winner = app
        .threads
        .pending_app_server_requests
        .resolved_exec_approval(&origin_thread.to_string(), "approval")
        .expect("successful reply records its winning audit");
    assert_eq!(winner.decision, CommandExecutionApprovalDecision::Accept);
    assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteDecision);
    assert!(
        !app.threads
            .pending_app_server_requests
            .has_exec_approval(&origin_thread.to_string(), "approval",)
    );
    assert!(
        app.view_for_thread(origin_thread)
            .unwrap()
            .chat_widget
            .remote_im_exec_approval_decision("approval", "accept")
            .is_err()
    );
    assert_eq!(
        app.chat_widget
            .remote_im_exec_approval_decision("approval", "accept"),
        Ok(CommandExecutionApprovalDecision::Accept),
        "B's colliding approval is untouched"
    );
    app.chat_widget
        .validate_remote_im_exec_approval(
            foreground_thread,
            "turn",
            "task-b",
            "approval",
            &CommandExecutionApprovalDecision::Accept,
        )
        .expect("B keeps its original approval authority");
    assert_eq!(app.thread_views.current_key(), selected);
    assert_eq!(app.chat_widget.view_id(), &foreground_view_id);
    assert_eq!(app.chat_widget.thread_id(), Some(foreground_thread));
    let messages = capture.drain();
    let resolved = messages
        .iter()
        .filter(|(payload, _)| payload["kind"] == "approval_resolved")
        .map(|(payload, _)| payload)
        .collect::<Vec<_>>();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0]["threadId"], origin_thread.to_string());
    assert_eq!(resolved[0]["taskId"], "task-a");
    assert_eq!(resolved[0]["approvalDecision"], "accept");
    assert_eq!(resolved[0]["resolutionSource"], "remote-decision");

    // Winner lookup precedes resident validation: even an evicted origin cannot turn a
    // late contradictory decision into a second RPC or disturb the selected conversation.
    assert!(app.thread_views.remove(origin_key).is_some());
    crate::boxed_future!(app.handle_event(
        &mut tui,
        &mut server,
        decision("late-cancel", "cancel"),
    ))
    .await?;
    assert!(commands.try_recv().is_err());
    let winner = app
        .threads
        .pending_app_server_requests
        .resolved_exec_approval(&origin_thread.to_string(), "approval")
        .expect("late decision keeps the first winner");
    assert_eq!(winner.decision, CommandExecutionApprovalDecision::Accept);
    assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteDecision);
    assert_eq!(app.thread_views.current_key(), selected);
    assert_eq!(app.chat_widget.view_id(), &foreground_view_id);
    assert!(
        capture
            .drain()
            .iter()
            .all(|(payload, _)| payload["kind"] != "approval_resolved")
    );
    Ok(())
}
