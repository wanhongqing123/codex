//! Bound replies cannot migrate to another callback with reused call/turn IDs.
use super::*;
use pretty_assertions::assert_eq;

#[test]
fn bound_patch_reply_rejects_history_duplicate_binding_and_same_turn_retry() -> anyhow::Result<()> {
    // Match the bounded native host stacks for unoptimized startup futures.
    std::thread::Builder::new()
        .name("owned-core-approval-control".to_owned())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| -> anyhow::Result<()> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()?;
            runtime.block_on(Box::pin(run_bound_patch_case()))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("Owned approval control panicked"))?
}
async fn run_bound_patch_case() -> anyhow::Result<()> {
    let (session, turn, events) = make_session_and_context_with_rx().await;
    let (thread, submissions) = make_thread_for_session(
        Arc::clone(&session),
        &turn,
        events.clone(),
        SessionSource::Exec,
    )
    .await;
    let thread = Arc::new(thread);
    let dispatcher = tokio::spawn(submission_loop(
        Arc::clone(&session),
        Arc::clone(&turn.config),
        submissions,
    ));
    session
        .spawn_task(
            Arc::clone(&turn),
            Vec::new(),
            NeverEndingTask {
                kind: TaskKind::Regular,
                listen_to_cancellation_token: true,
            },
        )
        .await;
    let request = || {
        let session = Arc::clone(&session);
        let turn = Arc::clone(&turn);
        tokio::spawn(async move {
            session
                .request_patch_approval(
                    &turn,
                    "owned-reused-call".into(),
                    HashMap::new(),
                    None,
                    None,
                )
                .await
        })
    };
    let next_prompt = async || {
        loop {
            if let EventMsg::ApplyPatchApprovalRequest(request) =
                events.recv().await.expect("original approval event").msg
            {
                break request;
            }
        }
    };
    let first = request();
    let first_event = next_prompt().await;
    let first_id = first_event
        .reply_id
        .expect("original live callback identity");
    let historical: codex_protocol::approvals::ApplyPatchApprovalRequestEvent =
        serde_json::from_value(serde_json::to_value(&first_event)?)?;
    assert!(historical.reply_id.is_none());
    assert!(thread.patch_approval_reply(&historical).await.is_none());
    let first_reply = thread
        .patch_approval_reply(&first_event)
        .await
        .expect("bind actual callback");
    assert!(thread.patch_approval_reply(&first_event).await.is_none());
    let first_closed = first_reply.closed();
    first_reply.send(ReviewDecision::Approved).await?;
    assert_eq!(first.await?, ReviewDecision::Approved);
    first_closed.await;
    let mut second = request();
    let second_event = next_prompt().await;
    assert_eq!(second_event.call_id, first_event.call_id);
    assert_eq!(second_event.turn_id, first_event.turn_id);
    assert_ne!(second_event.reply_id, Some(first_id));
    thread
        .submit(Op::PatchApprovalBound {
            reply_id: first_id,
            decision: ReviewDecision::Approved,
        })
        .await?;
    // This real queue acknowledgement follows the stale decision; no sleep or
    // sampled asynchronous flag stands in for actual dispatch completion.
    thread
        .update_thread_settings(ThreadSettingsOverrides::default())
        .await?;
    assert!(!second.is_finished());
    assert!(thread.patch_approval_reply(&first_event).await.is_none());
    let second_reply = thread
        .patch_approval_reply(&second_event)
        .await
        .expect("new original callback");
    let denied = ReviewDecision::denied("owned denial");
    second_reply.send(denied.clone()).await?;
    assert_eq!((&mut second).await?, denied);
    let abandoned = request();
    let abandoned_event = next_prompt().await;
    let unused = thread
        .patch_approval_reply(&abandoned_event)
        .await
        .expect("bind before abandon");
    drop(unused);
    assert_eq!(abandoned.await?, ReviewDecision::Abort);
    thread.submit(Op::Interrupt).await?;
    drop(thread);
    dispatcher.await?;
    Ok(())
}
