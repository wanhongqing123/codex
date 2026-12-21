//! IM side completion follows the originating resident view without taking focus from another view.

use super::*;
use crate::app::side::SideThreadState;
use crate::backend_id::BackendId;
use crate::backend_id::ThreadKey;
use pretty_assertions::assert_eq;

fn mark_im_side(app: &mut App, side: ThreadId, parent: ThreadId) -> ThreadKey {
    app.configure_test_thread(side);
    app.ensure_thread_channel(side);
    let mut state = SideThreadState::new(parent);
    state.auto_return_on_turn_complete = true;
    app.threads.side_threads.insert(side, state);
    app.thread_view_key(side)
}

#[tokio::test]
async fn im_side_return_requires_the_completed_view_and_current_entry_policy() {
    let mut app = boxed_future!(make_test_app()).await;
    let parent = ThreadId::new();
    let side = ThreadId::new();
    let key = mark_im_side(&mut app, side, parent);
    assert_eq!(app.im_side_auto_return_parent(key).await, Some(parent));

    // A completion for another thread or backend cannot return this idle IM side.
    for other in [
        key.backend_id.thread(ThreadId::new()),
        BackendId::new().thread(side),
    ] {
        assert_eq!(app.im_side_auto_return_parent(other).await, None);
        assert_eq!(app.current_displayed_thread_id(), Some(side));
    }

    // Interactive reuse of a retained side replaces its earlier IM policy.
    app.threads
        .side_threads
        .get_mut(&side)
        .unwrap()
        .auto_return_on_turn_complete = false;
    assert_eq!(app.im_side_auto_return_parent(key).await, None);
}

#[tokio::test]
async fn im_side_return_waits_for_store_turn_and_accepted_follow_up_dispatch() {
    // Dispatch receipts belong to the production view mailbox. The legacy direct-op
    // fixture bypasses that mailbox and cannot represent its before-dispatch window.
    let (mut app, _tui, _events) = boxed_future!(super::view_routing_tests::make_routed_test_app())
        .await
        .expect("routed view fixture");
    let parent = ThreadId::new();
    let side = ThreadId::new();
    let key = mark_im_side(&mut app, side, parent);
    let store = Arc::clone(&app.threads.thread_event_channels[&side].store);
    store
        .lock()
        .await
        .push_notification(turn_started_notification(side, "following-turn"));
    assert_eq!(app.im_side_auto_return_parent(key).await, None);
    store.lock().await.clear_active_turn_id();
    assert_eq!(app.im_side_auto_return_parent(key).await, Some(parent));

    // The accepted user turn is still in the app mailbox: TurnStarted has not updated the store.
    app.chat_widget
        .submit_user_message_as_plain_user_turn("accepted follow-up".into())
        .expect("accepted user turn");
    assert!(app.chat_widget.has_undispatched_input());
    assert_eq!(app.active_turn_id_for_thread(side).await, None);
    assert_eq!(app.im_side_auto_return_parent(key).await, None);
    assert_eq!(app.current_displayed_thread_id(), Some(side));
}

#[tokio::test]
async fn background_im_side_completion_preserves_foreground_selection() {
    let mut app = boxed_future!(make_test_app()).await;
    let foreground = ThreadId::new();
    let side = ThreadId::new();
    app.configure_test_thread(foreground);
    app.ensure_thread_channel(side);
    let key = app.thread_view_key(side);
    let (mut widget, _sender, _events, _ops) =
        boxed_future!(make_chatwidget_manual_with_sender()).await;
    widget.handle_side_thread_session(test_thread_session(side, app.config.cwd.to_path_buf()));
    app.insert_attached_widget(key, widget, app.task_root);
    let mut state = SideThreadState::new(foreground);
    state.auto_return_on_turn_complete = true;
    app.threads.side_threads.insert(side, state);

    app.handle_background_notification(
        key,
        turn_completed_notification(side, "side-turn", TurnStatus::Completed),
    );
    assert_eq!(app.current_displayed_thread_id(), Some(foreground));
    assert!(app.threads.side_threads.contains_key(&side));
    assert_eq!(app.im_side_auto_return_parent(key).await, None);
}

#[test]
fn foreground_im_side_completion_returns_only_for_its_own_thread() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()?;
    runtime.block_on(boxed_future!(assert_foreground_im_side_completion_route()))
}

async fn assert_foreground_im_side_completion_route() -> Result<()> {
    // These helpers are visible to sibling modules through app::tests. Keep both
    // construction and polling behind the non-inline factory on Windows/MSVC.
    let (mut app, mut tui, mut events) =
        boxed_future!(super::view_routing_tests::make_routed_test_app()).await?;
    let mut server =
        boxed_future!(crate::start_embedded_app_server_for_picker(&app.config)).await?;

    // Return ordinary assertion errors through this block so even a failed route
    // check naturally shuts down the embedded server before the test reports it.
    let scenario: Result<()> = boxed_future!(async {
        // Starting idle sessions requires no model request. A real subscribed
        // parent lets the completion hook exercise production selection/cleanup.
        let parent = boxed_future!(server.start_thread(&app.config)).await?;
        let child = boxed_future!(server.start_thread(&app.config)).await?;
        let parent_id = parent.session.thread_id;
        let child_id = child.session.thread_id;
        let owner = server.backend_id();
        app.bind_test_backend(owner);
        app.ensure_thread_channel(parent_id).backend_id = Some(owner);
        boxed_future!(app.enqueue_primary_thread_session(parent.session, parent.turns)).await?;
        boxed_future!(drain_app_events(
            &mut app,
            &mut tui,
            &mut server,
            &mut events,
        ))
        .await?;

        let child_key = owner.thread(child_id);
        let channel = app.ensure_thread_channel(child_id);
        channel.backend_id = Some(owner);
        channel
            .store
            .lock()
            .await
            .set_session(child.session.clone(), child.turns);
        let mut widget = super::view_routing_tests::widget(&app, &mut tui);
        widget.handle_side_thread_session(child.session);
        app.insert_attached_widget(child_key, widget, app.task_root);
        let mut side = SideThreadState::new(parent_id);
        side.auto_return_on_turn_complete = true;
        color_eyre::eyre::ensure!(
            side.storage == crate::app_server_session::SideChatStorage::Temporary,
            "the fixture must exercise temporary side cleanup",
        );
        app.threads.side_threads.insert(child_id, side);
        app.select_loaded_view(child_key);
        color_eyre::eyre::ensure!(app.active_thread_id() == Some(child_id));

        // This intentionally bypasses event ingress: the foreground completion
        // handler itself must reject another notification's thread as a trigger.
        boxed_future!(app.handle_active_thread_event(
            &mut tui,
            &mut server,
            ThreadBufferedEvent::Notification(Box::new(turn_completed_notification(
                ThreadId::new(),
                "unrelated-turn",
                TurnStatus::Completed,
            ))),
        ))
        .await?;
        color_eyre::eyre::ensure!(
            app.current_displayed_thread_id() == Some(child_id),
            "another thread's completion stole focus from the IM side",
        );
        color_eyre::eyre::ensure!(app.threads.side_threads.contains_key(&child_id));

        // Removing the production hook makes this parent-selection assertion fail;
        // calling only the policy helper cannot satisfy this regression.
        boxed_future!(app.handle_active_thread_event(
            &mut tui,
            &mut server,
            ThreadBufferedEvent::Notification(Box::new(turn_completed_notification(
                child_id,
                "side-turn",
                TurnStatus::Completed,
            ))),
        ))
        .await?;
        color_eyre::eyre::ensure!(
            app.current_displayed_thread_id() == Some(parent_id),
            "the foreground IM side completion did not select its parent",
        );
        color_eyre::eyre::ensure!(!app.threads.side_threads.contains_key(&child_id));
        color_eyre::eyre::ensure!(!app.threads.thread_event_channels.contains_key(&child_id));
        color_eyre::eyre::ensure!(app.thread_views.get(child_key).is_none());
        boxed_future!(drain_app_events(
            &mut app,
            &mut tui,
            &mut server,
            &mut events,
        ))
        .await?;
        color_eyre::eyre::ensure!(app.current_displayed_thread_id() == Some(parent_id));
        Ok(())
    })
    .await;

    let shutdown = boxed_future!(server.shutdown()).await;
    scenario?;
    shutdown?;
    Ok(())
}
