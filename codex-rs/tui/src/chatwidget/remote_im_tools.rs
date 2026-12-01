//! Route live tool details by originating turn. Historical replay only rebuilds the TUI.

use super::*;
use crate::multi_ai_code_im_bridge as bridge;

pub(super) struct ToolCallState {
    tool_type: &'static str,
    next_sequence: u64,
    started: bool,
    completed: bool,
}

impl ToolCallState {
    fn new(tool_type: &'static str) -> Self {
        Self {
            tool_type,
            next_sequence: 0,
            started: false,
            completed: false,
        }
    }
}

impl ChatWidget {
    fn remote_im_tool_route(
        &self,
        thread_id: &str,
        turn_id: &str,
        from_replay: bool,
    ) -> Option<RemoteImTurnRoute> {
        if from_replay
            || !self.remote_im_forwarding_active
            || thread_id.is_empty()
            || self
                .thread_id
                .is_some_and(|current| current.to_string() != thread_id)
        {
            return None;
        }
        self.remote_im_route_for_turn(turn_id)
    }

    pub(super) fn forward_remote_im_tool_snapshot(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item: &ThreadItemPayload,
        completed: bool,
        from_replay: bool,
    ) {
        let Some(tool_type) = bridge::tool_item_type(item) else {
            return;
        };
        let Some(route) = self.remote_im_tool_route(thread_id, turn_id, from_replay) else {
            return;
        };
        let item_id = item.id();
        let state = self
            .remote_im_tool_calls
            .entry((turn_id.to_string(), item_id.to_string()))
            .or_insert_with(|| ToolCallState::new(tool_type));
        if state.tool_type != tool_type || state.completed || (!completed && state.started) {
            return;
        }
        // A completed snapshot is independently usable when the start was missed.
        state.started |= !completed;
        state.completed = completed;
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        bridge::send_tool_snapshot(
            &bridge::ToolEventContext {
                thread_id,
                turn_id,
                item_id,
                reply_id: &route.reply_id,
                task_id: route.task_id.as_deref(),
                sequence,
            },
            item,
            completed,
        );
    }

    pub(super) fn forward_remote_im_tool_output(
        &mut self,
        identity: (&str, &str, &str),
        tool_type: &'static str,
        delta: &str,
        progress: bool,
        from_replay: bool,
    ) {
        let (thread_id, turn_id, item_id) = identity;
        let Some(route) = self.remote_im_tool_route(thread_id, turn_id, from_replay) else {
            return;
        };
        if delta.is_empty() {
            return;
        }
        let state = self
            .remote_im_tool_calls
            .entry((turn_id.to_string(), item_id.to_string()))
            .or_insert_with(|| ToolCallState::new(tool_type));
        if state.completed || state.tool_type != tool_type {
            return;
        }
        for chunk in bridge::tool_output_chunks(delta) {
            bridge::send_tool_output(
                &bridge::ToolEventContext {
                    thread_id,
                    turn_id,
                    item_id,
                    reply_id: &route.reply_id,
                    task_id: route.task_id.as_deref(),
                    sequence: state.next_sequence,
                },
                tool_type,
                chunk,
                progress,
            );
            state.next_sequence += 1;
        }
    }
}
