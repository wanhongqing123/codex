//! One host reply to an original live command/file prompt. UUIDs are local to
//! the pending registry, absent from serialized history, and never derived from
//! a model call ID. Core retains the waiter and its decision policy throughout.
use crate::CodexThread;
use crate::state::ApprovalReplyKind;
use codex_protocol::approvals::{ApplyPatchApprovalRequestEvent, ExecApprovalRequestEvent};
use codex_protocol::error::{CodexErr, Result as CodexResult};
use codex_protocol::protocol::{Op, ReviewDecision};
use std::sync::{Arc, Weak};
use tokio_util::sync::{CancellationToken, DropGuard};
use uuid::Uuid;

pub struct ApprovalReply {
    thread: Weak<CodexThread>,
    id: Uuid,
    kind: ApprovalReplyKind,
    closed: CancellationToken,
    abandon: Option<DropGuard>,
}
impl ApprovalReply {
    /// Resolves when the original prompt is answered, withdrawn or canceled.
    pub fn closed(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.closed.clone().cancelled_owned()
    }
    /// Admission follows the original submission queue. Core claims the same
    /// live nonce before applying any policy/persistent amendment. Queued is
    /// not execution success; dropping an unused handle releases its wait.
    pub async fn send(mut self, decision: ReviewDecision) -> CodexResult<()> {
        if self.closed.is_cancelled() {
            return Err(CodexErr::InvalidRequest(
                "Approval is no longer live".to_owned(),
            ));
        }
        let thread = self.thread.upgrade().ok_or(CodexErr::InternalAgentDied)?;
        let op = match self.kind {
            ApprovalReplyKind::Exec => Op::ExecApprovalBound {
                reply_id: self.id,
                decision,
            },
            ApprovalReplyKind::Patch => Op::PatchApprovalBound {
                reply_id: self.id,
                decision,
            },
        };
        thread.submit(op).await?;
        // A queued decision is now owned by Core. Shutdown/Stop clears the
        // original pending registry even if that submission is later discarded.
        if let Some(guard) = self.abandon.take() {
            let _ = guard.disarm();
        }
        Ok(())
    }
}
impl CodexThread {
    async fn bind_approval_reply(
        self: &Arc<Self>,
        key: &str,
        turn: &str,
        id: Uuid,
        kind: ApprovalReplyKind,
    ) -> Option<ApprovalReply> {
        let active = self.session.active_turn.lock().await;
        let turn_state = active.as_ref()?.turn_state.lock().await;
        let closed = turn_state.bind_approval_reply(key, turn, id, kind)?;
        Some(ApprovalReply {
            thread: Arc::downgrade(self),
            id,
            kind,
            abandon: Some(closed.clone().drop_guard()),
            closed,
        })
    }
    /// Bind exactly once to the original live request. A serialized request has
    /// no local nonce; a retry with the same call/turn IDs has a different nonce.
    pub async fn exec_approval_reply(
        self: &Arc<Self>,
        request: &ExecApprovalRequestEvent,
    ) -> Option<ApprovalReply> {
        self.bind_approval_reply(
            &request.effective_approval_id(),
            &request.turn_id,
            request.reply_id?,
            ApprovalReplyKind::Exec,
        )
        .await
    }
    /// Same live-only binding for an original file-change approval.
    pub async fn patch_approval_reply(
        self: &Arc<Self>,
        request: &ApplyPatchApprovalRequestEvent,
    ) -> Option<ApprovalReply> {
        self.bind_approval_reply(
            &request.call_id,
            &request.turn_id,
            request.reply_id?,
            ApprovalReplyKind::Patch,
        )
        .await
    }
}
