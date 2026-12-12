//! Tracks pending approvals and retains their originating connection until resolution.

use std::collections::HashMap;
use std::collections::VecDeque;

use crate::app_command::AppCommand;
use crate::app_server_approval_conversions::granted_permission_profile_from_request;
use codex_app_server_client::AppServerReplyHandle;
use codex_app_server_client::AppServerRequestHandle;
use codex_app_server_protocol::CommandExecutionApprovalDecision;
use codex_app_server_protocol::CommandExecutionRequestApprovalResponse;
use codex_app_server_protocol::FileChangeRequestApprovalResponse;
use codex_app_server_protocol::McpServerElicitationRequestResponse;
use codex_app_server_protocol::PermissionsRequestApprovalResponse;
use codex_app_server_protocol::RequestId as AppServerRequestId;
use codex_app_server_protocol::ServerRequest;
use codex_protocol::request_permissions::RequestPermissionProfile as CoreRequestPermissionProfile;

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AppServerRequestResolution {
    pub(super) request_id: AppServerRequestId,
    pub(super) result: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnsupportedAppServerRequest {
    pub(super) request_id: AppServerRequestId,
    pub(super) message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedAppServerRequest {
    ExecApproval {
        thread_id: String,
        id: String,
    },
    FileChangeApproval {
        thread_id: String,
        id: String,
    },
    PermissionsApproval {
        thread_id: String,
        id: String,
    },
    UserInput {
        call_id: String,
    },
    McpElicitation {
        server_name: String,
        request_id: AppServerRequestId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedThreadAppServerRequest {
    pub(crate) thread_id: String,
    pub(crate) request: ResolvedAppServerRequest,
}

pub(in crate::app) struct BufferedServerRequest {
    pub(in crate::app) request: ServerRequest,
    pub(in crate::app) reply: AppServerReplyHandle,
}

impl BufferedServerRequest {
    pub(in crate::app) fn new(request: ServerRequest, origin: &AppServerRequestHandle) -> Self {
        Self {
            reply: origin.server_request_reply_handle(request.id().clone()),
            request,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct PendingAppServerRequests {
    exec: Box<ExecApprovalRegistry>,
    file_change_approvals: HashMap<(String, String), PendingServerRequest>,
    permissions_approvals: HashMap<(String, String), PendingServerRequest>,
    user_inputs: HashMap<(String, String), VecDeque<PendingUserInputRequest>>,
    mcp_requests: HashMap<McpRequestKey, PendingServerRequest>,
    pub(super) user_verification: super::user_verification_requests::UserVerificationRequests,
}

#[derive(Debug, Default)]
struct ExecApprovalRegistry {
    pending: HashMap<(String, String), PendingServerRequest>,
    summaries: HashMap<(String, String), String>,
    resolved: HashMap<(String, String), ResolvedExecApproval>,
    resolved_order: VecDeque<(String, String)>,
}

const MAX_RESOLVED_EXEC_APPROVAL_AUDIT: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecApprovalResolutionSource {
    LocalTui,
    RemoteDecision,
    RemoteImInput,
}

impl ExecApprovalResolutionSource {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::LocalTui => "local-tui",
            Self::RemoteDecision => "remote-decision",
            Self::RemoteImInput => "remote-im-input",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResolvedExecApproval {
    pub(super) decision: CommandExecutionApprovalDecision,
    pub(super) source: ExecApprovalResolutionSource,
    pub(super) command_summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AutoDeclinedExecApproval {
    pub(super) approval_id: String,
    pub(super) command_summary: String,
}

fn privacy_safe_command_summary(command: Option<&str>) -> String {
    let executable = command
        .map(str::trim_start)
        .and_then(|command| match command.as_bytes().first().copied() {
            Some(quote @ (b'\'' | b'"')) => command[1..]
                .find(char::from(quote))
                .map(|end| &command[1..end + 1]),
            Some(_) => command.split_whitespace().next(),
            None => None,
        })
        .and_then(|item| item.rsplit(['/', '\\']).next())
        .filter(|item| !item.is_empty())
        .unwrap_or("command");
    let executable = executable.chars().take(64).collect::<String>();
    format!("{executable} …")
}

impl PendingAppServerRequests {
    fn canonical_thread_id(thread_id: &str) -> String {
        codex_protocol::ThreadId::from_string(thread_id)
            .map(|thread_id| thread_id.to_string())
            .unwrap_or_else(|_| thread_id.to_string())
    }

    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        self.retain_threads(|_| false);
    }

    pub(super) fn retain_threads(&mut self, mut keep: impl FnMut(&str) -> bool) {
        // Pending command replies and their decision audit share the thread lifecycle. Retaining
        // only pending replies would leak summaries and let stale FIFO entries evict live audits.
        self.exec.pending.retain(|(thread, _), _| keep(thread));
        self.exec.summaries.retain(|(thread, _), _| keep(thread));
        self.exec.resolved.retain(|(thread, _), _| keep(thread));
        self.exec.resolved_order.retain(|(thread, _)| keep(thread));
        self.file_change_approvals
            .retain(|(thread, _), _| keep(thread));
        self.permissions_approvals
            .retain(|(thread, _), _| keep(thread));
        self.user_inputs.retain(|(thread, _), _| keep(thread));
        self.mcp_requests.retain(|key, _| keep(&key.thread_id));
        self.user_verification.retain_threads(keep);
    }

    pub(super) fn cancel_thread_verification(&mut self, thread_id: &str) {
        for (server_name, request_id) in self.user_verification.cancel_thread(thread_id) {
            self.mcp_requests.remove(&McpRequestKey {
                thread_id: Self::canonical_thread_id(thread_id),
                server_name,
                request_id,
            });
        }
    }

    pub(super) fn has_exec_approval(&self, thread_id: &str, id: &str) -> bool {
        self.exec
            .pending
            .contains_key(&(Self::canonical_thread_id(thread_id), id.to_string()))
    }

    /// Snapshot command approvals that currently block this thread.
    ///
    /// Remote IM input uses this list to decline only the waiting command before steering the
    /// same turn. Returning owned ids avoids holding a borrow while each app-server response is
    /// awaited, and sorting makes diagnostics/tests deterministic despite the HashMap storage.
    pub(super) fn exec_approval_ids_for_thread(&self, thread_id: &str) -> Vec<String> {
        let thread_id = Self::canonical_thread_id(thread_id);
        let mut ids = self
            .exec
            .pending
            .keys()
            .filter_map(|(candidate_thread_id, id)| {
                (candidate_thread_id == &thread_id).then_some(id.clone())
            })
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    pub(super) fn exec_approval_command_summary(&self, thread_id: &str, id: &str) -> String {
        self.exec
            .summaries
            .get(&(Self::canonical_thread_id(thread_id), id.to_string()))
            .cloned()
            .unwrap_or_else(|| "command".to_string())
    }

    pub(super) fn resolved_exec_approval(
        &self,
        thread_id: &str,
        id: &str,
    ) -> Option<&ResolvedExecApproval> {
        self.exec
            .resolved
            .get(&(Self::canonical_thread_id(thread_id), id.to_string()))
    }

    pub(super) fn note_exec_approval_resolved(
        &mut self,
        thread_id: &str,
        id: &str,
        decision: CommandExecutionApprovalDecision,
        source: ExecApprovalResolutionSource,
    ) {
        let key = (Self::canonical_thread_id(thread_id), id.to_string());
        if self.exec.resolved.contains_key(&key) {
            return;
        }
        let command_summary = self
            .exec
            .summaries
            .remove(&key)
            .unwrap_or_else(|| "command".to_string());
        self.exec.resolved.insert(
            key.clone(),
            ResolvedExecApproval {
                decision,
                source,
                command_summary,
            },
        );
        self.exec.resolved_order.push_back(key);
        while self.exec.resolved_order.len() > MAX_RESOLVED_EXEC_APPROVAL_AUDIT {
            if let Some(expired) = self.exec.resolved_order.pop_front() {
                self.exec.resolved.remove(&expired);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn restore_exec_approval(
        &mut self,
        thread_id: &str,
        id: String,
        request_id: AppServerRequestId,
    ) {
        self.restore_exec_approval_pending(
            thread_id,
            id,
            PendingServerRequest {
                request_id,
                reply: None,
            },
        );
    }

    pub(in crate::app) fn restore_exec_approval_pending(
        &mut self,
        thread_id: &str,
        id: String,
        request: PendingServerRequest,
    ) {
        let key = (Self::canonical_thread_id(thread_id), id);
        self.exec
            .summaries
            .entry(key.clone())
            .or_insert_with(|| "command".to_string());
        self.exec.pending.entry(key).or_insert(request);
    }

    #[cfg(test)]
    pub(super) fn note_server_request(
        &mut self,
        request: &ServerRequest,
    ) -> Option<UnsupportedAppServerRequest> {
        self.note_server_request_owned(request, /*reply*/ None)
    }

    fn note_server_request_owned(
        &mut self,
        request: &ServerRequest,
        reply: Option<AppServerReplyHandle>,
    ) -> Option<UnsupportedAppServerRequest> {
        let pending = |request_id: &AppServerRequestId| PendingServerRequest {
            request_id: request_id.clone(),
            reply: reply.clone(),
        };
        match request {
            ServerRequest::CommandExecutionRequestApproval { request_id, params } => {
                let approval_id = params
                    .approval_id
                    .clone()
                    .unwrap_or_else(|| params.item_id.clone());
                let key = (Self::canonical_thread_id(&params.thread_id), approval_id);
                self.exec.resolved.remove(&key);
                self.exec
                    .resolved_order
                    .retain(|candidate| candidate != &key);
                self.exec.summaries.insert(
                    key.clone(),
                    privacy_safe_command_summary(params.command.as_deref()),
                );
                self.exec.pending.insert(key, pending(request_id));
                None
            }
            ServerRequest::FileChangeRequestApproval { request_id, params } => {
                self.file_change_approvals.insert(
                    (
                        Self::canonical_thread_id(&params.thread_id),
                        params.item_id.clone(),
                    ),
                    pending(request_id),
                );
                None
            }
            ServerRequest::PermissionsRequestApproval { request_id, params } => {
                // TODO(anp): Remove this duplicate validation once core permission paths remain
                // PathUri after crossing the app-server boundary. Native permission paths do not
                // yet have an ingress validation step, so validate them here before recording the
                // request as pending. Discovering an invalid path later in a UI delivery path
                // would leave the app-server RPC waiting without a clean rejection path.
                if let Err(err) = CoreRequestPermissionProfile::try_from(params.permissions.clone())
                {
                    return Some(UnsupportedAppServerRequest {
                        request_id: request_id.clone(),
                        message: format!("failed to localize requested filesystem paths: {err}"),
                    });
                }
                self.permissions_approvals.insert(
                    (
                        Self::canonical_thread_id(&params.thread_id),
                        params.item_id.clone(),
                    ),
                    pending(request_id),
                );
                None
            }
            ServerRequest::ToolRequestUserInput { request_id, params } => {
                self.user_inputs
                    .entry((
                        Self::canonical_thread_id(&params.thread_id),
                        params.turn_id.clone(),
                    ))
                    .or_default()
                    .push_back(PendingUserInputRequest {
                        item_id: params.item_id.clone(),
                        request: pending(request_id),
                    });
                None
            }
            ServerRequest::McpServerElicitationRequest { request_id, params } => {
                let thread_id = Self::canonical_thread_id(&params.thread_id);
                self.user_verification
                    .note_request(&thread_id, request_id, params);
                self.mcp_requests.insert(
                    McpRequestKey {
                        thread_id,
                        server_name: params.server_name.clone(),
                        request_id: request_id.clone(),
                    },
                    pending(request_id),
                );
                None
            }
            ServerRequest::DynamicToolCall { .. } => None,
            ServerRequest::ChatgptAuthTokensRefresh { .. } => None,
            ServerRequest::AttestationGenerate { request_id, .. } => {
                Some(UnsupportedAppServerRequest {
                    request_id: request_id.clone(),
                    message: "Attestation generation is not available in TUI.".to_string(),
                })
            }
            ServerRequest::ApplyPatchApproval { request_id, .. } => {
                Some(UnsupportedAppServerRequest {
                    request_id: request_id.clone(),
                    message: "Legacy patch approval requests are not available in TUI yet."
                        .to_string(),
                })
            }
            ServerRequest::ExecCommandApproval { request_id, .. } => {
                Some(UnsupportedAppServerRequest {
                    request_id: request_id.clone(),
                    message: "Legacy command approval requests are not available in TUI yet."
                        .to_string(),
                })
            }
        }
    }

    pub(in crate::app) fn note_buffered_request(
        &mut self,
        request: &BufferedServerRequest,
    ) -> Option<UnsupportedAppServerRequest> {
        self.note_server_request_owned(&request.request, Some(request.reply.clone()))
    }

    #[cfg(test)]
    pub(super) fn take_resolution<T>(
        &mut self,
        thread_id: &str,
        op: T,
    ) -> Result<Option<AppServerRequestResolution>, String>
    where
        T: Into<AppCommand>,
    {
        Ok(self
            .take_resolution_record(thread_id, op)?
            .map(|resolution| AppServerRequestResolution {
                request_id: resolution.request.request_id,
                result: resolution.result,
            }))
    }

    pub(in crate::app) fn take_resolution_record<T>(
        &mut self,
        thread_id: &str,
        op: T,
    ) -> Result<Option<PendingResolution>, String>
    where
        T: Into<AppCommand>,
    {
        let thread_id = Self::canonical_thread_id(thread_id);
        let op: AppCommand = match op.into() {
            AppCommand::ResolveUserVerification {
                server_name,
                request_id,
                response,
            } => {
                let (decision, content, meta) = match response {
                    crate::app_command::UserVerificationResponse::Accept { proof } => (
                        codex_app_server_protocol::McpServerElicitationAction::Accept,
                        Some(
                            serde_json::to_value(proof)
                                .map_err(|_| "Invalid verification proof".to_string())?,
                        ),
                        None,
                    ),
                    crate::app_command::UserVerificationResponse::Cancel => (
                        codex_app_server_protocol::McpServerElicitationAction::Cancel,
                        None,
                        Some(serde_json::json!({"openai/userVerificationReason": "userCancelled"})),
                    ),
                    crate::app_command::UserVerificationResponse::Failed { error } => {
                        // Serialize only the closed protocol reason, never the display message.
                        let error = serde_json::to_value(error)
                            .map_err(|_| "Invalid verification error".to_string())?;
                        (
                            codex_app_server_protocol::McpServerElicitationAction::Cancel,
                            None,
                            Some(
                                serde_json::json!({"openai/userVerificationReason": error["reason"]}),
                            ),
                        )
                    }
                };
                AppCommand::ResolveElicitation {
                    server_name,
                    request_id,
                    decision,
                    content,
                    meta,
                }
            }
            op => op,
        };
        if let AppCommand::ResolveElicitation {
            server_name,
            request_id,
            ..
        } = &op
        {
            self.user_verification
                .remove(&thread_id, server_name, request_id);
        }
        let resolution = match &op {
            // Removing the request id is the single compare-and-set point for every decision
            // source (local TUI, explicit Remote IM approval, or automatic Remote IM decline).
            // App events are serialized; after the first claimant removes this entry, every late
            // decision observes None and must remain a side-effect-free no-op.
            AppCommand::ExecApproval { id, decision, .. } => self
                .exec
                .pending
                .remove(&(thread_id.clone(), id.clone()))
                .map(|request| {
                    Ok::<PendingResolution, String>(PendingResolution {
                        request,
                        result: serde_json::to_value(CommandExecutionRequestApprovalResponse {
                            decision: decision.clone(),
                        })
                        .map_err(|err| {
                            format!(
                                "failed to serialize command execution approval response: {err}"
                            )
                        })?,
                    })
                })
                .transpose()?,
            AppCommand::PatchApproval { id, decision } => self
                .file_change_approvals
                .remove(&(thread_id.clone(), id.clone()))
                .map(|request| {
                    Ok::<PendingResolution, String>(PendingResolution {
                        request,
                        result: serde_json::to_value(FileChangeRequestApprovalResponse {
                            decision: decision.clone(),
                        })
                        .map_err(|err| {
                            format!("failed to serialize file change approval response: {err}")
                        })?,
                    })
                })
                .transpose()?,
            AppCommand::RequestPermissionsResponse { id, response } => self
                .permissions_approvals
                .remove(&(thread_id.clone(), id.clone()))
                .map(|request| {
                    Ok::<PendingResolution, String>(PendingResolution {
                        request,
                        result: serde_json::to_value(PermissionsRequestApprovalResponse {
                            permissions: granted_permission_profile_from_request(
                                response.permissions.clone(),
                            ),
                            scope: response.scope.into(),
                            strict_auto_review: response.strict_auto_review.then_some(true),
                        })
                        .map_err(|err| {
                            format!("failed to serialize permissions approval response: {err}")
                        })?,
                    })
                })
                .transpose()?,
            AppCommand::UserInputAnswer { id, response } => self
                .pop_user_input_request_for_turn(&thread_id, id)
                .map(|pending| {
                    Ok::<PendingResolution, String>(PendingResolution {
                        request: pending.request,
                        result: serde_json::to_value(response).map_err(|err| {
                            format!("failed to serialize request_user_input response: {err}")
                        })?,
                    })
                })
                .transpose()?,
            AppCommand::ResolveElicitation {
                server_name,
                request_id,
                decision,
                content,
                meta,
            } => self
                .mcp_requests
                .remove(&McpRequestKey {
                    thread_id: thread_id.clone(),
                    server_name: server_name.to_string(),
                    request_id: request_id.clone(),
                })
                .map(|request| {
                    Ok::<PendingResolution, String>(PendingResolution {
                        request,
                        result: serde_json::to_value(McpServerElicitationRequestResponse {
                            action: *decision,
                            content: content.clone(),
                            meta: meta.clone(),
                        })
                        .map_err(|err| {
                            format!("failed to serialize MCP elicitation response: {err}")
                        })?,
                    })
                })
                .transpose()?,
            _ => None,
        };
        Ok(resolution)
    }

    pub(super) fn resolve_notification(
        &mut self,
        thread_id: &str,
        request_id: &AppServerRequestId,
    ) -> Option<ResolvedThreadAppServerRequest> {
        let thread_id = Self::canonical_thread_id(thread_id);
        if let Some(key) = self.exec.pending.iter().find_map(|(key, value)| {
            (key.0 == thread_id && &value.request_id == request_id).then(|| key.clone())
        }) {
            self.exec.pending.remove(&key);
            self.exec.summaries.remove(&key);
            return Some(ResolvedThreadAppServerRequest {
                thread_id: key.0.clone(),
                request: ResolvedAppServerRequest::ExecApproval {
                    thread_id: key.0,
                    id: key.1,
                },
            });
        }

        if let Some(key) = self.file_change_approvals.iter().find_map(|(key, value)| {
            (key.0 == thread_id && &value.request_id == request_id).then(|| key.clone())
        }) {
            self.file_change_approvals.remove(&key);
            return Some(ResolvedThreadAppServerRequest {
                thread_id: key.0.clone(),
                request: ResolvedAppServerRequest::FileChangeApproval {
                    thread_id: key.0,
                    id: key.1,
                },
            });
        }

        if let Some(key) = self.permissions_approvals.iter().find_map(|(key, value)| {
            (key.0 == thread_id && &value.request_id == request_id).then(|| key.clone())
        }) {
            self.permissions_approvals.remove(&key);
            return Some(ResolvedThreadAppServerRequest {
                thread_id: key.0.clone(),
                request: ResolvedAppServerRequest::PermissionsApproval {
                    thread_id: key.0,
                    id: key.1,
                },
            });
        }

        if let Some(pending) = self.remove_user_input_request(&thread_id, request_id) {
            return Some(ResolvedThreadAppServerRequest {
                thread_id,
                request: ResolvedAppServerRequest::UserInput {
                    call_id: pending.item_id,
                },
            });
        }

        if let Some(key) = self.mcp_requests.iter().find_map(|(key, value)| {
            (key.thread_id == thread_id && &value.request_id == request_id).then(|| key.clone())
        }) {
            self.mcp_requests.remove(&key);
            self.user_verification
                .remove(&key.thread_id, &key.server_name, &key.request_id);
            return Some(ResolvedThreadAppServerRequest {
                thread_id: key.thread_id,
                request: ResolvedAppServerRequest::McpElicitation {
                    server_name: key.server_name,
                    request_id: key.request_id,
                },
            });
        }

        None
    }

    pub(super) fn contains_server_request(&self, request: &ServerRequest) -> bool {
        matches!(request, ServerRequest::ChatgptAuthTokensRefresh { .. })
            || self.pending_request(request).is_some()
    }

    fn pending_request(&self, request: &ServerRequest) -> Option<&PendingServerRequest> {
        match request {
            ServerRequest::CommandExecutionRequestApproval { request_id, params } => {
                let approval_id = params.approval_id.as_ref().unwrap_or(&params.item_id);
                self.exec
                    .pending
                    .get(&(
                        Self::canonical_thread_id(&params.thread_id),
                        approval_id.clone(),
                    ))
                    .filter(|pending| &pending.request_id == request_id)
            }
            ServerRequest::FileChangeRequestApproval { request_id, params } => self
                .file_change_approvals
                .get(&(
                    Self::canonical_thread_id(&params.thread_id),
                    params.item_id.clone(),
                ))
                .filter(|pending| &pending.request_id == request_id),
            ServerRequest::PermissionsRequestApproval { request_id, params } => self
                .permissions_approvals
                .get(&(
                    Self::canonical_thread_id(&params.thread_id),
                    params.item_id.clone(),
                ))
                .filter(|pending| &pending.request_id == request_id),
            ServerRequest::ToolRequestUserInput { request_id, params } => self
                .user_inputs
                .get(&(
                    Self::canonical_thread_id(&params.thread_id),
                    params.turn_id.clone(),
                ))
                .and_then(|queue| {
                    queue
                        .iter()
                        .find(|pending| &pending.request.request_id == request_id)
                        .map(|pending| &pending.request)
                }),
            ServerRequest::McpServerElicitationRequest { request_id, params } => {
                self.mcp_requests.get(&McpRequestKey {
                    thread_id: Self::canonical_thread_id(&params.thread_id),
                    server_name: params.server_name.clone(),
                    request_id: request_id.clone(),
                })
            }
            ServerRequest::ChatgptAuthTokensRefresh { .. } => None,
            ServerRequest::DynamicToolCall { .. }
            | ServerRequest::AttestationGenerate { .. }
            | ServerRequest::ApplyPatchApproval { .. }
            | ServerRequest::ExecCommandApproval { .. } => None,
        }
    }

    pub(in crate::app) fn buffered_request(
        &self,
        request: ServerRequest,
    ) -> Option<BufferedServerRequest> {
        let reply = self.pending_request(&request)?.reply.clone()?;
        Some(BufferedServerRequest { request, reply })
    }

    fn pop_user_input_request_for_turn(
        &mut self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<PendingUserInputRequest> {
        let key = (thread_id.to_string(), turn_id.to_string());
        let pending = self.user_inputs.get_mut(&key).and_then(VecDeque::pop_front);
        if self.user_inputs.get(&key).is_some_and(VecDeque::is_empty) {
            self.user_inputs.remove(&key);
        }
        pending
    }

    fn remove_user_input_request(
        &mut self,
        thread_id: &str,
        request_id: &AppServerRequestId,
    ) -> Option<PendingUserInputRequest> {
        let (key, index) = self.user_inputs.iter().find_map(|(key, queue)| {
            if key.0 != thread_id {
                return None;
            }
            queue
                .iter()
                .position(|pending| &pending.request.request_id == request_id)
                .map(|index| (key.clone(), index))
        })?;
        let queue = self.user_inputs.get_mut(&key)?;
        let removed = queue.remove(index);
        if queue.is_empty() {
            self.user_inputs.remove(&key);
        }
        removed
    }
}

#[derive(Debug)]
struct PendingUserInputRequest {
    item_id: String,
    request: PendingServerRequest,
}

#[derive(Debug)]
pub(in crate::app) struct PendingServerRequest {
    pub(in crate::app) request_id: AppServerRequestId,
    pub(in crate::app) reply: Option<AppServerReplyHandle>,
}

pub(in crate::app) struct PendingResolution {
    pub(in crate::app) request: PendingServerRequest,
    pub(in crate::app) result: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct McpRequestKey {
    thread_id: String,
    server_name: String,
    request_id: AppServerRequestId,
}

#[cfg(test)]
mod tests {
    use super::ExecApprovalResolutionSource;
    use super::PendingAppServerRequests;
    use super::ResolvedAppServerRequest;
    use super::ResolvedThreadAppServerRequest;
    use super::UnsupportedAppServerRequest;
    use super::privacy_safe_command_summary;
    use crate::app_command::AppCommand as Op;
    use codex_app_server_protocol::AdditionalFileSystemPermissions;
    use codex_app_server_protocol::AdditionalNetworkPermissions;
    use codex_app_server_protocol::CommandExecutionApprovalDecision;
    use codex_app_server_protocol::CommandExecutionRequestApprovalParams;
    use codex_app_server_protocol::FileChangeApprovalDecision;
    use codex_app_server_protocol::FileChangeRequestApprovalParams;
    use codex_app_server_protocol::McpElicitationObjectType;
    use codex_app_server_protocol::McpElicitationSchema;
    use codex_app_server_protocol::McpServerElicitationAction;
    use codex_app_server_protocol::McpServerElicitationRequest;
    use codex_app_server_protocol::McpServerElicitationRequestParams;
    use codex_app_server_protocol::PermissionGrantScope;
    use codex_app_server_protocol::PermissionsRequestApprovalParams;
    use codex_app_server_protocol::PermissionsRequestApprovalResponse;
    use codex_app_server_protocol::RequestId as AppServerRequestId;
    use codex_app_server_protocol::ServerRequest;
    use codex_app_server_protocol::ToolRequestUserInputAnswer;
    use codex_app_server_protocol::ToolRequestUserInputParams;
    use codex_app_server_protocol::ToolRequestUserInputResponse;
    use codex_protocol::models::FileSystemPermissions;
    use codex_protocol::models::NetworkPermissions;
    use codex_protocol::request_permissions::RequestPermissionProfile;
    use codex_utils_absolute_path::AbsolutePathBuf;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::path::PathBuf;

    #[test]
    fn command_summary_keeps_only_the_executable_basename() {
        assert_eq!(
            privacy_safe_command_summary(Some(
                r#""C:\Program Files\PowerShell\pwsh.exe" -Command secret"#
            )),
            "pwsh.exe …"
        );
        assert_eq!(
            privacy_safe_command_summary(Some("Remove-Item C:\\private\\secret.txt")),
            "Remove-Item …"
        );
        assert_eq!(privacy_safe_command_summary(None), "command …");
    }

    #[test]
    fn approval_registry_stays_heap_backed_in_the_main_app_state() {
        let registry_size = std::mem::size_of::<PendingAppServerRequests>();
        let app_size = std::mem::size_of::<crate::app::App>();
        assert!(
            registry_size <= 256,
            "approval registry grew inline: {registry_size}"
        );
        assert!(
            app_size <= 64 * 1024,
            "App grew too large for the Windows main stack: {app_size}"
        );
    }

    #[test]
    fn retain_threads_preserves_exec_pending_summary_and_winner_only_for_retained_threads() {
        let mut pending = PendingAppServerRequests::default();
        for thread_id in ["retained", "discarded"] {
            pending.restore_exec_approval(
                thread_id,
                "waiting".to_string(),
                AppServerRequestId::Integer(1),
            );
            pending.restore_exec_approval(
                thread_id,
                "decided".to_string(),
                AppServerRequestId::Integer(2),
            );
            pending
                .take_resolution(
                    thread_id,
                    Op::exec_approval(
                        "decided".to_string(),
                        None,
                        CommandExecutionApprovalDecision::Decline,
                    ),
                )
                .expect("decision serializes")
                .expect("approval is pending");
            pending.note_exec_approval_resolved(
                thread_id,
                "decided",
                CommandExecutionApprovalDecision::Decline,
                ExecApprovalResolutionSource::RemoteImInput,
            );
        }

        pending.retain_threads(|thread| thread == "retained");

        assert_eq!(
            pending.exec_approval_ids_for_thread("retained"),
            ["waiting"]
        );
        assert!(pending.exec_approval_ids_for_thread("discarded").is_empty());
        let winner = pending
            .resolved_exec_approval("retained", "decided")
            .expect("retained thread keeps its decision audit");
        assert_eq!(winner.decision, CommandExecutionApprovalDecision::Decline);
        assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteImInput);
        assert!(
            pending
                .resolved_exec_approval("discarded", "decided")
                .is_none()
        );
        assert_eq!(
            pending.exec.summaries.keys().cloned().collect::<Vec<_>>(),
            [("retained".to_string(), "waiting".to_string())]
        );
        assert_eq!(
            pending
                .exec
                .resolved_order
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            [("retained".to_string(), "decided".to_string())]
        );

        // Clearing uses the same lifecycle path and must also forget completed decisions.
        pending.clear();
        assert!(pending.exec.pending.is_empty());
        assert!(pending.exec.summaries.is_empty());
        assert!(pending.exec.resolved.is_empty());
        assert!(pending.exec.resolved_order.is_empty());
    }

    #[test]
    fn retaining_threads_removes_fifo_entries_before_a_thread_reuses_approval_ids() {
        let mut pending = PendingAppServerRequests::default();
        for index in 0..super::MAX_RESOLVED_EXEC_APPROVAL_AUDIT {
            pending.note_exec_approval_resolved(
                "returning-thread",
                &index.to_string(),
                CommandExecutionApprovalDecision::Accept,
                ExecApprovalResolutionSource::LocalTui,
            );
        }
        pending.retain_threads(|_| false);
        // A later attachment can reuse approval IDs. An old FIFO key must not immediately
        // expire the new audit when it is inserted under that same thread and approval ID.
        pending.note_exec_approval_resolved(
            "returning-thread",
            "0",
            CommandExecutionApprovalDecision::Decline,
            ExecApprovalResolutionSource::RemoteDecision,
        );
        let winner = pending
            .resolved_exec_approval("returning-thread", "0")
            .expect("fresh winner survives old thread cleanup");
        assert_eq!(winner.decision, CommandExecutionApprovalDecision::Decline);
        assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteDecision);
        assert_eq!(pending.exec.resolved_order.len(), 1);
    }

    #[test]
    fn resolves_exec_approval_through_app_server_request_id() {
        let mut pending = PendingAppServerRequests::default();
        let request = ServerRequest::CommandExecutionRequestApproval {
            request_id: AppServerRequestId::Integer(41),
            params: CommandExecutionRequestApprovalParams {
                kind: Default::default(),
                thread_id: "thread-1".to_string(),
                turn_id: "turn-1".to_string(),
                item_id: "call-1".to_string(),
                started_at_ms: 0,
                approval_id: Some("approval-1".to_string()),
                environment_id: None,
                reason: None,
                network_approval_context: None,
                command: Some("ls".to_string()),
                cwd: None,
                command_actions: None,
                additional_permissions: None,
                proposed_execpolicy_amendment: None,
                proposed_network_policy_amendments: None,
                available_decisions: None,
            },
        };

        assert_eq!(pending.note_server_request(&request), None);

        let resolution = pending
            .take_resolution(
                "thread-1",
                &Op::ExecApproval {
                    id: "approval-1".to_string(),
                    turn_id: None,
                    decision: CommandExecutionApprovalDecision::Accept,
                },
            )
            .expect("resolution should serialize")
            .expect("request should be pending");

        assert_eq!(resolution.request_id, AppServerRequestId::Integer(41));
        assert_eq!(resolution.result, json!({ "decision": "accept" }));
    }

    #[test]
    fn snapshots_sorted_exec_approval_ids_for_only_the_requested_thread() {
        let mut pending = PendingAppServerRequests::default();
        let selected_thread = codex_protocol::ThreadId::new().to_string();
        let other_thread = codex_protocol::ThreadId::new().to_string();
        pending.restore_exec_approval(
            &selected_thread.to_ascii_uppercase(),
            "approval-z".to_string(),
            AppServerRequestId::Integer(1),
        );
        pending.restore_exec_approval(
            &selected_thread.replace('-', ""),
            "approval-a".to_string(),
            AppServerRequestId::Integer(2),
        );
        pending.restore_exec_approval(
            &other_thread,
            "approval-other".to_string(),
            AppServerRequestId::Integer(3),
        );

        assert_eq!(
            pending.exec_approval_ids_for_thread(&selected_thread),
            vec!["approval-a".to_string(), "approval-z".to_string()]
        );
    }

    #[test]
    fn first_exec_approval_resolution_wins_and_late_decisions_are_noops() {
        let mut pending = PendingAppServerRequests::default();
        let thread_id = codex_protocol::ThreadId::new().to_string();
        let request = ServerRequest::CommandExecutionRequestApproval {
            request_id: AppServerRequestId::Integer(44),
            params: CommandExecutionRequestApprovalParams {
                kind: Default::default(),
                thread_id: thread_id.clone(),
                turn_id: "turn-race".to_string(),
                item_id: "call-race".to_string(),
                started_at_ms: 0,
                approval_id: Some("approval-race".to_string()),
                environment_id: None,
                reason: None,
                network_approval_context: None,
                command: Some("Remove-Item C:\\private\\target".to_string()),
                cwd: None,
                command_actions: None,
                additional_permissions: None,
                proposed_execpolicy_amendment: None,
                proposed_network_policy_amendments: None,
                available_decisions: None,
            },
        };
        assert_eq!(pending.note_server_request(&request), None);

        let winning_decision = CommandExecutionApprovalDecision::Decline;
        assert!(
            pending
                .take_resolution(
                    &thread_id,
                    &Op::ExecApproval {
                        id: "approval-race".to_string(),
                        turn_id: Some("turn-race".to_string()),
                        decision: winning_decision.clone(),
                    },
                )
                .expect("winning decision should serialize")
                .is_some()
        );
        pending.note_exec_approval_resolved(
            &thread_id,
            "approval-race",
            winning_decision.clone(),
            ExecApprovalResolutionSource::RemoteImInput,
        );

        assert_eq!(
            pending
                .take_resolution(
                    &thread_id,
                    &Op::ExecApproval {
                        id: "approval-race".to_string(),
                        turn_id: Some("turn-race".to_string()),
                        decision: CommandExecutionApprovalDecision::Accept,
                    },
                )
                .expect("late decision lookup should not fail"),
            None
        );
        let winner = pending
            .resolved_exec_approval(&thread_id, "approval-race")
            .expect("winner audit should remain available");
        assert_eq!(winner.decision, winning_decision);
        assert_eq!(winner.source, ExecApprovalResolutionSource::RemoteImInput);
        assert_eq!(winner.command_summary, "Remove-Item …");
    }

    #[test]
    fn failed_exec_approval_resolution_can_be_restored_and_retried() {
        let mut pending = PendingAppServerRequests::default();
        let thread_id = codex_protocol::ThreadId::new().to_string();
        let request_id = AppServerRequestId::Integer(42);
        pending.restore_exec_approval(&thread_id, "approval-retry".to_string(), request_id.clone());

        let first = pending
            .take_resolution(
                &thread_id,
                &Op::ExecApproval {
                    id: "approval-retry".to_string(),
                    turn_id: Some("turn-retry".to_string()),
                    decision: CommandExecutionApprovalDecision::Accept,
                },
            )
            .expect("resolution should serialize")
            .expect("restored request should be pending");
        assert_eq!(first.request_id, request_id);

        pending.restore_exec_approval(&thread_id, "approval-retry".to_string(), first.request_id);
        let retry = pending
            .take_resolution(
                &thread_id,
                &Op::ExecApproval {
                    id: "approval-retry".to_string(),
                    turn_id: Some("turn-retry".to_string()),
                    decision: CommandExecutionApprovalDecision::Cancel,
                },
            )
            .expect("retry should serialize")
            .expect("failed request should remain retryable");
        assert_eq!(retry.request_id, AppServerRequestId::Integer(42));
        assert_eq!(retry.result, json!({ "decision": "cancel" }));
    }

    #[test]
    fn colliding_approvals_resolve_only_on_their_own_thread() {
        let approvals = [
            (
                "item/commandExecution/requestApproval",
                Op::ExecApproval {
                    id: "shared-id".to_string(),
                    turn_id: None,
                    decision: CommandExecutionApprovalDecision::Accept,
                },
            ),
            (
                "item/fileChange/requestApproval",
                Op::PatchApproval {
                    id: "shared-id".to_string(),
                    decision: FileChangeApprovalDecision::Accept,
                },
            ),
            (
                "item/permissions/requestApproval",
                Op::RequestPermissionsResponse {
                    id: "shared-id".to_string(),
                    response: codex_protocol::request_permissions::RequestPermissionsResponse {
                        permissions: RequestPermissionProfile::default(),
                        scope: codex_protocol::request_permissions::PermissionGrantScope::Turn,
                        strict_auto_review: false,
                    },
                },
            ),
        ];

        for (method, op) in approvals {
            let mut pending = PendingAppServerRequests::default();
            let thread_ids = [
                codex_protocol::ThreadId::new().to_string(),
                codex_protocol::ThreadId::new().to_string(),
            ];
            for (index, thread_id) in thread_ids.iter().enumerate() {
                let wire_thread_id = if index == 0 {
                    thread_id.to_ascii_uppercase()
                } else {
                    thread_id.replace('-', "")
                };
                let request: ServerRequest = serde_json::from_value(json!({
                    "method": method,
                    "id": index + 1,
                    "params": {
                        "threadId": wire_thread_id,
                        "turnId": "turn-1",
                        "itemId": "shared-id",
                        "startedAtMs": 0,
                        "cwd": if cfg!(windows) { r"C:\tmp" } else { "/tmp" },
                        "permissions": {},
                    },
                }))
                .expect("approval request should deserialize");
                assert_eq!(pending.note_server_request(&request), None);
                assert!(pending.contains_server_request(&request));
            }
            assert_eq!(
                pending.resolve_notification(&thread_ids[1], &AppServerRequestId::Integer(1)),
                None
            );

            for (thread_id, request_id) in thread_ids.iter().zip(1..=2) {
                let resolution = pending
                    .take_resolution(thread_id, &op)
                    .expect("approval resolution should serialize")
                    .expect("approval should remain pending on its own thread");
                assert_eq!(
                    resolution.request_id,
                    AppServerRequestId::Integer(request_id)
                );
            }
        }
    }

    #[test]
    fn rejects_permissions_with_paths_that_cannot_be_localized() {
        let mut pending = PendingAppServerRequests::default();
        let request_id = AppServerRequestId::Integer(7);
        let permissions = codex_app_server_protocol::RequestPermissionProfile {
            network: None,
            file_system: Some(AdditionalFileSystemPermissions {
                read: Some(vec![
                    serde_json::from_value(json!("relative/path"))
                        .expect("relative API path should deserialize"),
                ]),
                write: None,
                glob_scan_max_depth: None,
                entries: None,
            }),
        };
        let localization_error =
            RequestPermissionProfile::try_from(permissions.clone()).expect_err("relative path");
        let cwd = AbsolutePathBuf::try_from(PathBuf::from(if cfg!(windows) {
            r"C:\tmp"
        } else {
            "/tmp"
        }))
        .expect("path must be absolute");

        assert_eq!(
            pending.note_server_request(&ServerRequest::PermissionsRequestApproval {
                request_id: request_id.clone(),
                params: PermissionsRequestApprovalParams {
                    thread_id: "thread-1".to_string(),
                    turn_id: "turn-1".to_string(),
                    item_id: "perm-1".to_string(),
                    environment_id: None,
                    started_at_ms: 0,
                    cwd: cwd.into(),
                    reason: None,
                    permissions,
                },
            }),
            Some(UnsupportedAppServerRequest {
                request_id,
                message: format!(
                    "failed to localize requested filesystem paths: {localization_error}"
                ),
            })
        );
    }

    #[test]
    fn resolves_permissions_and_user_input_through_app_server_request_id() {
        let mut pending = PendingAppServerRequests::default();
        let read_path = if cfg!(windows) {
            r"C:\tmp\read-only"
        } else {
            "/tmp/read-only"
        };
        let write_path = if cfg!(windows) {
            r"C:\tmp\write"
        } else {
            "/tmp/write"
        };
        let absolute_path = |path: &str| {
            AbsolutePathBuf::try_from(PathBuf::from(path)).expect("path must be absolute")
        };

        assert_eq!(
            pending.note_server_request(&ServerRequest::PermissionsRequestApproval {
                request_id: AppServerRequestId::Integer(7),
                params: PermissionsRequestApprovalParams {
                    thread_id: "thread-1".to_string(),
                    turn_id: "turn-1".to_string(),
                    item_id: "perm-1".to_string(),
                    environment_id: None,
                    started_at_ms: 0,
                    cwd: absolute_path(if cfg!(windows) { r"C:\tmp" } else { "/tmp" }).into(),
                    reason: None,
                    permissions: serde_json::from_value(json!({
                        "network": { "enabled": null }
                    }))
                    .expect("valid permissions"),
                },
            }),
            None
        );
        assert_eq!(
            pending.note_server_request(&ServerRequest::ToolRequestUserInput {
                request_id: AppServerRequestId::Integer(8),
                params: ToolRequestUserInputParams {
                    thread_id: "thread-1".to_string(),
                    turn_id: "turn-2".to_string(),
                    item_id: "tool-1".to_string(),
                    questions: Vec::new(),
                    is_blocking: true,
                    auto_resolution_ms: None,
                },
            }),
            None
        );

        let permissions = pending
            .take_resolution(
                "thread-1",
                &Op::RequestPermissionsResponse {
                    id: "perm-1".to_string(),
                    response: codex_protocol::request_permissions::RequestPermissionsResponse {
                        permissions: RequestPermissionProfile {
                            network: Some(NetworkPermissions {
                                enabled: Some(true),
                            }),
                            file_system: Some(FileSystemPermissions::from_read_write_roots(
                                Some(vec![absolute_path(read_path)]),
                                Some(vec![absolute_path(write_path)]),
                            )),
                        },
                        scope: codex_protocol::request_permissions::PermissionGrantScope::Session,
                        strict_auto_review: false,
                    },
                },
            )
            .expect("permissions response should serialize")
            .expect("permissions request should be pending");
        assert_eq!(permissions.request_id, AppServerRequestId::Integer(7));
        assert_eq!(
            serde_json::from_value::<PermissionsRequestApprovalResponse>(permissions.result)
                .expect("permissions response should decode"),
            PermissionsRequestApprovalResponse {
                permissions: codex_app_server_protocol::GrantedPermissionProfile {
                    network: Some(AdditionalNetworkPermissions {
                        enabled: Some(true),
                    }),
                    file_system: Some(AdditionalFileSystemPermissions {
                        read: Some(vec![absolute_path(read_path).into()]),
                        write: Some(vec![absolute_path(write_path).into()]),
                        glob_scan_max_depth: None,
                        entries: Some(vec![
                            codex_app_server_protocol::FileSystemSandboxEntry {
                                path: codex_app_server_protocol::FileSystemPath::Path {
                                    path: absolute_path(read_path).into(),
                                },
                                access: codex_app_server_protocol::FileSystemAccessMode::Read,
                            },
                            codex_app_server_protocol::FileSystemSandboxEntry {
                                path: codex_app_server_protocol::FileSystemPath::Path {
                                    path: absolute_path(write_path).into(),
                                },
                                access: codex_app_server_protocol::FileSystemAccessMode::Write,
                            },
                        ]),
                    }),
                },
                scope: PermissionGrantScope::Session,
                strict_auto_review: None,
            }
        );

        let user_input = pending
            .take_resolution(
                "thread-1",
                &Op::UserInputAnswer {
                    id: "turn-2".to_string(),
                    response: ToolRequestUserInputResponse {
                        answers: std::iter::once((
                            "question".to_string(),
                            ToolRequestUserInputAnswer {
                                answers: vec!["yes".to_string()],
                            },
                        ))
                        .collect(),
                    },
                },
            )
            .expect("user input response should serialize")
            .expect("user input request should be pending");
        assert_eq!(user_input.request_id, AppServerRequestId::Integer(8));
        assert_eq!(
            serde_json::from_value::<ToolRequestUserInputResponse>(user_input.result)
                .expect("user input response should decode"),
            ToolRequestUserInputResponse {
                answers: std::iter::once((
                    "question".to_string(),
                    ToolRequestUserInputAnswer {
                        answers: vec!["yes".to_string()],
                    },
                ))
                .collect(),
            }
        );
    }

    #[test]
    fn correlates_mcp_elicitation_server_request_with_resolution() {
        let mut pending = PendingAppServerRequests::default();

        assert_eq!(
            pending.note_server_request(&ServerRequest::McpServerElicitationRequest {
                request_id: AppServerRequestId::Integer(12),
                params: McpServerElicitationRequestParams {
                    environment_id: None,
                    thread_id: "thread-1".to_string(),
                    turn_id: Some("turn-1".to_string()),
                    server_name: "example".to_string(),
                    request: McpServerElicitationRequest::Form {
                        meta: None,
                        message: "Need input".to_string(),
                        requested_schema: McpElicitationSchema {
                            schema_uri: None,
                            type_: McpElicitationObjectType::Object,
                            properties: BTreeMap::new(),
                            required: None,
                        },
                    },
                },
            }),
            None
        );

        let resolution = pending
            .take_resolution(
                "thread-1",
                &Op::ResolveElicitation {
                    server_name: "example".to_string(),
                    request_id: AppServerRequestId::Integer(12),
                    decision: McpServerElicitationAction::Accept,
                    content: Some(json!({ "answer": "yes" })),
                    meta: Some(json!({ "source": "tui" })),
                },
            )
            .expect("elicitation response should serialize")
            .expect("elicitation request should be pending");

        assert_eq!(resolution.request_id, AppServerRequestId::Integer(12));
        assert_eq!(
            resolution.result,
            json!({
                "action": "accept",
                "content": { "answer": "yes" },
                "_meta": { "source": "tui" }
            })
        );
    }

    #[test]
    fn does_not_mark_chatgpt_auth_refresh_as_unsupported() {
        let mut pending = PendingAppServerRequests::default();

        assert_eq!(
            pending.note_server_request(&ServerRequest::ChatgptAuthTokensRefresh {
                request_id: AppServerRequestId::Integer(100),
                params: codex_app_server_protocol::ChatgptAuthTokensRefreshParams {
                    reason: codex_app_server_protocol::ChatgptAuthTokensRefreshReason::Unauthorized,
                    previous_account_id: Some("workspace-1".to_string()),
                },
            }),
            None
        );
    }

    #[test]
    fn resolves_patch_approval_through_app_server_request_id() {
        let mut pending = PendingAppServerRequests::default();
        assert_eq!(
            pending.note_server_request(&ServerRequest::FileChangeRequestApproval {
                request_id: AppServerRequestId::Integer(13),
                params: FileChangeRequestApprovalParams {
                    thread_id: "thread-1".to_string(),
                    turn_id: "turn-1".to_string(),
                    item_id: "patch-1".to_string(),
                    started_at_ms: 0,
                    reason: None,
                    grant_root: None,
                },
            }),
            None
        );

        let resolution = pending
            .take_resolution(
                "thread-1",
                &Op::PatchApproval {
                    id: "patch-1".to_string(),
                    decision: FileChangeApprovalDecision::Cancel,
                },
            )
            .expect("resolution should serialize")
            .expect("request should be pending");

        assert_eq!(resolution.request_id, AppServerRequestId::Integer(13));
        assert_eq!(resolution.result, json!({ "decision": "cancel" }));
    }

    #[test]
    fn resolve_notification_returns_resolved_exec_request() {
        let mut pending = PendingAppServerRequests::default();
        let thread_id = codex_protocol::ThreadId::new().to_string();
        assert_eq!(
            pending.note_server_request(&ServerRequest::CommandExecutionRequestApproval {
                request_id: AppServerRequestId::Integer(41),
                params: CommandExecutionRequestApprovalParams {
                    kind: Default::default(),
                    thread_id: thread_id.to_ascii_uppercase(),
                    turn_id: "turn-1".to_string(),
                    item_id: "call-1".to_string(),
                    started_at_ms: 0,
                    approval_id: Some("approval-1".to_string()),
                    environment_id: None,
                    reason: None,
                    network_approval_context: None,
                    command: Some("ls".to_string()),
                    cwd: None,
                    command_actions: None,
                    additional_permissions: None,
                    proposed_execpolicy_amendment: None,
                    proposed_network_policy_amendments: None,
                    available_decisions: None,
                },
            }),
            None
        );

        assert_eq!(
            pending.resolve_notification(
                &thread_id.replace('-', ""),
                &AppServerRequestId::Integer(41)
            ),
            Some(ResolvedThreadAppServerRequest {
                thread_id: thread_id.clone(),
                request: ResolvedAppServerRequest::ExecApproval {
                    thread_id: thread_id.clone(),
                    id: "approval-1".to_string(),
                },
            })
        );
        assert_eq!(
            pending.resolve_notification(&thread_id, &AppServerRequestId::Integer(41)),
            None
        );
    }

    #[test]
    fn resolve_notification_returns_resolved_mcp_request() {
        let mut pending = PendingAppServerRequests::default();
        assert_eq!(
            pending.note_server_request(&ServerRequest::McpServerElicitationRequest {
                request_id: AppServerRequestId::Integer(12),
                params: McpServerElicitationRequestParams {
                    environment_id: None,
                    thread_id: "thread-1".to_string(),
                    turn_id: Some("turn-1".to_string()),
                    server_name: "example".to_string(),
                    request: McpServerElicitationRequest::Form {
                        meta: None,
                        message: "Need input".to_string(),
                        requested_schema: McpElicitationSchema {
                            schema_uri: None,
                            type_: McpElicitationObjectType::Object,
                            properties: BTreeMap::new(),
                            required: None,
                        },
                    },
                },
            }),
            None
        );

        assert_eq!(
            pending.resolve_notification("thread-1", &AppServerRequestId::Integer(12)),
            Some(ResolvedThreadAppServerRequest {
                thread_id: "thread-1".to_string(),
                request: ResolvedAppServerRequest::McpElicitation {
                    server_name: "example".to_string(),
                    request_id: AppServerRequestId::Integer(12),
                },
            })
        );
    }

    #[test]
    fn resolve_notification_returns_resolved_user_input_item_id() {
        let mut pending = PendingAppServerRequests::default();
        pending.note_server_request(&ServerRequest::ToolRequestUserInput {
            request_id: AppServerRequestId::Integer(8),
            params: ToolRequestUserInputParams {
                thread_id: "thread-1".to_string(),
                turn_id: "turn-1".to_string(),
                item_id: "tool-1".to_string(),
                questions: Vec::new(),
                is_blocking: true,
                auto_resolution_ms: None,
            },
        });

        assert_eq!(
            pending.resolve_notification("thread-1", &AppServerRequestId::Integer(8)),
            Some(ResolvedThreadAppServerRequest {
                thread_id: "thread-1".to_string(),
                request: ResolvedAppServerRequest::UserInput {
                    call_id: "tool-1".to_string(),
                },
            })
        );
    }

    #[test]
    fn same_turn_user_input_answers_resolve_app_server_requests_fifo() {
        let mut pending = PendingAppServerRequests::default();
        for (request_id, item_id) in [(8, "tool-1"), (9, "tool-2")] {
            pending.note_server_request(&ServerRequest::ToolRequestUserInput {
                request_id: AppServerRequestId::Integer(request_id),
                params: ToolRequestUserInputParams {
                    thread_id: "thread-1".to_string(),
                    turn_id: "turn-1".to_string(),
                    item_id: item_id.to_string(),
                    questions: Vec::new(),
                    is_blocking: true,
                    auto_resolution_ms: None,
                },
            });
        }

        let response = ToolRequestUserInputResponse {
            answers: HashMap::new(),
        };
        let first_response = pending
            .take_resolution(
                "thread-1",
                &Op::UserInputAnswer {
                    id: "turn-1".to_string(),
                    response: response.clone(),
                },
            )
            .expect("user input response should serialize")
            .expect("first user input request should be pending");
        let second_response = pending
            .take_resolution(
                "thread-1",
                &Op::UserInputAnswer {
                    id: "turn-1".to_string(),
                    response,
                },
            )
            .expect("user input response should serialize")
            .expect("second user input request should be pending");

        assert_eq!(first_response.request_id, AppServerRequestId::Integer(8));
        assert_eq!(second_response.request_id, AppServerRequestId::Integer(9));
    }
}

#[cfg(test)]
#[path = "retained_reply_tests.rs"]
mod retained_reply_tests;
