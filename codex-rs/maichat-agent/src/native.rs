//! Private native transport for the MaiChat Codex adapter. JSON here represents
//! original Codex types; the shared UI protocol must not depend on this schema.
//! All backend work runs on owned threads, never a process stdio/server loop.

use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::c_void;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use codex_core::StartThreadOptions;
use codex_exec_server::EnvironmentManager;
use codex_exec_server::ExecServerRuntimeOptions;
use codex_extension_api::ExtensionRegistryBuilder;
use codex_protocol::turn_input::{TurnInput, TurnInputRequest, TurnInputSubmission};
use codex_protocol::user_input::UserInput;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::mpsc;

use crate::MaichatAgentCommands;
use crate::MaichatEngine;
use crate::approvals::Approvals;
use crate::host_model::MaichatModel;
use crate::live::LiveProjection;
pub use crate::native_credentials::{CredentialCallback, RoutedCredentialCallback};
use crate::native_credentials::{CredentialCallbackKind, NativeCredentials, Provider};
use crate::questions::Questions;

pub const OK: i32 = 0;
pub const INVALID: i32 = 1;
pub const BUSY: i32 = 2;
pub const PANIC: i32 = 3;
pub const UNSUPPORTED: i32 = 4;
const MAX_COMMAND: usize = 64 * 1024;
const MAX_EVENT: usize = 8 * 1024 * 1024;
const MAX_TOOL_RESULT: usize = 512 * 1024;
const STACK_BYTES: usize = 8 * 1024 * 1024;

pub type EventCallback = unsafe extern "C" fn(*const u8, usize, *mut c_void);
thread_local! { static IN_CALLBACK: Cell<bool> = const { Cell::new(false) }; }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    #[serde(default)]
    completed_agent_messages_only: bool,
    storage_directory: PathBuf,
    workspace: PathBuf,
    helper_executable: Option<PathBuf>,
    account_generation: u64,
    model: MaichatModel,
    #[serde(default)]
    host_tools: Vec<crate::host_tools::Definition>,
    #[serde(default)]
    credential_binding: String,
    #[serde(default)]
    model_routes: Vec<ModelRoute>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelRoute {
    credential_binding: String,
    model: MaichatModel,
}

#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Start {
        request_id: String,
        model_route: Option<String>,
        workspace: Option<PathBuf>,
    },
    ManageSession {
        request_id: String,
        thread_id: String,
        action: String,
        value: Option<String>,
    },
    Send {
        request_id: String,
        thread_id: String,
        text: String,
        #[serde(default)]
        images: Vec<PathBuf>,
        #[serde(default)]
        idle_only: bool,
        expected_turn_id: Option<String>,
    },
    SyncHistory {
        request_id: String,
        thread_id: String,
        cursor: Option<String>,
        limit: usize,
    },
    Interrupt {
        request_id: String,
        thread_id: String,
        expected_turn_id: Option<String>,
    },
    Close {
        request_id: String,
        thread_id: String,
    },
    History {
        request_id: String,
        thread_id: String,
        cursor: Option<String>,
        limit: usize,
    },
    PermissionPolicy {
        request_id: String,
        thread_id: String,
    },
    SelectPermissionPolicy {
        request_id: String,
        thread_id: String,
        policy: crate::policy::Policy,
    },
    ModelConfiguration {
        request_id: String,
        thread_id: String,
    },
    SelectModel {
        request_id: String,
        thread_id: String,
        model_route: String,
        effort: Option<String>,
    },
    SessionControl {
        request_id: String,
        thread_id: String,
        #[serde(default)]
        argument: String,
        action: String,
    },
    ToolField {
        request_id: String,
        thread_id: String,
        turn_id: String,
        item_id: String,
        field: crate::tools::ToolField,
        #[serde(default)]
        sync_read: bool,
        cursor: Option<String>,
        max_bytes: usize,
    },
    AnswerQuestion {
        request_id: String,
        thread_id: String,
        question_id: String,
        answers: Vec<Vec<String>>,
    },
    DecideApproval {
        request_id: String,
        thread_id: String,
        approval_id: String,
        choice_key: String,
    },
    PendingApprovals {
        request_id: String,
        thread_id: String,
    },
    PendingQuestions {
        request_id: String,
        thread_id: String,
    },
    LiveSnapshot {
        request_id: String,
        thread_id: String,
    },
    Catalog {
        request_id: String,
        cursor: Option<String>,
    },
    Resume {
        request_id: String,
        thread_id: String,
        model_route: Option<String>,
    },
    CompleteHostTool {
        request_id: String,
        thread_id: String,
        tool_id: String,
        output: String,
        success: bool,
    },
    Shutdown,
}

struct Instance {
    sender: mpsc::Sender<Command>,
    closing: AtomicBool,
    finished: Mutex<bool>,
    wake: Condvar,
    worker: Mutex<Option<JoinHandle<()>>>,
}
static INSTANCES: OnceLock<Mutex<HashMap<u64, Arc<Instance>>>> = OnceLock::new();
static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);

fn instances() -> &'static Mutex<HashMap<u64, Arc<Instance>>> {
    INSTANCES.get_or_init(|| Mutex::new(HashMap::new()))
}

struct Callback {
    completed_agent_messages_only: bool,
    function: EventCallback,
    context: usize,
    order: Mutex<(u64, bool)>,
}

#[derive(Serialize)]
struct Envelope<'a, T: Serialize> {
    kind: &'a str,
    request_id: &'a str,
    thread_id: &'a str,
    sequence: u64,
    payload: T,
}

struct BoundedBytes(Vec<u8>);
impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.0.len().saturating_add(bytes.len()) > MAX_EVENT {
            return Err(std::io::Error::other(
                "native event exceeds delivery budget",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Callback {
    fn send<T: Serialize>(&self, kind: &str, request: &str, thread: &str, payload: T) {
        let Ok(mut sequence) = self.order.lock() else {
            return;
        };
        if !sequence.1 {
            return;
        }
        let Some(next) = sequence.0.checked_add(1) else {
            return;
        };
        sequence.0 = next;
        let mut data = BoundedBytes(Vec::new());
        let event = Envelope {
            kind,
            request_id: request,
            thread_id: thread,
            sequence: next,
            payload,
        };
        if serde_json::to_writer(&mut data, &event).is_err() {
            data.0.clear();
            let failed = Envelope {
                kind: "error",
                request_id: request,
                thread_id: thread,
                sequence: next,
                payload: "native_event_too_large_resync_required",
            };
            if serde_json::to_writer(&mut data, &failed).is_err() {
                return;
            }
        }
        IN_CALLBACK.with(|inside| {
            inside.set(true);
            // The native host guarantees callback/context lifetime through successful destroy.
            unsafe {
                (self.function)(data.0.as_ptr(), data.0.len(), self.context as *mut c_void);
            }
            inside.set(false);
        });
    }
}

struct Session {
    commands: MaichatAgentCommands,
    pump: JoinHandleGuard,
    questions: Arc<Questions>,
    approvals: Arc<Approvals>,
    live: Arc<tokio::sync::Mutex<LiveProjection>>,
    model_route: String,
    host_tools: Arc<crate::host_tools::HostTools>,
}
struct JoinHandleGuard(tokio::task::JoinHandle<()>);
impl Drop for JoinHandleGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Only the private UI adapter is filtered. The ordinary Rust Core event
// endpoint remains unchanged. Do not copy raw model/reasoning/hook streams or
// command output deltas into every GUI queue when the renderer cannot use them.
fn display_event(event: &codex_protocol::protocol::EventMsg) -> bool {
    use codex_protocol::items::TurnItem;
    use codex_protocol::protocol::EventMsg;
    let public_item = |item: &TurnItem| {
        matches!(
            item,
            TurnItem::UserMessage(_)
                | TurnItem::AgentMessage(_)
                | TurnItem::CommandExecution(_)
                | TurnItem::McpToolCall(_)
                | TurnItem::DynamicToolCall(_)
        )
    };
    match event {
        EventMsg::ItemStarted(event) => public_item(&event.item),
        EventMsg::ItemCompleted(event) => public_item(&event.item),
        EventMsg::Error(_)
        | EventMsg::Warning(_)
        | EventMsg::GuardianWarning(_)
        | EventMsg::AuthRecoveryStarted(_)
        | EventMsg::AuthRecoveryCompleted(_)
        | EventMsg::TurnStarted(_)
        | EventMsg::TurnComplete(_)
        | EventMsg::TurnAborted(_)
        | EventMsg::AgentMessageContentDelta(_)
        | EventMsg::AgentMessage(_)
        | EventMsg::UserMessage(_)
        | EventMsg::TokenCount(_)
        | EventMsg::ExecCommandBegin(_)
        | EventMsg::ExecCommandEnd(_)
        | EventMsg::ExecApprovalRequest(_)
        | EventMsg::ApplyPatchApprovalRequest(_)
        | EventMsg::RequestPermissions(_)
        | EventMsg::RequestUserInput(_)
        | EventMsg::ElicitationRequest(_)
        | EventMsg::ElicitationAbandoned(_)
        | EventMsg::McpStartupUpdate(_)
        | EventMsg::McpStartupComplete(_)
        | EventMsg::McpToolCallBegin(_)
        | EventMsg::McpToolCallEnd(_)
        | EventMsg::PatchApplyBegin(_)
        | EventMsg::PatchApplyUpdated(_)
        | EventMsg::PatchApplyEnd(_)
        | EventMsg::ThreadSettingsApplied(_)
        | EventMsg::ThreadQueueChanged(_)
        | EventMsg::ShutdownComplete => true,
        _ => false,
    }
}

fn install_session(
    agent: crate::MaichatAgent,
    request_id: &str,
    callback: &Arc<Callback>,
    sessions: &mut HashMap<String, Session>,
    history_ready: bool,
    model_route: String,
    definitions: Arc<Vec<crate::host_tools::Definition>>,
) {
    let (commands, mut events) = agent.into_parts();
    let thread_id = commands.thread_id().to_string();
    callback.send(
        "session_started",
        request_id,
        &thread_id,
        commands.configured(),
    );
    let sink = Arc::clone(&callback);
    let owner = thread_id.clone();
    let questions = Arc::new(Questions::default());
    let pending = Arc::clone(&questions);
    let live = Arc::new(tokio::sync::Mutex::new(LiveProjection::new(
        commands.thread_id(),
        history_ready,
    )));
    let projection = Arc::clone(&live);
    let prompt_commands = commands.clone();
    let approvals = Arc::new(Approvals::default());
    let pending_approvals = Arc::clone(&approvals);
    let host_tools = Arc::new(crate::host_tools::HostTools::default());
    let host_calls = Arc::clone(&host_tools);
    let pump = tokio::spawn(async move {
        let mut watchers: Vec<JoinHandleGuard> = Vec::new();
        while let Ok(event) = events.next_event().await {
            watchers.retain(|watcher| !watcher.0.is_finished());
            if let codex_protocol::protocol::EventMsg::RequestUserInput(ref request) = event.msg {
                match pending.bind(&prompt_commands, request).await {
                    Ok(Some((question, closed))) => {
                        sink.send("question", "", &owner, &question);
                        let registry = Arc::clone(&pending);
                        let target = Arc::clone(&sink);
                        let thread = owner.clone();
                        watchers.push(JoinHandleGuard(tokio::spawn(async move {
                            closed.await;
                            registry
                                .remove_closed_and_publish(&question.id, || {
                                    target.send("question_closed", "", &thread, &question.id);
                                })
                                .await;
                        })));
                    }
                    Ok(None) => (),
                    Err(_) => sink.send("error", "", &owner, "question_binding_failed"),
                }
            }
            let approval = match &event.msg {
                codex_protocol::protocol::EventMsg::ExecApprovalRequest(request) => {
                    pending_approvals.bind_exec(&prompt_commands, request).await
                }
                codex_protocol::protocol::EventMsg::ApplyPatchApprovalRequest(request) => {
                    pending_approvals
                        .bind_patch(&prompt_commands, request)
                        .await
                }
                codex_protocol::protocol::EventMsg::RequestPermissions(request) => {
                    pending_approvals
                        .bind_permissions(&prompt_commands, request)
                        .await
                }
                _ => Ok(None),
            };
            match approval {
                Ok(Some((approval, closed))) => {
                    sink.send("approval", "", &owner, &approval);
                    let registry = Arc::clone(&pending_approvals);
                    let target = Arc::clone(&sink);
                    let thread = owner.clone();
                    watchers.push(JoinHandleGuard(tokio::spawn(async move {
                        closed.await;
                        registry
                            .remove_closed_and_publish(&approval.id, || {
                                target.send("approval_closed", "", &thread, &approval.id)
                            })
                            .await;
                    })));
                }
                Ok(None) => (),
                Err(_) => sink.send("error", "", &owner, "approval_binding_failed"),
            }
            // Desktop IM-style delivery keeps activity and tools live. One
            // ItemCompleted contains the complete assistant text for each
            // commentary or final message. Skip partials before serialization
            // and before the replay snapshot, including on a view switch.
            if sink.completed_agent_messages_only {
                use codex_protocol::items::TurnItem;
                use codex_protocol::protocol::EventMsg;
                match &event.msg {
                    EventMsg::AgentMessageContentDelta(_) | EventMsg::AgentMessage(_) => continue,
                    EventMsg::ItemStarted(started)
                        if matches!(&started.item, TurnItem::AgentMessage(_)) =>
                    {
                        continue;
                    }
                    _ => {}
                }
            }
            let mut display = projection.lock().await;
            display.observe(&event.msg);
            if display_event(&event.msg) {
                // Give local images the same display-only key on live delivery,
                // reattachment and history reads. Keep the original event and
                // receipt identity intact for Core and the executing turn.
                use codex_protocol::items::TurnItem;
                use codex_protocol::protocol::EventMsg;
                let item = match &event.msg {
                    EventMsg::ItemStarted(e) => Some(&e.item),
                    EventMsg::ItemCompleted(e) => Some(&e.item),
                    _ => None,
                };
                if let Some(TurnItem::UserMessage(user)) = item
                    && user
                        .content
                        .iter()
                        .any(|part| matches!(part, UserInput::LocalImage { .. }))
                    && let Ok(mut projected) = serde_json::to_value(&event)
                {
                    if let Some(content) = projected["msg"]["item"]["content"].as_array_mut() {
                        for (value, input) in content.iter_mut().zip(&user.content) {
                            if let UserInput::LocalImage { path, .. } = input {
                                *value = crate::history::desktop_image(path).unwrap_or_default();
                            }
                        }
                    }
                    sink.send("core_event", "", &owner, projected);
                } else {
                    sink.send("core_event", "", &owner, &event);
                }
            }
            drop(display);
            // Only the live event pump can publish a host request. Snapshots
            // and history reads never recreate a grant or an executable call.
            for id in host_calls.retire(&event.msg).await {
                close_host_call(&sink, &owner, &id);
            }
            if let codex_protocol::protocol::EventMsg::ItemStarted(ref started) = event.msg
                && let codex_protocol::items::TurnItem::DynamicToolCall(ref item) = started.item
                && let Some(request) = host_calls
                    .bind(&prompt_commands, &started.turn_id, item, &definitions)
                    .await
            {
                if !request.requires_approval {
                    sink.send("host_tool_request", "", &owner, request);
                } else {
                    publish_host_approval(&sink, "", &owner, &request);
                }
            }
        }
    });
    sessions.insert(
        thread_id,
        Session {
            model_route,
            host_tools,
            commands,
            pump: JoinHandleGuard(pump),
            questions,
            approvals,
            live,
        },
    );
}

fn close_host_call(callback: &Callback, thread: &str, id: &str) {
    callback.send("approval_closed", "", thread, id);
    callback.send("host_tool_closed", "", thread, id);
}

async fn cancel_host_calls(callback: &Callback, session: &Session) {
    let thread = session.commands.thread_id().to_string();
    for id in session.host_tools.cancel_all(&session.commands).await {
        close_host_call(callback, &thread, &id);
    }
}

fn publish_host_approval(
    callback: &Callback,
    request: &str,
    thread: &str,
    tool: &crate::host_tools::Request,
) {
    callback.send(
        "approval",
        request,
        thread,
        serde_json::json!({
            "id": tool.id, "call_id": tool.call_id, "turn_id": tool.turn_id,
            "title": "Tool approval", "summary": format!("{}\n{}", tool.tool, tool.arguments),
            "choices": [ {"key":"allow","title":"Allow once","kind":"approve"},
                         {"key":"deny","title":"Deny","kind":"reject"} ]
        }),
    );
}

struct PreparedRoute {
    config: codex_core::config::Config,
    credential_binding: String,
    model: MaichatModel,
}

async fn publish_policy(session: &Session, request: &str, thread: &str, callback: &Callback) {
    let policy = session.commands.policy().await;
    callback.send(
        "permission_policy",
        request,
        thread,
        serde_json::json!({"policy":policy}),
    );
}

async fn publish_model_configuration(
    session: &Session,
    request: &str,
    thread: &str,
    callback: &Callback,
    routes: &HashMap<String, PreparedRoute>,
) {
    let (model, effort) = session.commands.model_selection().await;
    let Some(current) = routes.get(&model) else {
        callback.send("error", request, thread, "unknown_model_route");
        return;
    };
    let mut choices = routes.values().filter(|route| route.credential_binding == current.credential_binding
        && route.model.base_url == current.model.base_url && route.model.wire_api == current.model.wire_api)
        .map(|route| {
            let efforts = route.config.model_catalog.as_ref().into_iter().flat_map(|catalog| &catalog.models)
                .find(|model| model.slug == route.model.id).map(|model| model.supported_reasoning_levels.iter()
                    .map(|level| level.effort.clone()).collect::<Vec<_>>()).unwrap_or_default();
            serde_json::json!({"id":route.model.id, "efforts":efforts,
                "context_window":route.model.context_window, "supports_images":route.model.supports_images})
        }).collect::<Vec<_>>();
    choices.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    callback.send(
        "model_configuration",
        request,
        thread,
        serde_json::json!({"model":model,"effort":effort,"choices":choices}),
    );
}

async fn run(
    options: Options,
    mut receiver: mpsc::Receiver<Command>,
    instance: Arc<Instance>,
    callback: Arc<Callback>,
    credentials: Arc<NativeCredentials>,
) -> anyhow::Result<()> {
    let mut config = options
        .model
        .config_builder(
            options.storage_directory.clone(),
            options.workspace.clone(),
            options.helper_executable.clone(),
        )
        .build()
        .await?;
    options.model.apply_model_settings(&mut config);
    let default_route = options.model.id.clone();
    let mut routes = HashMap::new();
    routes.insert(
        default_route.clone(),
        PreparedRoute {
            config: config.clone(),
            credential_binding: options.credential_binding.clone(),
            model: options.model.clone(),
        },
    );
    for route in &options.model_routes {
        let mut configured = route
            .model
            .config_builder(
                options.storage_directory.clone(),
                options.workspace.clone(),
                options.helper_executable.clone(),
            )
            .build()
            .await?;
        route.model.apply_model_settings(&mut configured);
        routes.insert(
            route.model.id.clone(),
            PreparedRoute {
                config: configured,
                credential_binding: route.credential_binding.clone(),
                model: route.model.clone(),
            },
        );
    }
    let catalogs = routes
        .values()
        .map(|route| {
            (
                route.credential_binding.clone(),
                route.model.base_url.clone(),
                route
                    .config
                    .model_catalog
                    .as_ref()
                    .expect("host catalog installed")
                    .models[0]
                    .clone(),
            )
        })
        .collect::<Vec<_>>();
    for route in routes.values_mut() {
        route.config.model_catalog = Some(codex_protocol::openai_models::ModelsResponse {
            models: catalogs
                .iter()
                .filter(|(binding, url, _)| {
                    binding == &route.credential_binding && url == &route.model.base_url
                })
                .map(|(_, _, model)| model.clone())
                .collect(),
        });
        route.config.model_context_window = None;
    }
    let runtime_paths = if config.codex_self_exe.is_some() {
        Some(ExecServerRuntimeOptions::from_optional_paths(
            config.codex_self_exe.clone(),
            config.codex_linux_sandbox_exe.clone(),
        )?)
    } else {
        None
    };
    let environments = Arc::new(
        EnvironmentManager::from_codex_home(
            config.codex_home.clone(),
            runtime_paths,
            config.http_client_factory(),
        )
        .await?,
    );
    let mut extensions = ExtensionRegistryBuilder::new();
    extensions.prompt_contributor(Arc::new(crate::host_model::CreatorSurface));
    let engine = MaichatEngine::from_config(
        &config,
        environments,
        Arc::new(extensions.build()),
        Arc::new(Provider(
            Arc::clone(&credentials),
            options.credential_binding.clone(),
        )),
    )
    .await?;
    let definitions = Arc::new(options.host_tools);
    let mut sessions = HashMap::<String, Session>::new();
    callback.send("ready", "", "", ());
    while let Some(command) = receiver.recv().await {
        if instance.closing.load(Ordering::Acquire) || matches!(command, Command::Shutdown) {
            for session in sessions.values() {
                cancel_host_calls(&callback, session).await;
            }
            if engine.shutdown_all(Duration::from_secs(5)).await {
                for session in sessions.values() {
                    session.pump.0.abort();
                }
                for (_, mut session) in sessions.drain() {
                    let _ = (&mut session.pump.0).await;
                }
                callback.send("shutdown_complete", "", "", ());
                return Ok(());
            }
            callback.send("error", "", "", "shutdown_incomplete_retry_destroy");
            continue;
        }
        match command {
            Command::Start {
                request_id,
                model_route,
                workspace,
            } => {
                let selected = model_route.as_deref().unwrap_or(&default_route);
                let Some(route) = routes.get(selected) else {
                    callback.send("error", &request_id, "", "unknown_model_route");
                    continue;
                };
                let mut config = route.config.clone();
                if let Some(path) = workspace {
                    let Ok(cwd) = crate::workspace::directory(&path) else {
                        callback.send("error", &request_id, "", "invalid_workspace");
                        continue;
                    };
                    config.workspace_roots = vec![cwd.clone()];
                    config.cwd = cwd;
                }
                let mut start = StartThreadOptions::new(config);
                start.history_mode = Some(codex_protocol::protocol::ThreadHistoryMode::Paginated);
                start.dynamic_tools = crate::host_tools::specs(&definitions);
                let result = if credentials.is_routed() {
                    engine
                        .start_with_credentials(
                            start,
                            Arc::new(Provider(
                                Arc::clone(&credentials),
                                route.credential_binding.clone(),
                            )),
                        )
                        .await
                } else {
                    engine.start(start).await
                };
                match result {
                    Ok(agent) => install_session(
                        agent,
                        &request_id,
                        &callback,
                        &mut sessions,
                        false,
                        selected.to_owned(),
                        Arc::clone(&definitions),
                    ),
                    _ => callback.send("error", &request_id, "", "session_start_failed"),
                }
            }
            Command::ManageSession {
                request_id,
                thread_id,
                action,
                value,
            } => {
                let Some(session) = sessions.get(&thread_id) else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                    continue;
                };
                let commands = session.commands.clone();
                if action == "clear" {
                    // Keep the logical root, settings and workspace. Never translate
                    // a clear into thread deletion, even on an unsupported store.
                    use codex_thread_store::{ListTurnsParams, RevertThreadParams, SortDirection, StoredTurnItemsView};
                    let id = commands.thread_id();
                    if commands.thread.has_active_turn().await
                        || commands.thread.configured_snapshot().await.parent_thread_id.is_some()
                    {
                        callback.send("error", &request_id, &thread_id, "thread_busy");
                        continue;
                    }
                    if commands.thread.flush_rollout().await.is_err() {
                        callback.send("error", &request_id, &thread_id, "clear_failed");
                        continue;
                    }
                    let store = engine.manager.thread_store();
                    let Ok(page) = store.list_turns(ListTurnsParams {
                        thread_id: id,
                        include_archived: false,
                        cursor: None,
                        page_size: 1,
                        sort_direction: SortDirection::Asc,
                        items_view: StoredTurnItemsView::NotLoaded,
                    }).await else {
                        callback.send("error", &request_id, &thread_id, "clear_failed");
                        continue;
                    };
                    let Some(first) = page.turns.into_iter().next() else {
                        callback.send("session_cleared", &request_id, &thread_id, ());
                        continue;
                    };
                    // The command queue serializes admission. Revert requires an
                    // unloaded writer and atomically swaps the store's rollout.
                    if commands.thread.has_active_turn().await || commands.shutdown().await.is_err() {
                        callback.send("error", &request_id, &thread_id, "thread_busy");
                        continue;
                    }
                    if let Some(mut retired) = sessions.remove(&thread_id) {
                        retired.pump.0.abort();
                        let _ = (&mut retired.pump.0).await;
                    }
                    drop(commands);
                    let result = store.revert_thread(RevertThreadParams {
                        thread_id: id,
                        before_turn_id: first.turn_id,
                        multi_agent_version: None,
                    }).await;
                    if result.is_ok() {
                        callback.send("session_cleared", &request_id, &thread_id, ());
                    } else {
                        callback.send("error", &request_id, &thread_id, "clear_failed_after_close");
                    }
                    continue;
                }
                if action == "delete" {
                    // Release the only writer before asking Core to check references
                    // and delete this thread. Never remove workspace files.
                    if commands.thread.has_active_turn().await || commands.shutdown().await.is_err()
                    {
                        callback.send("error", &request_id, &thread_id, "thread_busy");
                        continue;
                    }
                    if let Some(mut retired) = sessions.remove(&thread_id) {
                        retired.pump.0.abort();
                        let _ = (&mut retired.pump.0).await;
                    }
                    let id = commands.thread_id();
                    drop(commands);
                    match engine
                        .manager
                        .thread_store()
                        .delete_thread(codex_thread_store::DeleteThreadParams { thread_id: id })
                        .await
                    {
                        Ok(())
                        | Err(codex_thread_store::ThreadStoreError::ThreadNotFound { .. }) => {
                            callback.send("session_deleted", &request_id, &thread_id, ())
                        }
                        Err(_) => callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "delete_failed_after_close",
                        ),
                    }
                    continue;
                }
                match commands.manage_session(&action, value.as_deref()).await {
                    Ok(cwd) => callback.send(
                        "session_settings",
                        &request_id,
                        &thread_id,
                        serde_json::json!({"workspace":cwd}),
                    ),
                    Err(_) => callback.send(
                        "error",
                        &request_id,
                        &thread_id,
                        "session_settings_rejected",
                    ),
                }
            }
            Command::Send {
                request_id,
                thread_id,
                text,
                images,
                idle_only,
                expected_turn_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    if idle_only && session.commands.thread.has_active_turn().await {
                        callback.send("error", &request_id, &thread_id, "thread_busy");
                        continue;
                    }
                    let mut content = vec![UserInput::Text {
                        text,
                        text_elements: Vec::new(),
                    }];
                    if !images.is_empty() {
                        let current = session.commands.thread.configured_snapshot().await;
                        if images.len() > 10
                            || images.iter().any(|path| {
                                !crate::workspace::owned_image(current.cwd().as_path(), path)
                            })
                        {
                            callback.send("error", &request_id, &thread_id, "invalid_image");
                            continue;
                        }
                        content.extend(
                            images
                                .into_iter()
                                .map(|path| UserInput::LocalImage { path, detail: None }),
                        );
                    }
                    let request = TurnInputRequest::new(TurnInput::UserInput {
                        content,
                        client_id: Some(request_id.clone()),
                    });
                    if let Some(expected) = expected_turn_id {
                        // An obsolete mobile steer must never start a fresh turn.
                        match session.commands.thread.steer_turn(request, expected).await {
                            Ok(codex_protocol::turn_input::SteerSubmission::Steered {
                                turn_id,
                            }) => {
                                callback.send("input_steered", &request_id, &thread_id, [turn_id])
                            }
                            _ => callback.send(
                                "error",
                                &request_id,
                                &thread_id,
                                "input_not_submitted",
                            ),
                        }
                        continue;
                    }
                    match session.commands.send(request).await {
                        Ok(TurnInputSubmission::Started {
                            turn_id,
                            root_turn_id,
                        }) => callback.send(
                            "input_started",
                            &request_id,
                            &thread_id,
                            [turn_id, root_turn_id],
                        ),
                        Ok(TurnInputSubmission::Steered {
                            turn_id,
                            root_turn_id,
                        }) => callback.send(
                            "input_steered",
                            &request_id,
                            &thread_id,
                            [turn_id, root_turn_id],
                        ),
                        Ok(TurnInputSubmission::Accepted) => {
                            callback.send("input_accepted", &request_id, &thread_id, ())
                        }
                        _ => callback.send("error", &request_id, &thread_id, "input_not_submitted"),
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::SyncHistory {
                request_id,
                thread_id,
                cursor,
                limit,
            } => match engine.sync_history(&thread_id, cursor, limit).await {
                Ok(page) => callback.send("history_page", &request_id, &thread_id, page),
                Err(_) => callback.send("error", &request_id, &thread_id, "history_read_failed"),
            },
            Command::Interrupt {
                request_id,
                thread_id,
                expected_turn_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    // Revalidate in the serialized native command loop before
                    // cancelling host calls, including on a late remote Stop.
                    if let Some(turn) = expected_turn_id {
                        if session
                            .commands
                            .thread
                            .active_turn_root(&turn)
                            .await
                            .is_none()
                        {
                            callback.send("error", &request_id, &thread_id, "interrupt_rejected");
                            continue;
                        }
                    }
                    cancel_host_calls(&callback, session).await;
                    match session.commands.interrupt().await {
                        Ok(id) => callback.send("accepted", &request_id, &thread_id, id),
                        Err(_) => {
                            callback.send("error", &request_id, &thread_id, "interrupt_rejected")
                        }
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::History {
                request_id,
                thread_id,
                cursor,
                limit,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    match session.commands.history_page(cursor, limit).await {
                        Ok(page) => callback.send("history_page", &request_id, &thread_id, page),
                        Err(_) => {
                            callback.send("error", &request_id, &thread_id, "history_read_failed")
                        }
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::PermissionPolicy {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    publish_policy(session, &request_id, &thread_id, &callback).await;
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::SelectPermissionPolicy {
                request_id,
                thread_id,
                policy,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    if session.commands.select_policy(policy).await.is_err() {
                        callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "permission_policy_rejected",
                        );
                        // A managed configuration can differ from both the request
                        // and the previous observation. Always re-read on failure.
                        publish_policy(session, "", &thread_id, &callback).await;
                    } else {
                        publish_policy(session, &request_id, &thread_id, &callback).await;
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::ModelConfiguration {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    publish_model_configuration(
                        session,
                        &request_id,
                        &thread_id,
                        &callback,
                        &routes,
                    )
                    .await;
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::SelectModel {
                request_id,
                thread_id,
                model_route,
                effort,
            } => {
                if let Some(session) = sessions.get_mut(&thread_id) {
                    let Some(current) = routes.get(&session.model_route) else {
                        callback.send("error", &request_id, &thread_id, "unknown_model_route");
                        continue;
                    };
                    let Some(target) = routes.get(&model_route) else {
                        callback.send("error", &request_id, &thread_id, "unknown_model_route");
                        continue;
                    };
                    if current.credential_binding != target.credential_binding
                        || current.model.base_url != target.model.base_url
                    {
                        callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "new_conversation_required_for_provider_change",
                        );
                        continue;
                    }
                    let selected = match effort {
                        None => target.model.reasoning_effort.clone(),
                        Some(value) if value.is_empty() => None,
                        Some(value) => {
                            let offered = target
                                .model
                                .reasoning_efforts
                                .iter()
                                .find(|effort| effort.as_str() == value);
                            let Some(offered) = offered else {
                                callback.send(
                                    "error",
                                    &request_id,
                                    &thread_id,
                                    "unsupported_reasoning_effort",
                                );
                                continue;
                            };
                            Some(offered.clone())
                        }
                    };
                    if session
                        .commands
                        .select_model(model_route.clone(), selected)
                        .await
                        .is_err()
                    {
                        callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "model_configuration_rejected",
                        );
                        continue;
                    }
                    // The original queue acknowledgement precedes this display observation.
                    let (actual, _) = session.commands.model_selection().await;
                    session.model_route = actual;
                    publish_model_configuration(
                        session,
                        &request_id,
                        &thread_id,
                        &callback,
                        &routes,
                    )
                    .await;
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::SessionControl {
                request_id,
                thread_id,
                argument,
                action,
            } => {
                use codex_protocol::config_types::ModeKind;
                use codex_protocol::protocol::{Op, ThreadSettingsOverrides};
                let Some(session) = sessions.get(&thread_id) else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                    continue;
                };
                let thread = &session.commands.thread;
                let busy = thread.has_active_turn().await;
                if action == "goal" {
                    match crate::goals::control(thread, session.commands.thread_id(), &argument).await {
                        Ok(value) => callback.send("session_control", &request_id, &thread_id, value),
                        Err(_) => callback.send("error", &request_id, &thread_id, "goal_unavailable"),
                    }
                    continue;
                }
                if busy && action != "status" {
                    callback.send("error", &request_id, &thread_id, "thread_busy");
                    continue;
                }
                // Use Core's own collaboration preset and preserve the selected
                // model and effort. A mode change never grants permissions.
                match action.as_str() {
                    "plan" | "build" => {
                        let mode = if action == "plan" { ModeKind::Plan } else { ModeKind::Default };
                        let Some(mut mask) = engine.manager.list_collaboration_modes().into_iter()
                            .find(|entry| entry.mode == Some(mode)) else {
                            callback.send("error", &request_id, &thread_id, "mode_unavailable");
                            continue;
                        };
                        mask.model = None;
                        mask.reasoning_effort = None;
                        let current = thread.configured_snapshot().await;
                        let settings = ThreadSettingsOverrides {
                            collaboration_mode: Some(current.collaboration_mode.apply_mask(&mask)),
                            ..Default::default()
                        };
                        if thread.update_thread_settings(settings).await.is_err()
                            || thread.configured_snapshot().await.collaboration_mode.mode != mode {
                            callback.send("error", &request_id, &thread_id, "mode_rejected");
                            continue;
                        }
                    }
                    "compact" => {
                        if thread.submit(Op::Compact).await.is_err() {
                            callback.send("error", &request_id, &thread_id, "compact_rejected");
                            continue;
                        }
                    }
                    "status" => {}
                    _ => {
                        callback.send("error", &request_id, &thread_id, "unknown_control");
                        continue;
                    }
                }
                let current = thread.configured_snapshot().await;
                callback.send("session_control", &request_id, &thread_id, serde_json::json!({
                    "mode": current.collaboration_mode.mode,
                    "model": current.model,
                    "effort": current.reasoning_effort,
                    "workspace": current.cwd(),
                    "busy": busy,
                    "policy": session.commands.policy().await,
                }));
            }
            Command::ToolField {
                request_id,
                thread_id,
                turn_id,
                item_id,
                field,
                cursor,
                max_bytes,
                sync_read,
            } => {
                let page = if sync_read {
                    engine
                        .sync_tool_field(&thread_id, turn_id, item_id, field, cursor, max_bytes)
                        .await
                } else if let Some(session) = sessions.get(&thread_id) {
                    session
                        .commands
                        .tool_field(turn_id, item_id, field, cursor, max_bytes)
                        .await
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                    continue;
                };
                match page {
                    Ok(page) => callback.send("tool_page", &request_id, &thread_id, page),
                    Err(_) => callback.send("error", &request_id, &thread_id, "tool_read_failed"),
                }
            }
            Command::AnswerQuestion {
                request_id,
                thread_id,
                question_id,
                answers,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    match session.questions.answer(&question_id, answers).await {
                        Ok(()) => callback.send("accepted", &request_id, &thread_id, ()),
                        Err(_) => callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "question_no_longer_live_or_invalid",
                        ),
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::DecideApproval {
                request_id,
                thread_id,
                approval_id,
                choice_key,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    if approval_id.starts_with("host-tool-") {
                        match session.host_tools.decide(&session.commands, &approval_id, &choice_key).await {
                            Ok(request) => {
                                callback.send("approval_closed", "", &thread_id, &approval_id);
                                if let Some(request) = request {
                                    callback.send("host_tool_request", "", &thread_id, request);
                                }
                                callback.send("approval_queued", &request_id, &thread_id, ());
                            }
                            Err(_) => callback.send(
                                "error",
                                &request_id,
                                &thread_id,
                                "approval_not_admitted",
                            ),
                        }
                        continue;
                    }
                    match session.approvals.decide(&approval_id, &choice_key).await {
                        Ok(()) => callback.send("approval_queued", &request_id, &thread_id, ()),
                        Err(_) => {
                            callback.send("error", &request_id, &thread_id, "approval_not_admitted")
                        }
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::PendingApprovals {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    session
                        .approvals
                        .publish_snapshot(|approval| {
                            callback.send("approval", &request_id, &thread_id, approval)
                        })
                        .await;
                    session
                        .host_tools
                        .publish_pending(|tool| {
                            publish_host_approval(&callback, &request_id, &thread_id, tool)
                        })
                        .await;
                    callback.send("pending_approvals_complete", &request_id, &thread_id, ());
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::PendingQuestions {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    session
                        .questions
                        .publish_snapshot(|question| {
                            callback.send("question", &request_id, &thread_id, question);
                        })
                        .await;
                    callback.send("pending_questions_complete", &request_id, &thread_id, ());
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::LiveSnapshot {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    let display = session.live.lock().await;
                    if let Some(snapshot) = display.snapshot() {
                        callback.send("live_snapshot", &request_id, &thread_id, snapshot);
                    } else {
                        callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "live_snapshot_unavailable_resync_required",
                        );
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::Catalog { request_id, cursor } => match engine.catalog(cursor).await {
                Ok(page) => {
                    let rows=page.items.into_iter().map(|item| serde_json::json!({
                            "id":item.thread_id.to_string(), "title":item.name.unwrap_or(item.preview),
                            "model":item.model, "updated_at_ms":item.updated_at.timestamp_millis(),
                        })).collect::<Vec<_>>();
                    callback.send(
                        "catalog",
                        &request_id,
                        "",
                        serde_json::json!({"items":rows,"next_cursor":page.next_cursor}),
                    );
                }
                Err(_) => callback.send("error", &request_id, "", "catalog_read_failed"),
            },
            Command::Resume {
                request_id,
                thread_id,
                model_route,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    if model_route
                        .as_ref()
                        .is_some_and(|requested| requested != &session.model_route)
                    {
                        callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "session_model_route_mismatch",
                        );
                        continue;
                    }
                    callback.send(
                        "session_started",
                        &request_id,
                        &thread_id,
                        session.commands.configured_observation().await,
                    );
                } else if let Ok(id) = codex_protocol::ThreadId::from_string(&thread_id) {
                    let selected = match model_route {
                        Some(value) => value,
                        None => match engine.model_for_thread(id).await {
                            Ok(value) => value.unwrap_or_else(|| default_route.clone()),
                            Err(_) => {
                                callback.send(
                                    "error",
                                    &request_id,
                                    &thread_id,
                                    "session_resume_failed",
                                );
                                continue;
                            }
                        },
                    };
                    let Some(route) = routes.get(&selected) else {
                        callback.send("error", &request_id, &thread_id, "unknown_model_route");
                        continue;
                    };
                    let result = engine
                        .resume_with_host_tools(
                            route.config.clone(),
                            id,
                            Arc::new(Provider(
                                Arc::clone(&credentials),
                                route.credential_binding.clone(),
                            )),
                            crate::host_tools::specs(&definitions),
                        )
                        .await;
                    match result {
                        Ok(agent) => install_session(
                            agent,
                            &request_id,
                            &callback,
                            &mut sessions,
                            true,
                            selected,
                            Arc::clone(&definitions),
                        ),
                        Err(_) => {
                            callback.send("error", &request_id, &thread_id, "session_resume_failed")
                        }
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::CompleteHostTool {
                request_id,
                thread_id,
                tool_id,
                output,
                success,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    let response = codex_protocol::dynamic_tools::DynamicToolCallResult::ContentItems(
                        codex_protocol::dynamic_tools::DynamicToolResponse {
                            content_items: vec![codex_protocol::dynamic_tools::DynamicToolCallOutputContentItem::InputText { text: output }],
                            success,
                        });
                    match session.host_tools.complete(&session.commands, &tool_id, response).await {
                        Ok(()) => {
                            callback.send("host_tool_closed", "", &thread_id, &tool_id);
                            callback.send("host_tool_result_queued", &request_id, &thread_id, ())
                        }
                        Err(_) => callback.send(
                            "error",
                            &request_id,
                            &thread_id,
                            "host_tool_result_not_admitted",
                        ),
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::Close {
                request_id,
                thread_id,
            } => {
                if let Some(session) = sessions.get(&thread_id) {
                    cancel_host_calls(&callback, session).await;
                    if session.commands.shutdown().await.is_ok() {
                        if let Some(mut session) = sessions.remove(&thread_id) {
                            session.pump.0.abort();
                            let _ = (&mut session.pump.0).await;
                        }
                        callback.send("session_closed", &request_id, &thread_id, ());
                    } else {
                        callback.send("error", &request_id, &thread_id, "session_shutdown_failed");
                    }
                } else {
                    callback.send("error", &request_id, &thread_id, "unknown_thread");
                }
            }
            Command::Shutdown => unreachable!(),
        }
    }
    Ok(())
}

/// Version of this private native adapter ABI. Does not initialize the engine.
#[unsafe(no_mangle)]
pub extern "C" fn maichat_codex_abi_version() -> u32 {
    3
}

/// Optional ABI3 feature query. Older ABI3 libraries expose only text/interrupt.
#[unsafe(no_mangle)]
pub extern "C" fn maichat_codex_capabilities() -> u64 {
    1 | 2 | 4 | 8 | 16 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048 // Includes host session management.
}

pub(crate) fn during_callback<R>(work: impl FnOnce() -> R) -> R {
    IN_CALLBACK.with(|inside| {
        struct Reset<'a>(&'a Cell<bool>, bool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.set(self.1);
            }
        }
        let previous = inside.replace(true);
        let _reset = Reset(inside, previous);
        work()
    })
}

fn valid_request(command: &Command) -> bool {
    let id = match command {
        Command::Start { request_id, .. }
        | Command::Send { request_id, .. }
        | Command::Interrupt { request_id, .. }
        | Command::Close { request_id, .. }
        | Command::History { request_id, .. }
        | Command::ManageSession { request_id, .. }
        | Command::SyncHistory { request_id, .. }
        | Command::SessionControl { request_id, .. }
        | Command::ToolField { request_id, .. }
        | Command::PermissionPolicy { request_id, .. }
        | Command::SelectPermissionPolicy { request_id, .. }
        | Command::ModelConfiguration { request_id, .. }
        | Command::SelectModel { request_id, .. }
        | Command::AnswerQuestion { request_id, .. }
        | Command::DecideApproval { request_id, .. }
        | Command::PendingApprovals { request_id, .. }
        | Command::PendingQuestions { request_id, .. }
        | Command::LiveSnapshot { request_id, .. }
        | Command::Catalog { request_id, .. }
        | Command::Resume { request_id, .. }
        | Command::CompleteHostTool { request_id, .. } => request_id,
        Command::Shutdown => return false,
    };
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn boundary(work: impl FnOnce() -> i32) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or(PANIC)
}

/// Starts an owned native worker. `json` is borrowed UTF-8 for this call only.
/// Callback bytes are borrowed for callback duration and must be copied by host.
/// Callback/context remain valid until destroy returns OK. Callbacks must return
/// quickly, never throw across C, and never call destroy reentrantly.
///
/// # Safety
/// Non-null pointers must reference valid readable/writable ranges as declared.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn maichat_codex_engine_create(
    json: *const u8,
    len: usize,
    callback: Option<EventCallback>,
    context: *mut c_void,
    credential_callback: Option<CredentialCallback>,
    credential_context: *mut c_void,
    out_handle: *mut u64,
) -> i32 {
    unsafe {
        create_engine(
            json,
            len,
            callback,
            context,
            credential_callback.map(CredentialCallbackKind::Legacy),
            credential_context,
            out_handle,
        )
    }
}

/// Routed host credentials over the same engine/lifetime contract as ABI3.
/// Unknown bindings must fail; no account/token is accepted in command JSON.
/// # Safety
/// All pointers/contexts obey the original create/destroy callback contract.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn maichat_codex_engine_create_routed(
    json: *const u8,
    len: usize,
    callback: Option<EventCallback>,
    context: *mut c_void,
    credential_callback: Option<RoutedCredentialCallback>,
    credential_context: *mut c_void,
    out_handle: *mut u64,
) -> i32 {
    unsafe {
        create_engine(
            json,
            len,
            callback,
            context,
            credential_callback.map(CredentialCallbackKind::Routed),
            credential_context,
            out_handle,
        )
    }
}

unsafe fn create_engine(
    json: *const u8,
    len: usize,
    callback: Option<EventCallback>,
    context: *mut c_void,
    credential_callback: Option<CredentialCallbackKind>,
    credential_context: *mut c_void,
    out_handle: *mut u64,
) -> i32 {
    boundary(|| {
        if out_handle.is_null() || json.is_null() || len == 0 || len > MAX_COMMAND {
            return INVALID;
        }
        // Caller owns a valid writable out handle and readable input range.
        unsafe {
            *out_handle = 0;
        }
        let (Some(function), Some(credential_callback)) = (callback, credential_callback) else {
            return INVALID;
        };
        let Ok(options) =
            serde_json::from_slice::<Options>(unsafe { std::slice::from_raw_parts(json, len) })
        else {
            return INVALID;
        };
        if !options.storage_directory.is_absolute()
            || !options.workspace.is_absolute()
            || options.account_generation == 0
        {
            return INVALID;
        }
        if !crate::host_tools::validate(&options.host_tools) {
            return INVALID;
        }
        if !options.model.is_supported() {
            return UNSUPPORTED;
        }
        let valid_binding = |value: &str| {
            !value.is_empty() && value.len() <= 128 && value.bytes().all(|b| b.is_ascii_graphic())
        };
        match credential_callback {
            CredentialCallbackKind::Legacy(_)
                if !options.credential_binding.is_empty() || !options.model_routes.is_empty() =>
            {
                return UNSUPPORTED;
            }
            CredentialCallbackKind::Routed(_) if !valid_binding(&options.credential_binding) => {
                return INVALID;
            }
            _ => (),
        }
        if options.model_routes.len() > 15 {
            return INVALID;
        }
        let mut models = std::collections::HashSet::from([options.model.id.clone()]);
        for route in &options.model_routes {
            if !route.model.is_supported()
                || !valid_binding(&route.credential_binding)
                || !models.insert(route.model.id.clone())
            {
                return INVALID;
            }
        }

        let credentials = NativeCredentials::new(
            credential_callback,
            credential_context,
            options.account_generation,
        );
        let Ok(handle) = NEXT_HANDLE.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        }) else {
            return BUSY;
        };
        let (sender, receiver) = mpsc::channel(64);
        let instance = Arc::new(Instance {
            sender,
            closing: AtomicBool::new(false),
            finished: Mutex::new(false),
            wake: Condvar::new(),
            worker: Mutex::new(None),
        });
        let worker_instance = Arc::clone(&instance);
        let callback = Arc::new(Callback {
            completed_agent_messages_only: options.completed_agent_messages_only,
            function,
            context: context as usize,
            order: Mutex::new((0, true)),
        });
        // Acquire all fallible registry locks before spawning. A failed create
        // must never leave a worker holding the caller's borrowed contexts.
        let Ok(mut all) = instances().lock() else {
            return PANIC;
        };
        let Ok(mut worker) = instance.worker.lock() else {
            return PANIC;
        };
        let thread = std::thread::Builder::new()
            .name("maichat-codex".to_owned())
            .stack_size(STACK_BYTES)
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .thread_name("maichat-codex-io")
                        .thread_stack_size(STACK_BYTES)
                        .enable_all()
                        .build();
                    match runtime {
                        Ok(runtime) => {
                            let result = runtime.block_on(Box::pin(run(
                                options,
                                receiver,
                                Arc::clone(&worker_instance),
                                Arc::clone(&callback),
                                Arc::clone(&credentials),
                            )));
                            if result.is_err() {
                                callback.send("error", "", "", "engine_initialization_failed");
                            }
                            runtime.shutdown_timeout(Duration::from_secs(2));
                        }
                        Err(_) => callback.send("error", "", "", "runtime_initialization_failed"),
                    }
                }));
                if result.is_err() {
                    callback.send("error", "", "", "engine_panicked");
                }
                credentials.disable_and_wait();
                // Wait for any current native callback, then suppress late
                // aborted pumps before publishing the worker completion fence.
                if let Ok(mut order) = callback.order.lock() {
                    order.1 = false;
                }
                if let Ok(mut done) = worker_instance.finished.lock() {
                    *done = true;
                    worker_instance.wake.notify_all();
                }
            });
        let Ok(thread) = thread else {
            return BUSY;
        };
        *worker = Some(thread);
        drop(worker);
        all.insert(handle, instance);
        // Same writable caller-owned out handle checked above.
        unsafe {
            *out_handle = handle;
        }
        OK
    })
}

/// Queues one copied command. BUSY/INVALID mean it was not queued; OK only means
/// queued. The callback reports actual acceptance/failure, then original events.
///
/// # Safety
/// `json` must reference `len` readable bytes for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn maichat_codex_engine_dispatch(
    handle: u64,
    json: *const u8,
    len: usize,
) -> i32 {
    boundary(|| {
        if json.is_null() || len == 0 || len > MAX_TOOL_RESULT {
            return INVALID;
        }
        // Caller supplies this readable input range; parsing does not retain it.
        let Ok(command) =
            serde_json::from_slice::<Command>(unsafe { std::slice::from_raw_parts(json, len) })
        else {
            return INVALID;
        };
        if (len > MAX_COMMAND && !matches!(&command, Command::CompleteHostTool { .. }))
            || !valid_request(&command)
        {
            return INVALID;
        }
        let Ok(all) = instances().lock() else {
            return PANIC;
        };
        let Some(instance) = all.get(&handle) else {
            return INVALID;
        };
        if instance.closing.load(Ordering::Acquire) {
            return BUSY;
        }
        match instance.sender.try_send(command) {
            Ok(()) => OK,
            Err(mpsc::error::TrySendError::Full(_)) => BUSY,
            Err(mpsc::error::TrySendError::Closed(_)) => INVALID,
        }
    })
}

fn lifecycle_lock<T>(
    mutex: &Mutex<T>,
    nonblocking: bool,
) -> Result<std::sync::MutexGuard<'_, T>, i32> {
    if nonblocking {
        mutex.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => BUSY,
            std::sync::TryLockError::Poisoned(_) => PANIC,
        })
    } else {
        mutex.lock().map_err(|_| PANIC)
    }
}

/// Requests bounded shutdown. On BUSY retain callback/context and retry; a
/// successful return joins the worker and guarantees no subsequent callbacks.
/// Zero wait is a nonblocking close/poll for host lifecycle queues. Positive
/// waits belong on a worker, never GUI. Never call from a native callback.
#[unsafe(no_mangle)]
pub extern "C" fn maichat_codex_engine_destroy(handle: u64, wait_ms: u32) -> i32 {
    boundary(|| {
        if IN_CALLBACK.with(Cell::get) || wait_ms > 30000 {
            return INVALID;
        }
        let instance = {
            let all = match lifecycle_lock(instances(), wait_ms == 0) {
                Ok(all) => all,
                Err(status) => return status,
            };
            let Some(instance) = all.get(&handle) else {
                return INVALID;
            };
            Arc::clone(instance)
        };
        instance.closing.store(true, Ordering::Release);
        let _ = instance.sender.try_send(Command::Shutdown);
        let done = match lifecycle_lock(&instance.finished, wait_ms == 0) {
            Ok(done) => done,
            Err(status) => return status,
        };
        let done = if wait_ms == 0 {
            if !*done {
                return BUSY;
            }
            done
        } else {
            let Ok((done, _)) = instance.wake.wait_timeout_while(
                done,
                Duration::from_millis(u64::from(wait_ms)),
                |done| !*done,
            ) else {
                return PANIC;
            };
            if !*done {
                return BUSY;
            }
            done
        };
        drop(done);
        let mut worker = match lifecycle_lock(&instance.worker, wait_ms == 0) {
            Ok(worker) => worker,
            Err(status) => return status,
        };
        if wait_ms == 0 && worker.as_ref().is_some_and(|worker| !worker.is_finished()) {
            return BUSY;
        }
        if let Some(worker) = worker.take() {
            if worker.join().is_err() {
                return PANIC;
            }
        }
        let mut all = match lifecycle_lock(instances(), wait_ms == 0) {
            Ok(all) => all,
            Err(status) => return status,
        };
        all.remove(&handle);
        OK
    })
}
