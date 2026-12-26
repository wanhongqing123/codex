//! In-process Codex entry point for MaiChat source adapters.
//!
//! The host supplies its existing configured manager and async runtime. This
//! module never starts app-server, takes over stdio, installs signal handlers,
//! or changes process environment. MCP remains owned by the supplied Codex core.
//! This Rust API is the engine boundary; native ABI and UI mappings are separate.

mod approvals;
pub mod credentials;
mod goals;
pub mod history;
pub mod host_model;
mod host_tools;
mod live;
pub mod native;
mod native_credentials;
mod policy;
mod questions;
pub mod tools;
mod workspace;

use std::sync::Arc;

use codex_core::CodexThread;
use codex_core::NewThread;
use codex_core::StartThreadOptions;
use codex_core::ThreadManager;
use codex_protocol::ThreadId;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::Op;
use codex_protocol::protocol::SessionConfiguredEvent;

/// An account-scoped Codex engine with one authoritative manager/store family.
///
/// The host supplies validated config, execution environments and extensions;
/// constructing this value does not run CLI dispatch or app-server startup.
/// Keep model, MCP and execution configuration in this engine's original core.
pub struct MaichatEngine {
    manager: Arc<ThreadManager>,
    storage_root: codex_utils_absolute_path::AbsolutePathBuf,
}

impl MaichatEngine {
    /// Uses MaiChat-owned credentials and the original Codex history,
    /// instruction, MCP and model execution services. No Codex login fallback.
    /// No key is accepted in this API's parameters or written to diagnostics.
    /// Call on a host worker in a Tokio runtime, never the GUI/event callback.
    pub async fn from_config(
        config: &codex_core::config::Config,
        environments: Arc<codex_exec_server::EnvironmentManager>,
        extensions: Arc<codex_extension_api::ExtensionRegistry<codex_core::config::Config>>,
        host_credentials: Arc<dyn credentials::MaichatCredentials>,
    ) -> anyhow::Result<Self> {
        host_model::validate(config)?;
        let credentials = credentials::manager(config, host_credentials);
        let state_db = codex_core::init_state_db(config).await;
        let installation_id = codex_core::resolve_installation_id(&config.codex_home).await?;
        let startup = codex_core::build_startup_models(
            config,
            credentials,
            installation_id,
            Arc::new(codex_models_manager::manager::ModelCatalogSettings::disk(
                config.codex_home.to_path_buf(),
            )),
        );
        let thread_store =
            codex_core::ThreadStoreBuilder::from_config(config, state_db.clone()).build();
        let manager = ThreadManager::new(
            config,
            startup,
            codex_core::CodexAppsToolsCache::default(),
            codex_protocol::protocol::SessionSource::Custom("maichat".to_owned()),
            environments,
            extensions,
            Arc::new(codex_home::CodexHomeUserInstructionsProvider::new(
                config.codex_home.clone(),
            )),
            None,
            codex_core::passthrough_image_store(),
            thread_store,
            codex_core::local_agent_graph_store_from_state_db(state_db.as_ref()),
            None,
            None,
        );
        Ok(Self {
            manager: Arc::new(manager),
            storage_root: config.codex_home.clone(),
        })
    }

    fn validate_configuration(&self, config: &codex_core::config::Config) -> anyhow::Result<()> {
        host_model::validate(config)?;
        anyhow::ensure!(
            config.codex_home == self.storage_root,
            "MaiChat engine account scope mismatch"
        );
        Ok(())
    }

    /// Catalog reads stay with the original account-scoped store. The native
    /// adapter strips backend paths before publishing display metadata.
    pub async fn catalog(
        &self,
        cursor: Option<String>,
    ) -> anyhow::Result<codex_thread_store::ThreadPage> {
        use codex_thread_store::{ListThreadsParams, SortDirection, ThreadSortKey};
        Ok(self
            .manager
            .thread_store()
            .list_threads(ListThreadsParams {
                included_thread_ids: None,
                page_size: 100,
                cursor,
                sort_key: ThreadSortKey::UpdatedAt,
                sort_direction: SortDirection::Desc,
                allowed_sources: vec![codex_protocol::protocol::SessionSource::Custom(
                    "maichat".to_owned(),
                )],
                model_providers: Some(vec!["maichat".to_owned()]),
                cwd_filters: None,
                section: None,
                project_id: None,
                archived: false,
                search_term: None,
                relation_filter: None,
                use_state_db_only: true,
            })
            .await?)
    }

    /// Original saved model identity for host route selection on cold resume.
    /// This is metadata only; it cannot supply credentials or replay content.
    pub async fn model_for_thread(&self, id: ThreadId) -> anyhow::Result<Option<String>> {
        Ok(self
            .manager
            .thread_store()
            .read_thread(codex_thread_store::ReadThreadParams {
                thread_id: id,
                include_archived: false,
                include_history: false,
            })
            .await?
            .model)
    }

    /// Replays the original store snapshot. Core revalidates it after acquiring
    /// the writer; a cached UI history page is never supplied as replay state.
    pub async fn resume(
        &self,
        config: codex_core::config::Config,
        id: ThreadId,
    ) -> anyhow::Result<MaichatAgent> {
        self.resume_root(config, id, None, Vec::new()).await
    }

    /// Same original paginated replay with the selected host's live credentials.
    /// The original model/provider match and store writer checks still apply.
    pub async fn resume_with_credentials(
        &self,
        config: codex_core::config::Config,
        id: ThreadId,
        provider: Arc<dyn credentials::MaichatCredentials>,
    ) -> anyhow::Result<MaichatAgent> {
        self.validate_configuration(&config)?;
        let auth = credentials::manager(&config, provider);
        self.resume_root(config, id, Some(auth), Vec::new()).await
    }

    pub async fn resume_with_host_tools(
        &self,
        config: codex_core::config::Config,
        id: ThreadId,
        provider: Arc<dyn credentials::MaichatCredentials>,
        tools: Vec<codex_protocol::dynamic_tools::DynamicToolSpec>,
    ) -> anyhow::Result<MaichatAgent> {
        self.validate_configuration(&config)?;
        let auth = credentials::manager(&config, provider);
        self.resume_root(config, id, Some(auth), tools).await
    }

    async fn resume_root(
        &self,
        mut config: codex_core::config::Config,
        id: ThreadId,
        auth: Option<Arc<codex_login::AuthManager>>,
        tools: Vec<codex_protocol::dynamic_tools::DynamicToolSpec>,
    ) -> anyhow::Result<MaichatAgent> {
        self.validate_configuration(&config)?;
        use codex_thread_store::{LoadThreadHistoryParams, ReadThreadParams};
        let store = self.manager.thread_store();
        let metadata = store
            .read_thread(ReadThreadParams {
                thread_id: id,
                include_archived: false,
                include_history: false,
            })
            .await?;
        anyhow::ensure!(
            metadata.model_provider == config.model_provider_id
                && metadata
                    .model
                    .as_ref()
                    .is_none_or(|model| config.model.as_ref() == Some(model)),
            "Saved model configuration does not match the host route"
        );
        // The original store owns an explicit per-thread selection. Reusing
        // the host's new-thread default would lose a previously accepted effort.
        // A resumed thread retains its own working directory. Never run
        // scheduled work in another directory if the original was removed.
        if !metadata.cwd.as_os_str().is_empty() && metadata.cwd != config.cwd.as_path() {
            let cwd = workspace::directory(&metadata.cwd)?;
            config.workspace_roots = vec![cwd.clone()];
            config.cwd = cwd;
        }
        if let Some(effort) = metadata.reasoning_effort {
            config.model_reasoning_effort = Some(effort);
        }
        // Only original thread settings are authoritative, never transcript
        // text, model arguments, or a previous account's desktop preferences.
        if let Some(policy) =
            policy::Policy::from_settings(metadata.approval_mode, &metadata.permission_profile)
        {
            let (approval, permissions) = policy.settings();
            config.permissions.approval_policy.set(approval)?;
            config.permissions.set_permission_profile(permissions)?;
        }
        let history = store
            .load_latest_model_context(LoadThreadHistoryParams {
                thread_id: id,
                include_archived: false,
            })
            .await?;
        let mut options = StartThreadOptions::new(config);
        options.root_auth_manager = auth;
        options.dynamic_tools = tools;
        options.initial_history =
            codex_history::InitialHistory::Resumed(codex_history::ResumedHistory {
                conversation_id: id,
                history: Arc::new(history.items),
                history_revision: history.revision,
                rollout_path: None,
            });
        Ok(MaichatAgent::start(Arc::clone(&self.manager), options).await?)
    }

    pub async fn shutdown_all(&self, timeout: std::time::Duration) -> bool {
        let report = self.manager.shutdown_all_threads_bounded(timeout).await;
        report.submit_failed.is_empty() && report.timed_out.is_empty()
    }

    pub async fn start(&self, options: StartThreadOptions) -> CodexResult<MaichatAgent> {
        self.validate_configuration(&options.config).map_err(|_| {
            codex_protocol::error::CodexErr::InvalidRequest(
                "MaiChat engine account scope mismatch".to_owned(),
            )
        })?;
        MaichatAgent::start(Arc::clone(&self.manager), options).await
    }

    /// Select another host-owned supplier for a NEW root, sharing this same
    /// manager/store/execution core. Credentials are not model configuration or
    /// serialized values; children keep the original parent authority.
    pub async fn start_with_credentials(
        &self,
        mut options: StartThreadOptions,
        provider: Arc<dyn credentials::MaichatCredentials>,
    ) -> CodexResult<MaichatAgent> {
        self.validate_configuration(&options.config).map_err(|_| {
            codex_protocol::error::CodexErr::InvalidRequest(
                "MaiChat host-managed route is required".to_owned(),
            )
        })?;
        options.root_auth_manager = Some(credentials::manager(&options.config, provider));
        self.start(options).await
    }
}

/// A newly started engine and its independent command/event endpoints.
///
/// Split before running the event pump: waiting for an event must not borrow
/// the endpoint needed to submit input, answer an approval, or interrupt.
pub struct MaichatAgent {
    commands: MaichatAgentCommands,
    events: MaichatAgentEvents,
}

/// Cloneable control endpoint; each clone refers to the same real core session.
#[derive(Clone)]
pub struct MaichatAgentCommands {
    manager: Arc<ThreadManager>,
    thread: Arc<CodexThread>,
    thread_id: ThreadId,
    configured: SessionConfiguredEvent,
}

/// Sole event endpoint. It deliberately cannot be cloned.
pub struct MaichatAgentEvents {
    thread: Arc<CodexThread>,
}

impl MaichatAgent {
    /// Starts the real configured core, including its enabled MCP capabilities.
    /// The host keeps the control endpoint until explicit shutdown completes.
    pub(crate) async fn start(
        manager: Arc<ThreadManager>,
        options: StartThreadOptions,
    ) -> CodexResult<Self> {
        let NewThread {
            thread_id,
            thread,
            session_configured,
        } = manager.start_thread(options).await?;
        Ok(Self {
            commands: MaichatAgentCommands {
                manager,
                thread: Arc::clone(&thread),
                thread_id,
                configured: session_configured,
            },
            events: MaichatAgentEvents { thread },
        })
    }

    pub fn into_parts(self) -> (MaichatAgentCommands, MaichatAgentEvents) {
        (self.commands, self.events)
    }
}

impl MaichatAgentCommands {
    pub async fn replace_dynamic_tools(
        &self,
        tools: Vec<codex_protocol::dynamic_tools::DynamicToolSpec>,
    ) -> CodexResult<()> {
        self.thread.replace_dynamic_tools(tools).await
    }

    pub fn thread_id(&self) -> ThreadId {
        self.thread_id
    }

    pub fn configured(&self) -> &SessionConfiguredEvent {
        &self.configured
    }

    /// Core applies its own admission, permission and persistence contracts.
    /// Success returns a submission ID, not a completed-turn receipt.
    pub async fn submit(&self, operation: Op) -> CodexResult<String> {
        self.thread.submit(operation).await
    }

    pub async fn send(
        &self,
        request: codex_protocol::turn_input::TurnInputRequest,
    ) -> CodexResult<codex_protocol::turn_input::TurnInputSubmission> {
        self.thread.start_or_steer_turn(request).await
    }

    /// Original accepted settings for a host model picker. Never derive this
    /// value from the requested UI option or a stored display row.
    pub async fn model_selection(
        &self,
    ) -> (
        String,
        Option<codex_protocol::openai_models::ReasoningEffort>,
    ) {
        let current = self.thread.configured_snapshot().await;
        (current.model, current.reasoning_effort)
    }
    /// Current display projection of the original session settings. Startup's
    /// cached configured event must not relabel a warm-reopened changed model.
    pub async fn configured_observation(&self) -> SessionConfiguredEvent {
        let mut value = self.configured.clone();
        // Report a coherent current snapshot on a warm reopen, including
        // permission changes made since the original SessionConfigured event.
        let current = self.thread.configured_snapshot().await;
        value.cwd = current.cwd().clone();
        value.model = current.model;
        value.reasoning_effort = current.reasoning_effort;
        value.approval_policy = current.approval_policy;
        value.approvals_reviewer = current.approvals_reviewer;
        value.permission_profile = current.permission_profile;
        value.active_permission_profile = current.active_permission_profile;
        value
    }
    pub async fn select_model(
        &self,
        model: String,
        effort: Option<codex_protocol::openai_models::ReasoningEffort>,
    ) -> CodexResult<()> {
        self.thread
            .update_thread_settings(codex_protocol::protocol::ThreadSettingsOverrides {
                model: Some(model),
                effort: Some(effort),
                ..Default::default()
            })
            .await
    }

    /// Bind only the original, still-live Core prompt. Historical/serialized
    /// prompts carry no reply handle and cannot be answered through this API.
    pub async fn question_reply(
        &self,
        request: &codex_protocol::request_user_input::RequestUserInputEvent,
    ) -> Option<codex_core::ReplyTo<codex_protocol::request_user_input::RequestUserInputResponse>>
    {
        self.thread.question_reply(request).await
    }

    pub async fn exec_approval_reply(
        &self,
        request: &codex_protocol::approvals::ExecApprovalRequestEvent,
    ) -> Option<codex_core::ApprovalReply> {
        self.thread.exec_approval_reply(request).await
    }
    pub async fn patch_approval_reply(
        &self,
        request: &codex_protocol::approvals::ApplyPatchApprovalRequestEvent,
    ) -> Option<codex_core::ApprovalReply> {
        self.thread.patch_approval_reply(request).await
    }
    pub async fn permissions_reply(
        &self,
        request: &codex_protocol::request_permissions::RequestPermissionsEvent,
    ) -> Option<codex_core::ReplyTo<codex_protocol::request_permissions::RequestPermissionsResponse>>
    {
        self.thread.permissions_reply(request).await
    }

    /// Reads authoritative paginated history on a host worker. Cursors retain
    /// the original store's thread/order checks. Payloads stay below the native
    /// preparation budget; unsupported/legacy storage is an error, never empty.
    pub async fn history_page(
        &self,
        cursor: Option<String>,
        limit: usize,
    ) -> anyhow::Result<history::HistoryPage> {
        read_page(&self.manager, self.thread_id, cursor, limit).await
    }

    /// Explicit UI expansion only. Uses the same authoritative store and worker;
    /// exact item lookup requires its original turn, never a guessed call ID.
    pub async fn tool_field(
        &self,
        turn_id: String,
        item_id: String,
        field: tools::ToolField,
        cursor: Option<String>,
        max_bytes: usize,
    ) -> anyhow::Result<tools::ToolPage> {
        let row = read_tool_item(&self.manager, self.thread_id, turn_id, item_id).await?;
        tools::project(
            &self.thread_id.to_string(),
            row,
            field,
            cursor.as_deref(),
            max_bytes,
            false,
        )
    }

    /// Interrupts only this engine session, without terminating the host.
    pub async fn interrupt(&self) -> CodexResult<String> {
        self.thread.submit(Op::Interrupt).await
    }

    /// Waits for actual core shutdown before releasing its manager registration.
    /// On failure registration remains available for the host to recover/retry.
    pub async fn shutdown(&self) -> CodexResult<()> {
        self.thread.shutdown_and_wait().await?;
        self.manager
            .remove_thread_if_matches(&self.thread_id, &self.thread)
            .await;
        Ok(())
    }
}

impl MaichatAgentEvents {
    /// Mutable access enforces one event pump through this endpoint. Commands
    /// remain available independently while the pump waits. Hosts deliver the
    /// owned values to their UI thread through their ordinary bounded queue.
    pub async fn next_event(&mut self) -> CodexResult<Event> {
        self.thread.next_event().await
    }
}

// Both open conversations and passive same-account history reads use the
// original store and opaque cursor. Reading a closed thread must not start it.
async fn read_page(
    manager: &ThreadManager,
    thread_id: ThreadId,
    cursor: Option<String>,
    limit: usize,
) -> anyhow::Result<history::HistoryPage> {
    use codex_thread_store::{ItemSortKey, ListItemsParams, ListItemsPosition, SortDirection};
    anyhow::ensure!(
        (1..=150).contains(&limit),
        "History limit must be between 1 and 150"
    );
    let page = manager
        .thread_store()
        .list_items(ListItemsParams {
            item_ids: None,
            thread_id,
            turn_id: None,
            include_archived: false,
            position: cursor.map(ListItemsPosition::Cursor),
            page_size: limit,
            sort_direction: SortDirection::Desc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await?;
    history::project(page)
}

// Both local disclosure and passive sync must address the same stored item.
async fn read_tool_item(
    manager: &ThreadManager,
    thread_id: ThreadId,
    turn_id: String,
    item_id: String,
) -> anyhow::Result<codex_thread_store::StoredThreadItem> {
    use codex_thread_store::{ItemSortKey, ListItemsParams, SortDirection};
    anyhow::ensure!(
        !turn_id.is_empty() && turn_id.len() <= 256 && !item_id.is_empty() && item_id.len() <= 256,
        "Invalid tool target"
    );
    let mut page = manager
        .thread_store()
        .list_items(ListItemsParams {
            item_ids: Some(vec![item_id.clone()]),
            thread_id,
            turn_id: Some(turn_id.clone()),
            include_archived: false,
            position: None,
            page_size: 1,
            sort_direction: SortDirection::Desc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await?;
    anyhow::ensure!(page.items.len() == 1, "Tool target unavailable");
    let row = page.items.remove(0);
    anyhow::ensure!(
        row.item_id == item_id && row.turn_id == turn_id,
        "Tool target mismatch"
    );
    Ok(row)
}

impl MaichatEngine {
    async fn sync_root(&self, thread: &str) -> anyhow::Result<ThreadId> {
        let thread_id = ThreadId::from_string(thread)?;
        let owner = self
            .manager
            .thread_store()
            .read_thread(codex_thread_store::ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await?;
        anyhow::ensure!(
            owner.parent_thread_id.is_none()
                && owner.model_provider == "maichat"
                && owner.source
                    == codex_protocol::protocol::SessionSource::Custom("maichat".to_owned()),
            "not a host root"
        );
        Ok(thread_id)
    }

    // A remote detail request is a store read, even when the thread is closed.
    // It must never resume the executor or rebuild any interactive waiters.
    async fn sync_tool_field(
        &self,
        thread: &str,
        turn_id: String,
        item_id: String,
        field: tools::ToolField,
        cursor: Option<String>,
        max_bytes: usize,
    ) -> anyhow::Result<tools::ToolPage> {
        let thread_id = self.sync_root(thread).await?;
        let row = read_tool_item(&self.manager, thread_id, turn_id, item_id).await?;
        tools::project(thread, row, field, cursor.as_deref(), max_bytes, true)
    }

    async fn sync_history(
        &self,
        thread: &str,
        cursor: Option<String>,
        limit: usize,
    ) -> anyhow::Result<history::HistoryPage> {
        let thread_id = self.sync_root(thread).await?;
        read_page(&self.manager, thread_id, cursor, limit).await
    }
}
