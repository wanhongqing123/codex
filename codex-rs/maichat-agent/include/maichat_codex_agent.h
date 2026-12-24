#ifndef MAICHAT_CODEX_AGENT_H
#define MAICHAT_CODEX_AGENT_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

/* Private Codex adapter ABI, version3. The common UI protocol is defined by
 * MaiChat/Conversation, not these original-backend JSON payloads.
 * Status0=queued/success,1=invalid/closed,2=busy,3=caught Rust panic,
 * 4=unsupported model protocol.
 * Callbacks are on owned backend workers. Copy bytes before returning; never
 * throw/unwind across C, block the callback, or call destroy from it.
 * No callback can occur after a successful destroy. On busy, keep context and
 * module loaded and retry. Serialize create/destroy lifetime operations.
 * A view switch detaches its binding; it does not destroy the account engine.
 */
uint32_t maichat_codex_abi_version(void);
/* Optional ABI3 feature query: bit0 text send, bit1 interrupt, bit2 history,
 * bit3 live approvals, bit4 live questions, bit5 explicit tool fields,
 * bit6 current-turn display snapshot, bit7 routed model configuration,
 * bit8 live host dynamic tools, bit9 native permission policy,
 * bit10 sync_history for stored host roots and optional expected_turn_id
 * on send (steer only) and interrupt. Bit11 supports manage_session,
 * start(workspace?), and send(images?,idle_only?).
 * Unknown bits must be ignored.
 * Missing export on an older library means only bits0/1 are available. */
uint64_t maichat_codex_capabilities(void);
typedef void (*maichat_codex_event_callback)(const uint8_t*, size_t, void*);
/* The host supplies only the selected supplier credential. The callback must
 * check the captured MaiChat account generation on every resolve/refresh and
 * return2 on logout/replacement. Status0=success,1=unavailable,2=revoked,3=canceled.
 * Write at most capacity bytes and set written; no key enters command JSON.
 * Refresh/network work belongs to the host account/model service. The callback
 * runs on a backend blocking worker, may have a bounded host-I/O wait, and must
 * never call destroy. Both contexts remain valid until successful destroy.
 */
typedef int32_t (*maichat_codex_credential_callback)(uint64_t account_generation,
    uint32_t refresh, uint8_t* output, size_t capacity, size_t* written, void* context);
/* Optional routed extension. Binding bytes are a non-secret opaque identifier
 * from the host's approved provider table. Unknown bindings return revoked; no
 * Codex login/env/file credential fallback is permitted. Other callback status,
 * buffer and lifetime rules are identical to the original host callback. */
typedef int32_t (*maichat_codex_routed_credential_callback)(uint64_t account_generation,
    const uint8_t* binding, size_t binding_length, uint32_t refresh,
    uint8_t* output, size_t capacity, size_t* written, void* context);
/* Options: absolute storage_directory/workspace, account_generation>0, optional
 * helper_executable, model:{id,base_url,wire_api:"responses",reasoning_effort?,
 * context_window?,reasoning_efforts?:string[],supports_images?:bool}. The host owns the
 * model route. Storage retains backend history/MCP configuration, not Codex login.
 * Optional completed_agent_messages_only (default false) delivers assistant
 * text on each completed message and keeps turn and tool events live.
 * Optional host_tools:[{name,description,input_schema,requires_approval}] uses
 * original dynamic-tool execution. At most64 unique tools, object schemas.
 * Only the host's approved directory belongs here. Native publishes approval
 * before host_tool_request for protected calls; history is never an executor.
 * Credentials are mandatory host callbacks; no auth.json/keyring/env fallback.
 * SQLite/log roots are forced to the host storage directory, not an inherited
 * CODEX_SQLITE_HOME. Resolved account-root mismatches fail before any DB opens.
 * Without executor paths configure environments without a local executor.
 * Creation returns a handle; ready/error comes asynchronously, potentially
 * before this call returns. Initialize both contexts before calling.
 */
int32_t maichat_codex_engine_create(const uint8_t* json, size_t length,
    maichat_codex_event_callback callback, void* context,
    maichat_codex_credential_callback credential_callback, void* credential_context,
    uint64_t* handle);
/* Same engine/destroy contract. Options also require credential_binding for
 * the default model and optional model_routes:[{credential_binding,model}],
 * at most16 unique model IDs in total. Credentials remain callback-only. */
int32_t maichat_codex_engine_create_routed(const uint8_t* json, size_t length,
    maichat_codex_event_callback callback, void* context,
    maichat_codex_routed_credential_callback credential_callback, void* credential_context,
    uint64_t* handle);
/* Commands: start(request_id,model_route?), send(request_id,thread_id,text),
 * interrupt(request_id,thread_id), close(request_id,thread_id),
 * history(request_id,thread_id,cursor|null,limit1..150),
 * manage_session(request_id,thread_id,action:workspace|persist|rename|set_workspace|delete,value?),
 * sync_history(request_id,thread_id,cursor|null,limit1..150) without resume,
 * catalog(request_id,cursor|null), resume(request_id,thread_id,model_route?),
 * permission_policy(request_id,thread_id),
 * select_permission_policy(request_id,thread_id,policy:ask|assisted|full_access),
 * Only an idle thread may change policy. The permission_policy event reports
 * the actual Core policy (null for a different constrained configuration).
 * Host-tool confirmations remain independent and single-use.
 * model_configuration(request_id,thread_id),
 * select_model(request_id,thread_id,model_route,effort?),
 * tool_field(request_id,thread_id,turn_id,item_id,field,cursor|null,max_bytes256..32768),
 * pending_approvals(request_id,thread_id),
 * decide_approval(request_id,thread_id,approval_id,choice_key),
 * pending_questions(request_id,thread_id),
 * answer_question(request_id,thread_id,question_id,answers:string[][]).
 * live_snapshot(request_id,thread_id) publishes a bounded current-turn display
 * baseline under the same fence as Core events. Discard Core deltas preceding
 * that response, install its display values, then consume subsequent deltas.
 * It never replays input receipts, terminal outcomes or permission authority.
 * Approval IDs bind original live Core callbacks once, never serialized history.
 * Only offered choice keys are accepted; queued is not execution success.
 * approval_closed withdraws the control after answer, Stop or cancellation.
 * Snapshots expose history_ready=false for a new unpersisted thread; wait for
 * actual stored history instead of turning a missing store into empty success.
 * Question IDs bind original live Core reply handles; call IDs or stored
 * history cannot recreate them. Answers follow original field order. A
 * question_closed event revokes its UI form; unknown/replayed answers fail.
 * Catalog metadata excludes backend paths. Resume reads original store state
 * and rejects another provider/model; UI snapshots are never replay input.
 * New native sessions use Core's original paginated history mode. No old thread
 * is silently migrated. History pages retain original item IDs and store cursors;
 * private reasoning/paths/tool fields are excluded from display snapshots.
 * Explicit tool_field reads use original stored item/turn IDs. Fields are input,
 * working_directory, output, error. Cursor continuations bind the original
 * thread/turn/item/field/revision; changed items require a fresh read.
 * complete_host_tool(request_id,thread_id,tool_id,output,success) consumes one
 * original live waiter. tool_id is a native one-use nonce, never a model call
 * ID. host_tool_closed revokes its execution/cancellation binding. Stop and
 * account shutdown withdraw pending approvals and calls. Host results use at
 * most512KiB per envelope; other commands/create stay bounded to64KiB.
 * Inputs are copied; queue capacity64. Retry only busy or
 * invalid calls known not queued. Status0 is not model/turn completion.
 * Original backend events carry their real thread/message/item identities.
 */
int32_t maichat_codex_engine_dispatch(uint64_t handle, const uint8_t* json, size_t length);
/* wait0 requests shutdown and polls without waiting; busy means retry later.
 * Positive wait1..30000ms is a worker-thread lifecycle operation per attempt.
 * Keep callback/context alive until0;1 also reports an already invalid handle.
 */
int32_t maichat_codex_engine_destroy(uint64_t handle, uint32_t wait_ms);
#ifdef __cplusplus
}
#endif
#endif
