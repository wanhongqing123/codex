# MaiChat in-process Codex engine

This crate is the library entry point for the `maichat/agent` branch. It calls
`codex-core` directly instead of running CLI or app-server transport. It retains
Codex's original model clients, history, MCP and tool policies. Account login,
model selection, supplier credentials and refresh belong exclusively to MaiChat.

The host supplies its selected Responses-compatible `MaichatModel`, validated
`Config`, execution environments, extensions and `MaichatCredentials` provider to
`MaichatEngine::from_config`. This builds the ordinary authoritative Codex
manager/store family. `engine.start(StartThreadOptions)` returns a session that
splits into a cloneable command endpoint and a non-cloneable event reader.
Commands continue to work while the event reader waits. Input/approval IDs and
thread/message/part IDs remain original Codex identities.

Explicit shutdown waits for core termination before removing the exact manager
registration. It does not remove a replacement session with the same ID. Hosts
must keep the control endpoint until shutdown completes and route owned events
through their bounded UI queue and current account/session generation.

The private native ABI is declared in `include/maichat_codex_agent.h` (version3).
It owns bounded command/event delivery and worker lifecycle; both the event and
credential contexts must survive until successful destroy. Supplier credentials
travel through the dedicated host callback, never command JSON. Account generation
is checked by the host provider for every resolve/refresh. `auth.json`, keyring,
Codex/ChatGPT login and login-environment fallback are not selected. Provider
failure revokes cached model credentials in this host-owned mode. Legacy Codex
credential behavior outside this entry is retained.

The current fork supports Responses wire protocol; other MaiChat model protocols
are rejected explicitly. This native API does not yet constitute a completed
MaiChat UI adapter, approval bridge or target-device acceptance.
The existing `native-library-probe` remains the historical app-server feasibility
probe and is not used by this entry point. No process stdio, signal handler or
process environment is changed by this crate.

## Checks

Run using the repository's pinned Rust1.99.1 toolchain:

```sh
cargo check --offline --locked -p codex-maichat-agent --lib --profile dev-small
cargo test --offline --locked -p codex-maichat-agent --profile dev-small --tests
python3 maichat-agent/audit.py --output target/maichat-runtime-audit.json
```

`audit.py` examines the resolved normal dependency closure, fails if TUI, CLI,
app-server runtime/daemon/transports/host clients are present, and also requires
MCP and model clients to remain present. `codex-app-server-protocol` currently
remains as shared types required by core history/Guardian code; no app-server
runtime is started. Build/dev dependencies and binary size are separate checks.

The owned lifecycle control starts and shuts down the actual core, with isolated
home/workspace and execution environments explicitly disabled. It sends no
model prompt and exercises no real account, shell, MCP server or paid API.
The first unconfigured-local-executor run failed because valid runtime paths
are required. The default Tokio test stack also overflowed in the unoptimized
build; the passing control uses the same8MiB host/worker stack and pinned-root
future setup as `core/tests/common/test_codex.rs::run_test_with_large_stack`.
No fake executable path or process-global `RUST_MIN_STACK` workaround is used.
This establishes only startup/shutdown, not model/tool or native-host acceptance.

The workspace default member is this embedded library. CLI/TUI/app-server
front ends remain explicit legacy/upstream targets, not default product inputs.
The historical native probe and its login/client experiments are not this entry.

Host credential controls now cover resolve/revoke, refresh failure and failed
provider replacement while an owned valid legacy `auth.json` is present. A real
Core turn against an owned loopback Responses endpoint checks the selected model,
host-only Authorization, answer and task completion; no paid service is used.
The native ABI is also loaded by the MaiChat Qt host control, which uses its
ordinary credential bridge and the same source-event projection. These controls
do not replace product UI, approval, tool execution or device acceptance.

The compact `dev-small` profile disables incremental snapshots after the owned
macOS build accumulated roughly15GiB of them. Cargo still retains compiled
libraries and executable outputs. Clearing those snapshots does not delete the
source, linked native library or test evidence; the next edited crate may compile
more slowly. Historical/native probe build directories are separate.

## Pinned embedded source export

`export_source.py --ref <commit> --destination <new-directory> --cargo <rustup-cargo>`
exports committed files only, without switching branches, copying Git metadata
or copying target directories. It keeps the path-dependency closure across target,
build and test manifests, including independently selected nested support crates.
It omits unused frontend workspaces, prunes only unused lock packages offline and
rejects changes to retained source/version/checksum identities. Cargo-classified
unused Git patches are omitted so an empty Cargo home need not open TUI/V8 Git
checkouts. The export reports every retained base file's SHA256.

For a standalone product source tree, vendor the locked external crates into a
**separate `codex-rs/rust-vendor` directory**. The upstream `codex-rs/vendor`
directory already contains bubblewrap source and must be retained. Configure
Cargo directory-source replacement and offline mode, retain all crate licenses
and checksums, and verify resolution with an empty owned Cargo home before
building. Runtime-closure audit, actual compilation and native integration are
separate checks; source export by itself is not target-platform acceptance.

Native-created sessions now select Core's original Paginated history mode.
`history` calls the same bounded `history_page` library API (1..150 items,4MiB
preparation budget) and returns original store cursors/item IDs. Legacy or
unsupported stores fail explicitly; they are never migrated or reported as empty.
Display snapshots omit raw tool fields, private paths and reasoning. Optional
`maichat_codex_capabilities` bit2 advertises history without breaking older ABI3
libraries. The owned supplier turn control reads two actual store pages and
checks original IDs/cursor progress; no extra model request is made by history.

Live questions bind Core's original `ReplyTo<RequestUserInputResponse>` once.
The adapter retains only bounded UI metadata and that original handle, not a
second permission state machine. Original reply UUIDs are distinct from model
call IDs; serialized history cannot reconstruct them. Answering, Stop and
withdrawal follow Core's own submission and cancellation rules. Reopening a
view can query current live metadata; replayed and expired replies fail.

`catalog` reads the same original thread store (100 metadata rows per page),
without exposing rollout paths. `resume` checks the host route and loads Core's
`load_latest_model_context`, which supports native Paginated threads; the legacy
full-history read intentionally rejects those threads. Core acquires and
revalidates the original writer during startup. The owned supplier test covers
close/resume and subsequent original history reads without another model call.
Native live-question tests cover answer/continuation, reopening metadata, bad
field count, replay rejection and Stop expiry. Product UI/approvals/tool executor
and target-device acceptance remain separate work.

## Trimmed local executor helper

The ordinary local environment uses the separately built
`maichat-codex-helper` executable as its original filesystem/sandbox/patch reentry
point. It has no Agent manager, model, account, login, TUI, app-server or generic
CLI dispatch. Unsupported commands (including login/app-server/help) exit64.
Original filesystem and sandbox policies remain enforced by Core; this helper
is not an independent Agent service or a replacement tool implementation.
`helper_executable` must point to this real bundled executable. Omitting it is
valid only when the host has explicitly configured environments without a local
executor; a nonexistent or fake path is not a supported fallback.

The owned controls exercise original metadata reads, patching and Unix argv0
execution only in fresh temporary workspaces. A real native Core turn uses the
local environment to execute an owned command, returns its output to the same
supplier loop and completes the assistant continuation. Ordinary host mode now
enables Core's existing default-mode question feature because MaiChat owns its
live reply port; no TUI mode is required. Approvals and full product/device
acceptance remain distinct requirements.

`live_snapshot` (optional native capability bit6) provides a bounded projection
of the current turn for view reattachment. It is neither persisted history nor
an execution/reply state machine. Its public item IDs/text and running-turn
observation come from the original event pump, limited to150 items/4MiB; an
exceeded budget returns an explicit resync error instead of truncation. It never
replays input receipts, grants, question handles or terminal command outcomes.
Publication shares the original event pump's display fence: hosts discard deltas
before the snapshot response, install that baseline, then consume later deltas.
Durable history still uses the original store and cursors. The ordinary Rust
Core event endpoint is unchanged; the private native UI adapter omits unused
raw model/reasoning/hook streams and output deltas from its GUI-bound callbacks.


Live approvals (native capability bit3) bind original Core callbacks for command
execution, file changes and permission requests. Command/patch callbacks carry a
process-local nonce omitted from serialization; binding is one-time and Core
claims that exact nonce before applying its existing policy. Same-call/same-turn
retries cannot inherit a stale decision. Unused handles release the original
wait; Stop and cancellation withdraw the control. Native metadata is bounded to
64 prompts with256KiB summaries. Offered opaque choice keys select original Core
decisions; neither UI metadata nor stored history can construct a grant.

Owned controls exercise actual command approval through native dispatch, real
execution and the next supplier request, invalid-choice retry, replay rejection
and Stop before execution. Core additionally tests serialized-history rejection,
duplicate binding, same-turn callback replacement and abandoned-handle release.
These controls do not claim physical-platform or user-window acceptance.


Explicit `tool_field` reads (capability bit5) query the same original item store
by original thread/turn/item IDs. History and live display metadata continue to
omit raw fields. Only public stored command/MCP/dynamic-tool fields are mapped;
unknown item kinds fail. Pages are256..32768B, UTF-8 safe, with at most4MiB
prepared item JSON. Continuation binds target, field and original store update
ordinal; a changed revision fails rather than appending mismatched output. No
extra DB connection, model request, permission grant or execution is involved.
Owned controls read real completed command output and reject another turn.


The host also supplies selected reasoning effort, supported effort choices,
context-window size and image capability. Native startup applies these after
the original config loader and supplies that selected metadata to the original
models manager. A stale Codex file cannot replace them, nor can unknown-model
fallback clamp a real1048576-token window to272000 tokens. (Window units are
tokens; the owned fixture uses1048576.) No extra reasoning-summary capability
is inferred from effort support. Ordinary Core prompts/tools remain original.
The owned supplier control asserts the actual high-effort request; separate
config controls preserve a full host window and text-only modality.


The embedded host explicitly fixes `sqlite_home` and `log_dir` to its account
storage root. Merely overriding `codex_home` does not override the independent
`CODEX_SQLITE_HOME` environment setting. Resolved DB/log roots are checked before
`init_state_db`, and a manager rejects another account root before starting or
resuming. Conflicting managed paths fail closed. Earlier temporary-home fixtures
inherited that independent SQLite setting: their execution/auth receipts do not
prove account storage isolation. The retained owned-directory parent control
fails the exact path assertion before opening a DB; restored code passes and
leaves the foreign directory empty. No ambient DB is deleted or rewritten for
cleanup.

The ordinary Rust API can start/resume a new root with its selected host-owned
credentials, sharing the original manager/store/execution core. This reuses Core
root admission; the credential object is not serialized or part of UI data.
Internal/child sessions cannot replace their captured parent credentials. The
owned control runs supplierA andB concurrently, closes/resumesB with the same
original ID, verifies all three actual endpoint/key pairs and exactly two
ordinary catalog threads. Parent-auth inheritance and hidden-internal-session
Core controls remain independent checks. The native routed callback/model UI is
still separate pending work; existing C ABI capabilities do not advertise it.


## Routed host models

The optional `maichat_codex_engine_create_routed` export retains ABI3's lifetime
and destroy fence, adding a non-secret host credential binding to each key
callback. Default and additional model routes are supplied by the host, capped
at16 unique model IDs. Legacy create explicitly rejects routed options rather
than substituting its default credential. A new root chooses a route; a cold
resume resolves its original stored model, then binds that route's host
credentials on the same original manager/store.

`model_configuration` publishes only actual configured model/effort and
same-credential-owner choices. `select_model` uses the original settings queue
and waits for acceptance before publishing its observation. Another credential
owner or endpoint requires a new conversation. Original store effort overrides
the new-thread default on cold resume; warm reopen reads current settings rather
than replaying the cached startup model. History/UI values never select keys.

Owned native controls execute four real supplier requests across same-provider
model/effort selection, a second provider and both warm/cold reopens. Key and
endpoint assertions are independent of display labels. These routes remain
in-process; no app-server/TUI/client transport or model/login service is added.
