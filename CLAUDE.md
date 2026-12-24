# CodexAgent module

CodexAgent is an independent Agent module beside MaiAgent and MaiChat. It is a
Git submodule of https://github.com/wanhongqing123/codex on maichat/agent, pinned
by the parent's exact gitlink. Use upstream Rust style and the pinned toolchain.

- The Agent core stays in-process. Do not add CLI/TUI/app-server transports or
  an independent Agent service/RPC. The original executor helper is tool-only.
- Retain Codex's generic MCP capability. This does not add MCP to MaiAgent or
  couple the shared UI/protocol to MCP.
- MaiChat owns account login, model routes, credentials and refresh. No Codex or
  ChatGPT login, auth.json/keyring/login-environment fallback is selected.
- The public host lifecycle/credential/event interface is standard C++17 in
  cpp/, without Qt or a MaiAgent instance. Platforms adapt loading and wake
  scheduling; keep callback retention and queue bounds in the shared runtime.
- Host tools are explicit opt-in. Preserve the original live dynamic-tool
  waiter/cancellation signal, one-use reply identity and per-call approval.
  Model arguments, saved history and view caches never grant execution authority.
- Keep account database/log roots and callback generation/lifetime fences. Tests
  use owned temporary directories and loopback suppliers, never real chats,
  paid model requests, or a user's active desktop/App without authorization.
- External crates are fixed by Cargo.lock and retained under codex-rs/rust-vendor.
  Keep license/checksum records and byte-preserving Git attributes. New external
  libraries still require explicit user approval.
- Build offline/locked using Rust1.99.1. Reuse the host's existing target cache;
  do not add nested repositories/submodules for dependency crates.
- MAI_UPSTREAM.json records the original source base and local transformations;
  the actual checked-out module identity is git rev-parse HEAD / the parent gitlink.
- Keep AGENTS.md and CLAUDE.md identical. Preserve unrelated work and upstream
  license notices. Do not change the running user App or publish release assets
  as part of a source-layout/build task.
