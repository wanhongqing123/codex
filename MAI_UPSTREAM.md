# Embedded Codex source input

Source: https://github.com/wanhongqing123/codex, branch `maichat/agent`, pinned
commit `aeed438f3f0cfdc7d2ef8f4756f362e22bcbafc8`. Host-only authentication originated in6675191383. This update adds original
Core paginated history to the native/ordinary SDK API without changing external
crate versions or introducing another store.
The production entry is `codex-rs/maichat-agent`, calling the original Core in
process. CLI/TUI/app-server frontends are omitted from the embedded workspace.
Generic MCP and the supplier HTTP clients remain. Shared app-server-protocol
types and independently required test-support sources are retained; they do not
start an app-server. The upstream README describes omitted standalone frontends.

`MAI_UPSTREAM.json` records every retained base file SHA256, all49 removed
workspace members, the standalone TypeScript app-server SDK, and309 unused lock-package removals. Retained dependency
versions, sources and package checksums are unchanged. Unused crossterm/V8 patch
declarations were also removed so Cargo need not consult their Git repositories.
`MAI_CRATES.json` inventories1084 locked directory-source packages and their
actual source-tree SHA256 values. Every Cargo-provided file checksum was checked.
Apache-2.0 LICENSE/NOTICE and all crate license declarations/provided notices are
retained. Sources are flat tracked files, with no nested Git checkout.

Locked crates live in `codex-rs/rust-vendor`. The distinct upstream
`codex-rs/vendor/bubblewrap` tree remains intact. Project-local Cargo source
replacement and offline mode avoid an external registry/Git checkout when
building. Invoke Cargo from `codex-rs` so it discovers the project-local source
configuration; `--manifest-path` from an outside directory does not do this.
Rust1.99.1 and the target's normal C/C++ system toolchain are required.
Reuse the existing build output directory via `--target-dir`; `dev-small`
disables incremental snapshots while retaining compiled-library caching.

Example (from `codex-rs`, with an existing output directory selected):

```sh
CARGO_BUILD_JOBS=3 cargo +1.99.1 check --offline --locked --profile dev-small \
  -p codex-maichat-agent --lib --target-dir <existing-output-directory>
python3 maichat-agent/audit.py --cargo <rustup-cargo> --output <audit-json>
```

MaiChat supplies account login, model route, supplier credentials and refresh.
The entry never chooses Codex/ChatGPT login, auth.json, its account keyring or
login-environment model credentials. MCP server authorization is separate.
No model proxy or Agent service process is introduced by this native entry.

Current native adapter exposes session startup, text send, session interrupt and
shutdown and original paginated history. Approval/question/tool-detail bindings and product UI backend
selection remain ongoing work. Target runtime behavior, native packaging,
permissions/tool execution and actual device/UI acceptance are separate checks;
source presence and dependency audit do not establish those results.
