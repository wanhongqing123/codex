# CodexAgent

Independent in-process Codex Agent module for MaiChat, beside `MaiAgent/` and
`MaiChat/`. The parent repository pins this module with a Git submodule commit.
The maintained branch is `wanhongqing123/codex:maichat/agent`.

The module contains the retained original Codex core, model/tool/history/MCP
implementation and the `codex-rs/maichat-agent` host entry. CLI, TUI, app-server
frontends and their unneeded packages are physically omitted from this tree;
necessary shared protocol types and test-support packages remain.

MaiChat owns the UI, account login, supplier/model configuration and live
credential callbacks. There is no Codex/ChatGPT login fallback or separate Agent
server. A small original executor helper provides filesystem/patch/sandbox
re-entry only. It owns no Agent, account or model.

## Checkout and build

From the parent repository:

```sh
git submodule update --init CodexAgent
cmake --build <existing-desktop-build> --target maichat
```

From this module (pinned Rust1.99.1 toolchain):

```sh
cd codex-rs
cargo build --offline --locked --release -p codex-maichat-agent --lib --bin maichat-codex-helper
cargo test --offline --locked -p codex-maichat-agent --profile dev-small
python3 maichat-agent/audit.py --output <owned-report.json>
```

The existing locked external crate sources are in `codex-rs/rust-vendor`, so a
clean module checkout can resolve without downloading dependency crates. Rust
and the native platform toolchain must be installed separately. No dependency
submodules or alternate Agent execution core are added.

`MAI_UPSTREAM.json` records original source-base hashes and transformations;
`MAI_CRATES.json` records dependency versions/licenses/checksums. The actual
module version is the Git commit pinned by the parent, not the source-base ID.
Keep upstream `LICENSE`, `NOTICE` and retained component notices. See
`codex-rs/maichat-agent/README.md` for the host API and verification boundaries.

The portable C++ host interface is in [`cpp/`](cpp/README.md). It owns runtime
lifecycle, bounded event delivery and host credential callbacks without Qt;
platform adapters supply loading and event-loop scheduling.
