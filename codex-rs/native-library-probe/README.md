# Codex native library build probe

[中文构建、签名与真机部署](../../docs/native-library-build.md) ·
[测试 App 代码说明](../../docs/ios-native-test-app.md)

This experimental crate tests whether the **real app-server backend** can be
linked into a native library. Its exported runner references app-server, rather
than only exporting a version constant. It is not a production embedding SDK.

## Build

Use the Rust version pinned in `../rust-toolchain.toml`. Install target standard
libraries before building. Apple targets require Xcode SDKs; Android requires an
NDK and `ANDROID_NDK_HOME` (or `ANDROID_NDK_ROOT`).

From `codex-rs`, run:

```sh
python3 native-library-probe/build.py macos ios ios-dylib android
```

The script builds ARM64 macOS `.dylib`, iOS device/simulator `.a`, and Android
`.so` artifacts using the `dev-small` profile. Logs and a JSON status summary are
written to `target/native-library-probe-logs/`. `ios-dylib` also tests the final
iOS native link; `ios-sim` is available as a separate optional target. iOS builds
default to deployment target 17.0 (override `IPHONEOS_DEPLOYMENT_TARGET` if needed).
Android uses API 28, vendored OpenSSL, and the selected NDK's compiler, archiver,
and ranlib rather than mixing tools from other installed NDK versions. Its ELF
load segments use 16 KiB alignment.
This is a feasibility build, not a
release-size or performance benchmark. The script attempts each platform even
when an earlier platform fails; any failure gives a nonzero exit status.

An equivalent individual build is:

```sh
cargo rustc --locked -p codex-native-library-probe --lib \
  --profile dev-small --target aarch64-apple-darwin --crate-type cdylib
```

For Apple distribution, successful device and simulator static libraries can
subsequently be packaged with the header using `xcodebuild -create-xcframework`.
An iOS `.so` is not the artifact format used here.

## C ABI

See `include/codex_native_probe.h`:

- `codex_native_probe_abi_version()` returns 1 and does not start Codex.
- `codex_native_probe_run_stdio()` starts the backend and **blocks**, consuming
  the host process's stdin/stdout for app-server RPC. Call once, on a dedicated
  thread outside a Tokio runtime. Set `CODEX_HOME` before launching the host and
  set `CODEX_NATIVE_PROBE_EXECUTABLE` to an absolute Codex executable path for
  helper modes. The backend currently requires this path even for startup.
  Return codes are 0 (graceful), 1 (runtime/I/O error), 2 (caught panic), and 3
  (forced shutdown requested).

The probe disables installation of app-server's shutdown signal handler, but it
does not isolate all process-global state. It does not install command/sandbox
helper executables or provide an in-memory GUI event API. Native linking alone
does not prove that filesystem, shell, sandbox, credential, or MCP operations
work on a mobile OS. No model calls are required for the build experiment.

## Client identity

An embedding app can report its own product identity instead of the Codex one.
The probe sets these before starting the backend:

| Variable | Effect | Default |
| --- | --- | --- |
| `CODEX_ORIGINATOR` | Process originator, also the User-Agent prefix | `codex_cli_rs` |
| `CODEX_USER_AGENT` | Replaces the generated User-Agent entirely | `<originator>/<version> (<os>; <arch>)` |
| `CODEX_SEND_CODEX_HEADERS` | `0`/`false`/`no`/`off` omits the `x-codex-*` negotiation headers and the turn-metadata payload | send them |

In-process embedders can call
`codex_login::default_client::set_codex_headers_enabled(false)` instead; an explicit
call wins over the environment variable. Codex-only headers that remain outside this
switch (`x-openai-subagent` in the subagent path, server-driven
`x-codex-safety-buffering-*`, WebSocket-only `OpenAI-Beta`) are listed in
[the Chinese build notes](../../docs/native-library-build.md#客户端身份与请求头).

## Verified results (2026-12-09)

Built on an ARM64 Mac with Rust 1.99.1, Xcode 27.1, and Android NDK
27.3.13750724. All artifacts contain the real app-server execution path.

| Platform | Target | Result | Artifact under `../target/` |
| --- | --- | --- | --- |
| macOS ARM64 | `aarch64-apple-darwin` | Dynamic link passed | `aarch64-apple-darwin/dev-small/libcodex_native_probe.dylib` |
| iOS device ARM64, iOS 17.0 minimum | `aarch64-apple-ios` | Static archive and dynamic link passed | `aarch64-apple-ios/dev-small/libcodex_native_probe.a` and `.dylib` |
| Android ARM64, API 28 | `aarch64-linux-android` | Shared-library link passed | `aarch64-linux-android/dev-small/libcodex_native_probe.so` |

macOS verification also loaded the dylib through C FFI, checked ABI version 1,
started the actual backend in a host process, completed `initialize` / `initialized`
with an isolated temporary `CODEX_HOME`, and observed a graceful exit (code 0).
This did not execute a model turn or exercise command/sandbox helper modes.

Both Apple dylibs export the two declared C entry points. The iOS Mach-O build
version records platform iOS and minimum OS 17.0. The Android ELF is AArch64 and
exports the same entry points; dynamic dependencies are `libdl.so`, `libm.so`,
and `libc.so`.

The artifacts use the **unoptimized** `dev-small` profile: Apple dylibs are about
293–295 MiB each, the iOS static archive about 1.67 GiB, and the Android shared
library about 303 MiB. These sizes are not release-size measurements. The Apple
linker emitted a nonfatal warning about the exception-unwind section size.

### Changes needed for this experiment

- Added this C ABI build probe and its reproducible build script.
- Restricted MXC's normal dependency to Windows while keeping it available to
  portable policy unit tests. The upstream MXC runtime only configures desktop
  targets. All 21 `codex-mxc-sandbox` library tests passed on macOS after this
  dependency change.
- Enabled vendored OpenSSL for the Android probe and selected compiler, archiver,
  and ranlib from the same NDK. An older NDK on the host PATH otherwise supplied
  a crashing ranlib.
- Set a consistent iOS deployment target. The initial default iOS 10.0 link
  could not resolve `___chkstk_darwin` used by newer native objects.

Rust was installed under `/tmp/codex-native-toolchain/` for this experiment;
the system Homebrew Rust selection was not changed. Final format, C-header
syntax, and patch whitespace checks passed.

### Scope and evidence

The initial build experiment did not exercise on-device execution or app
packaging. A subsequent [iOS test app](ios-test-app/README.md) now packages and
development-signs the framework and runs it on the connected physical iPhone.
Library loading, backend startup, isolated configuration, thread creation, and
delivery of a Responses API request were verified there. The supplied key's
organization rejected Codex usage, so the two-turn model conversation remains
blocked by that server policy; see the device report for the exact error.
An earlier iOS test version included an independent URLSession Responses control
client, which completed two real turns on the same phone, key, Base URL, and
requested model. That control implementation has now been removed. The current
app exclusively tests the Codex library and reads embedded local Swift settings.
The historical control result does not count as a Codex-library conversation pass.

Android on-device execution, iOS Simulator and Intel Mac builds, JNI bindings,
AAR packaging, distribution signing, and release optimization remain untested.
The runtime still requires an executable path for helper modes; the iOS host
does not implement those modes. The probe entry uses host stdin/stdout.

Evidence is retained in:

- [Build status and exact commands](../target/native-library-probe-logs/results.json)
- [macOS startup smoke result](../target/native-library-probe-logs/macos-smoke.json)
- [MXC unit tests](../target/native-library-probe-logs/mxc-sandbox-tests.log)
- [macOS build log](../target/native-library-probe-logs/macos.log)
- [iOS static build log](../target/native-library-probe-logs/ios.log)
- [iOS dynamic link log](../target/native-library-probe-logs/ios-dylib.log)
- [Android build log](../target/native-library-probe-logs/android.log)
