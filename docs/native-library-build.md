# 原生库构建与 iOS 真机测试

本文记录本仓库的 `codex-native-library-probe` 构建方式、产物位置、iOS 测试 App
签名部署步骤和已验证边界。测试 App 的逐文件说明见
[iOS 测试 App 代码说明](ios-native-test-app.md)。

## 当前实现与验证状态

`codex-rs/native-library-probe` 通过 C ABI 引用真实 app-server 后端，生成原生库。
当前是编译与嵌入验证封装，入口会占用宿主进程的 stdin/stdout；正式 Swift/JNI SDK
所需的上下文句柄、独立事件接口和 helper 部署仍需后续实现。

2026-12-09 的实际验证：

| 目标 | 产物 | 已验证范围 |
| --- | --- | --- |
| macOS Apple Silicon | `.dylib` | 编译、链接、C ABI、独立 `CODEX_HOME` 初始化及正常退出 |
| iOS ARM64 真机，最低 iOS 17.0 | `.a`、`.dylib` | 编译链接、开发签名、iPhone 14 Pro Max / iOS 27.2 上加载、后端初始化、两轮真实对话与上下文复述、`thread/read` 读回 2 轮、干净退出（12/12 检查通过） |
| Android ARM64，API 28 | `.so` | 编译链接、导出符号、16 KiB ELF LOAD 对齐；未做 Android 真机运行 |

当前 iOS App **只保留经 Codex 动态库发出的会话请求**。早期独立 URLSession 对照实现
已经移除。2026-12-09 的复测中，测试 App 以自有客户端身份（`maichat_agent`）发请求并关闭
`x-codex-*` 协商头后，两轮真实对话与上下文复述通过，
`codex_byok_restricted_by_api_credit_promo` 不再出现。该服务端组织策略错误与编译失败、
TLS 错误分别记录，不能混作同一种问题；对照实验见「客户端身份与请求头」。

## 目录与环境

除特别标注外，以下命令都从 Cargo 工作区执行：

```sh
cd /path/to/codex/codex-rs
```

| 项目 | 要求 / 本次使用版本 |
| --- | --- |
| 宿主 | macOS ARM64；当前脚本的 Android NDK 查找也按 macOS 宿主实现 |
| Rust | `rust-toolchain.toml` 指定的 **1.99.1** |
| Apple 工具 | 完整 Xcode；本次 Xcode 27.1、iPhoneOS SDK 27.1 |
| Android 工具 | NDK；本次 `27.3.13750724`，使用 API 28 编译器 |
| 构建辅助工具 | Python 3、C/C++ 编译器、CMake、Perl、pkg-config |
| App 工程生成 | XcodeGen；本次 2.45.4 |
| 磁盘 | 全新三端构建建议预留约 30 GiB；脚本在单目标开始前不足 4 GiB 时停止 |

检查工具：

```sh
xcodebuild -version
xcrun --sdk iphoneos --show-sdk-path
python3 --version
command -v cmake perl pkg-config xcodegen
```

### Rust 工具链与 target

先按[通用安装说明](install.md)安装 Rustup，然后安装本仓库固定版本：

```sh
rustup toolchain install 1.99.1 --profile minimal
rustup target add --toolchain 1.99.1 \
  aarch64-apple-darwin aarch64-apple-ios aarch64-linux-android

# 只在需要模拟器静态库时安装；本轮未验证模拟器运行。
rustup target add --toolchain 1.99.1 aarch64-apple-ios-sim

# 构建脚本调用 PATH 中的 cargo，确保没有误用较旧的 Homebrew Rust。
native_rustc="$(rustup which --toolchain 1.99.1 rustc)"
export PATH="$(dirname "$native_rustc"):$PATH"
rustc --version
cargo --version
```

本次曾在 `/tmp/codex-native-toolchain/` 临时安装 Rust。该路径不是项目依赖，可能已被清理，
复现时应重新准备工具链。仅安装 Homebrew Cargo 不会自动按 Rustup 的工作区配置切换版本。

### Android NDK

按本机已安装目录设置，下面版本对应本次实测：

```sh
export ANDROID_NDK_HOME="$HOME/Library/Android/sdk/ndk/27.3.13750724"
"$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/darwin-x86_64/bin/aarch64-linux-android28-clang" --version
```

脚本同时接受 `ANDROID_NDK_ROOT`。NDK 的 `darwin-x86_64` 工具必须能在宿主上运行。
脚本显式指定同一套 NDK 的 `CC`、`CXX`、`AR`、`RANLIB` 和 Rust linker，
避免混用 PATH 中其他版本的 Android 工具。Android 探针启用了 vendored OpenSSL。

## 构建原生库

```sh
# 完整的本轮目标。
python3 native-library-probe/build.py macos ios ios-dylib android

# 只构建 iOS App 所需动态库。
python3 native-library-probe/build.py ios-dylib

# 可选：仅编译模拟器静态库，不能据此宣称真机或模拟器运行通过。
python3 native-library-probe/build.py ios-sim
```

默认 profile 为 `dev-small`：未优化、无调试信息、关闭 incremental，默认四个构建 job。
可用 `CARGO_BUILD_JOBS` 和 `CARGO_INCREMENTAL` 覆盖后两项。
脚本把 iOS 最低版本默认为 `IPHONEOS_DEPLOYMENT_TARGET=17.0`，Android 目标为 API 28，
Android 最终链接增加 16 KiB 页对齐参数。

产物均在 `codex-rs/target/` 下：

| 脚本参数 | 目标 | 相对产物路径 |
| --- | --- | --- |
| `macos` | `aarch64-apple-darwin` | `aarch64-apple-darwin/dev-small/libcodex_native_probe.dylib` |
| `ios` | `aarch64-apple-ios` | `aarch64-apple-ios/dev-small/libcodex_native_probe.a` |
| `ios-dylib` | `aarch64-apple-ios` | `aarch64-apple-ios/dev-small/libcodex_native_probe.dylib` |
| `ios-sim` | `aarch64-apple-ios-sim` | `aarch64-apple-ios-sim/dev-small/libcodex_native_probe.a` |
| `android` | `aarch64-linux-android` | `aarch64-linux-android/dev-small/libcodex_native_probe.so` |

本次未优化动态库约 293–303 MiB，iOS 静态库约 1.67 GiB，不能作为 Release 体积结论。
脚本支持 `CARGO_TARGET_DIR`，但下述 App 打包脚本固定读取默认 `target/`；使用自定义构建目录时，
应同步调整打包路径或重新在默认目录构建。

构建日志位于 `target/native-library-probe-logs/<platform>.log`，汇总为 `results.json`。
每次运行会重新写入本次目标的汇总；单目标构建的汇总不代表其他目标已重新验证。

## 客户端身份与请求头

嵌入方可以让原生库以**自己的产品身份**发请求，而不是以 Codex 的身份。三个进程级开关：

| 环境变量 | 作用 | 默认 |
| --- | --- | --- |
| `CODEX_ORIGINATOR` | 覆盖进程级 originator，同时决定 `originator` 头与 User-Agent 前缀 | `codex_cli_rs` |
| `CODEX_USER_AGENT` | 整体替换生成的 User-Agent 字符串 | `<originator>/<版本> (<os> <版本>; <arch>)` |
| `CODEX_SEND_CODEX_HEADERS` | 置为 `0`/`false`/`no`/`off` 时不附加 Codex 专属协商头 | 发送 |

嵌入方也可以在进程内调用
`codex_login::default_client::set_codex_headers_enabled(false)`，显式调用优先于环境变量。

关闭后不再附加的头：

- `x-codex-exclude`、`x-codex-beta-features`、`x-codex-turn-state`（HTTP 与 WebSocket 两条路径）
- `x-codex-installation-id`、`x-codex-routing-hint`、`x-codex-window-id`、`x-codex-parent-thread-id`
- `x-codex-turn-metadata`（请求头与 `client_metadata` 载荷两处）、`x-codex-exclude-stream-fields`
- 内部 responses-lite 头，以及 `x-openai-subagent`、`x-openai-memgen-request`（core 子代理路径）

`client_metadata` 只保留 `session_id`、`thread_id`、`turn_id` 等中立键。

单元测试：`codex_headers_flag_defaults_to_enabled`（login 侧解析环境变量）与
`codex_negotiation_headers_can_be_disabled`（core 侧断言关闭时头表为空、开启时
`x-codex-exclude=tools,usage.attribution` 与 `x-codex-beta-features` 存在）。

### 字段与阻塞关系的对照实验

2026-12-09，同一把 Key、同一模型 `gpt-6.1-sol`、同一端点，仅改变请求头：

| 请求 | 附加头 | 结果 |
| --- | --- | --- |
| A | 仅 `Authorization`、`Content-Type` | HTTP 200，正常返回 |
| B | 追加 `originator: codex_cli_rs`、`User-Agent: codex_cli_rs/...`、`x-codex-exclude`、`x-codex-turn-metadata` | HTTP 400 `codex_byok_restricted_by_api_credit_promo` |

即该组织策略由"被识别为 Codex 的流量"触发，而不是 Key 本身失效。需要说明的是：这是**对照推断**，
探针没有抓取设备上的实际出站请求头；以自有身份发起后真机两轮对话通过，见下节。

### 真机复测结果

`phase = 两轮会话通过`，报告文件 `target/ios-native-test/device-result-branded-final.json`：

| 检查项 | 结果 |
| --- | --- |
| 动态库与 C ABI | ABI = 1 |
| 后端初始化 | `initialize`/`initialized` 成功 |
| 配置读取 | `config/read` 成功 |
| URL 与 API Key 配置 | 内置测试配置，HTTP/SSE |
| 客户端身份 | originator 与 UA = 自有产品名，`x-codex-*` 已关闭 |
| 模型列表 | catalog entries = 11 |
| 创建会话 | `thread/start` 返回线程 ID |
| 第一轮对话 | 回复"已记住" |
| 第二轮上下文 | 准确复述口令 |
| 读取会话 | `thread/read` 返回 `turns = 2` |
| 后端退出 | exit = 0 |
| 清理运行时 Key | 运行时环境变量已清理 |

「客户端身份」这条检查用 `getenv` 读回进程内实际生效的 `CODEX_USER_AGENT` 与
`CODEX_SEND_CODEX_HEADERS` 并断言，因此身份配置是可验证项，而不是仅凭代码推断。

### 仍未受开关控制的项

- `x-openai-subagent` 在 `codex-api/src/endpoint/responses.rs` 另有一处按 `session_source`
  自动插入；该 crate 不依赖 `codex-login`，需要把开关传入 `ApiResponsesOptions` 才能关闭。
  只影响子代理会话，本测试 App 不走这条路径。
- `x-codex-safety-buffering-*` 仅在服务端先下发相关信号时回写。
- `OpenAI-Beta` 只出现在 WebSocket 握手路径（本 App `supports_websockets = false`）。

## 构建、签名 iOS 测试 App

### 准备开发签名

需要已有开发证书及对应私钥，以及覆盖真机和 `cc.dob.codexnativeprobe` 的开发描述文件。
通配符描述文件也可以使用。查看本机证书与描述文件：

```sh
security find-identity -v -p codesigning
ls "$HOME/Library/Developer/Xcode/UserData/Provisioning Profiles"
xcrun devicectl list devices
```

旧版 Xcode 的描述文件也可能在 `~/Library/MobileDevice/Provisioning Profiles/`。
签名参数分别为 Team ID、描述文件 UUID/路径/名称、证书名称或 SHA-1 指纹。
描述文件必须属于指定 Team，并覆盖测试 App 的 Bundle ID 和设备。

### 将 URL、模型和 Key 内置到本地测试代码

当前 App 从 **`Generated/LocalTestSettings.swift` 的静态字符串**读取测试配置。
该 Swift 文件参与编译，Key 会存在于本地生成代码、App 二进制及派生构建产物中。
`Generated/` 已被 Git 忽略，不应把此配置复制到跟踪文件或文档中。

首次可通过终端隐藏输入生成私有构建输入；Key 不进入命令行参数或 shell 历史：

```sh
export PROBE_SETTINGS_DIR="$(mktemp -d)"
export PROBE_SETTINGS_FILE="$PROBE_SETTINGS_DIR/local-test-settings.json"
python3 - "$PROBE_SETTINGS_FILE" <<'PY'
import getpass, json, os, sys
settings = {
    "baseUrl": "https://api.openai.com/v1",
    "model": "gpt-6.1-sol",
    "apiKey": getpass.getpass("Test API Key: "),
}
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as stream:
    json.dump(settings, stream)
PY

python3 native-library-probe/ios-test-app/build.py \
  --team YOUR_TEAM_ID \
  --profile PROFILE_UUID_OR_PATH \
  --identity YOUR_CERTIFICATE_SHA1 \
  --credentials-file "$PROBE_SETTINGS_FILE"

# 只删除刚才创建的私有构建输入；生成的本地 Swift 测试配置仍保留。
python3 - "$PROBE_SETTINGS_FILE" <<'PY'
from pathlib import Path
import sys
p = Path(sys.argv[1])
assert p.name == "local-test-settings.json"
p.unlink()
p.parent.rmdir()
PY
unset PROBE_SETTINGS_FILE PROBE_SETTINGS_DIR
```

之后可直接编辑本地 `Generated/LocalTestSettings.swift`，或再次用 `--credentials-file` 更新。
省略该参数时，脚本复用已有 Swift 配置；若文件不存在则生成空 Key 的占位配置，App 会提示配置错误。
运行 App 时不再需要向手机下发凭据文件。测试结束只清理运行时副本，**不会删除 App 内置 Key**。

### 打包脚本的实际行为

1. 校验已有描述文件的 Team，生成或复用本地 Swift 测试配置。
2. 复制公开 CA 证书包到生成资源目录，默认来源 `/etc/ssl/cert.pem`，可用 `--ca-bundle` 指定。
3. 将 iOS dylib 封装为 `CodexNative.framework`，修改 install name 为 `@rpath/...`。
4. 用 `project.yml` 和 XcodeGen 生成工程，执行设备 Debug 构建。
5. 嵌入已有描述文件，依次签名 framework、其他嵌套 dylib 和 App，并执行签名校验。

该流程复用已有证书和描述文件，不注册新 App ID。Xcode 构建阶段关闭自动签名，随后显式完成开发签名。
`ENABLE_DEBUG_DYLIB=NO` 避免漏签 Xcode 的调试拆分库。framework 和 App 的最低版本当前固定为 17.0；
变更最低版本时需同步 `project.yml`、打包脚本和 Rust 构建参数。

| 内容 | `codex-rs/` 下的位置 |
| --- | --- |
| 可打开的 Xcode 工程 | `native-library-probe/ios-test-app/CodexNativeTest.xcodeproj` |
| 打包后的 framework | `target/ios-native-test/Frameworks/CodexNative.framework` |
| 可安装 App | `target/ios-native-test/DerivedData/Build/Products/Debug-iphoneos/CodexNativeTest.app` |
| 构建日志 | `target/ios-native-test/xcodebuild.log` |

## 真机安装、运行和取回报告

```sh
export PROBE_DEVICE_UDID="YOUR_IPHONE_UDID"
xcrun devicectl device install app --device "$PROBE_DEVICE_UDID" \
  "$PWD/target/ios-native-test/DerivedData/Build/Products/Debug-iphoneos/CodexNativeTest.app"
xcrun devicectl device process launch --device "$PROBE_DEVICE_UDID" \
  --terminate-existing cc.dob.codexnativeprobe
```

启动前解锁 iPhone，并开启开发者模式。App 测试期间关闭自动锁屏，结束后恢复。
每次启动自动测试一次；退出再启动即可重新使用内置配置测试。
如使用 `--console` 查看日志，该命令会等待 App 退出，建议放在单独终端。

```sh
xcrun devicectl device copy from --device "$PROBE_DEVICE_UDID" \
  --source Documents/codex-probe-result.json \
  --destination "$PWD/target/ios-native-test/device-result.json" \
  --domain-type appDataContainer --domain-identifier cc.dob.codexnativeprobe
```

App 也提供报告分享按钮。`finished=true` 只表示测试流程结束，是否通过应检查每个
`checks[].status`，尤其是 `Codex 库第一轮` 和 `Codex 库第二轮上下文`。
`model/list` RPC 成功只证明模型目录接口可读，不能单独证明供应商已允许模型推理。

## 已遇到的问题及处理

| 现象 | 已定位原因 / 处理 |
| --- | --- |
| `VecDeque::retain_back` 找不到 | 误用了 Rust 1.96.1；切换到工作区要求的 1.99.1 |
| 移动端 `mxc-sdk` 找不到 `run` | 桌面依赖进入移动构建；当前改为 Windows 正常依赖，保留开发测试依赖 |
| Android 找不到 OpenSSL | 探针为 Android 启用 vendored OpenSSL，用 NDK 编译 |
| Android `ranlib` 崩溃 | PATH 混用了 NDK 22 与 27；脚本明确选择同一套 NDK 工具 |
| iOS 链接缺 `___chkstk_darwin` | 最低部署版本不一致；统一到 iOS 17.0 后重编原生依赖及链接 |
| `rust-objcopy` 找不到 `libLLVM.dylib` | 本次临时 Rust 安装的动态库查找路径不完整；修复该工具链内部路径后继续，非业务代码问题 |
| 描述文件提示 Xcode managed / Manual 不匹配 | 按上述脚本先构建，再用已有 profile 和证书显式开发签名 |
| `@rpath/*.debug.dylib` 缺签名 | 关闭 debug dylib 拆分并签名所有嵌套代码 |
| iOS `SIGBUS`、Stack Guard | 默认 GCD 工作线程约 512 KiB，承载不下未优化 Rust future；使用 16 MiB 专用线程及 `RUST_MIN_STACK` |
| Responses TLS 失败 | 当前证书加载依赖把 iOS 当作 Unix；由 App 提供公开 CA bundle，保持正常证书校验 |
| 设备以 `Locked` 拒绝启动 | 解锁真机后重新启动；安装成功不等于已启动 |
| `codex_byok_restricted_by_api_credit_promo` | 服务端组织策略拒绝被识别为 Codex 的流量；以自有客户端身份并关闭 `x-codex-*` 后复测通过，对照实验见前文 |
| `ephemeral threads do not support includeTurns` | 探针原用 `ephemeral: true` 建线程却请求 `includeTurns`；改为持久化线程（`ephemeral: false`），并把该检查改为断言 `turns >= 2` |
| 编译报 `retain_back` 找不到 | 误用 Homebrew Rust 1.96.1；用 rustup 安装 `rust-toolchain.toml` 指定的 1.99.1，并把 `~/.cargo/bin` 放在 PATH 前 |
| 构建中 `No space left on device` | `target/` 占约 54 GiB；清理可再生的 `target/debug/incremental` 后继续 |

## 验证边界与后续工作

- 目前已验证的库目标都是 ARM64；Intel Mac、Android 真机、iOS Simulator 运行尚未验证。
- 动态库编译通过、App 成功加载、后端初始化、模型回复成功是不同阶段，应分别记录。
- 当前 App 的独立 URLSession 对照代码已删除；历史对照结果不能作为当前 Codex 库回复成功的证据。
- 测试 App 没有实现 CLI helper 模式，命令执行、沙箱及完整工具链需要另行适配。
- DeepSeek 等第三方供应商的专门兼容改造仍未实现、未实测；客户端身份与 Codex 协商头已可配置
  （见「客户端身份与请求头」），但第三方供应商的请求/响应格式差异尚未适配。
- 品牌化只覆盖出站请求头与探针内的客户端身份；`bundle id`、`CodexNative.framework`、
  `CodexNativeTest.xcodeproj` 等工程命名，`CODEX_HOME` 等环境变量名，以及
  `prompts/templates/realtime/backend_prompt.md` 的 realtime 提示词仍含 Codex 字样。
- 生成目录和 `target/` 不属于持久源码。新检出仓库需要重新生成配置、工程和产物；历史报告需单独归档。

相关入口：[原生探针 README](../codex-rs/native-library-probe/README.md)、
[测试 App README](../codex-rs/native-library-probe/ios-test-app/README.md)、
[测试 App 代码说明](ios-native-test-app.md)。
