# iOS 测试 App 代码说明

构建、开发签名、安装及报告取回命令见[原生库构建与 iOS 真机测试](native-library-build.md)。
本文件说明当前代码的职责和执行流程。

## 当前只有 Codex 库路径

独立 URLSession Responses 对照实现已删除。当前所有会话请求都经过同一进程中加载的
`CodexNative.framework`，由 Rust Codex 后端发送供应商请求。

```mermaid
flowchart TD
    UI[SwiftUI 界面] --> Model[ProbeModel：测试状态与会话流程]
    Settings[本地生成的 LocalTestSettings.swift] --> Model
    Model --> Bridge[NativeBackend：C ABI 与 JSONL 管道]
    Bridge -->|dlopen / dlsym| Lib[CodexNative.framework]
    Bridge <-->|同进程 stdin/stdout 管道| Runtime[Rust app-server 运行时]
    Lib --> Runtime
    Runtime <-->|Responses HTTP / SSE| API[配置的供应商 API]
```

这里没有另起一个 app-server 服务进程。专用工作线程调用 C ABI，库在 App 进程内创建 Tokio runtime。
外部命令所需 helper 是另一项能力，当前 App 未实现该 helper 模式。

## 文件职责

所有路径相对于 `codex-rs/native-library-probe/`：

| 文件 | 职责 |
| --- | --- |
| [`src/lib.rs`](../codex-rs/native-library-probe/src/lib.rs) | C ABI 入口、Tokio runtime、真实 app-server 启动及退出码 |
| [`include/codex_native_probe.h`](../codex-rs/native-library-probe/include/codex_native_probe.h) | 两个 C 导出函数的声明 |
| [`ios-test-app/project.yml`](../codex-rs/native-library-probe/ios-test-app/project.yml) | 可复现 XcodeGen 工程定义、资源和 framework 嵌入配置 |
| [`ios-test-app/build.py`](../codex-rs/native-library-probe/ios-test-app/build.py) | 本地配置代码生成、公开 CA 资源、framework 封装、Xcode 构建与开发签名 |
| `ios-test-app/Generated/LocalTestSettings.swift` | Git 忽略的本地 Swift 配置代码，静态保存 URL、模型和测试 Key，并参与编译 |
| [`Sources/CodexNativeTestApp.swift`](../codex-rs/native-library-probe/ios-test-app/Sources/CodexNativeTestApp.swift) | 显示检查项、阶段、回复和分享报告按钮 |
| [`Sources/ProbeModel.swift`](../codex-rs/native-library-probe/ios-test-app/Sources/ProbeModel.swift) | 顺序运行检查、构造 RPC、判断两轮上下文是否正确、保存脱敏报告 |
| [`Sources/NativeBackend.swift`](../codex-rs/native-library-probe/ios-test-app/Sources/NativeBackend.swift) | 加载动态库、重定向标准流、请求 ID 配对、通知分发和后端退出 |

表中 `Sources/` 属于 `ios-test-app/`。`Generated/`、生成的 `.xcodeproj` 和 `target/`
均由构建生成；不将测试 Key 放入跟踪源码。

## 启动与配置：`ProbeModel.run()`

`ProbeModel` 在 MainActor 上维护 `phase`、`checks`、`chat`、`events` 和 `finished`。
SwiftUI 的 `.task` 调用 `run()`；`started` 保证一次 App 启动只运行一次。

准备阶段：

1. 在 App 沙箱建立 `Library/Application Support/CodexProbe` 和 `Documents/CodexWorkspace`。
2. 从 `LocalTestSettings` 读取已编译进 App 的 URL、模型、Key，验证 URL 和非空 Key。
3. 将 `CODEX_HOME` 指向上述独立目录，工作目录切换到 `CodexWorkspace`。
4. 设置 `RUST_MIN_STACK=16777216`，并将公开 CA bundle 路径交给 `SSL_CERT_FILE` / `CODEX_CA_CERTIFICATE`。
5. 将 Key 复制到专用运行时环境变量 `CODEX_IOS_TEST_API_KEY`，写入不含 Key 的 provider 配置。

生成的 provider 配置形态如下，具体 URL、模型来自本地设置：

```toml
cli_auth_credentials_store = "file"
model_provider = "ios_api"
model = "gpt-6.1-sol"

[model_providers.ios_api]
name = "iOS API Test"
base_url = "https://api.openai.com/v1"
env_key = "CODEX_IOS_TEST_API_KEY"
wire_api = "responses"
supports_websockets = false
```

API 请求由 Codex 库构造，协议是 Responses HTTP/SSE。App 不再从 Documents 读取下发的 Key 文件；
为兼容旧测试安装，启动时会删除遗留的 `probe-credentials.json`。
`CODEX_HOME` 与项目工作目录是两个不同概念，均位于当前 App 容器内。

## 动态库与线程：`NativeBackend`

`load()` 使用 `dlopen` 加载 App 的
`Frameworks/CodexNative.framework/CodexNative`，再通过 `dlsym` 获取：

```c
uint32_t codex_native_probe_abi_version(void);
int32_t codex_native_probe_run_stdio(void);
```

先检查 ABI 版本为 1，后调用 runner。runner 是阻塞函数，需要单独线程。
当前使用栈大小为 **16 MiB** 的 Foundation `Thread`，避免默认 GCD 小线程栈导致 Rust future 栈溢出。
`RUST_MIN_STACK` 在 Rust 工作线程创建前设置，使 Tokio 使用的标准线程默认栈预算一致。

runner 在 Rust 中创建 runtime，调用真实的 `run_main_with_transport_options`，关闭自身的
shutdown signal handler 安装；结束时最多等待 runtime 清理两秒。返回码：

| 值 | 含义 |
| --- | --- |
| 0 | 正常退出 |
| 1 | runtime 或 app-server I/O 错误 |
| 2 | `catch_unwind` 捕获到的 Rust panic |
| 3 | 后端请求强制退出，封装层将状态交还宿主 |

这些返回码不能捕获 dyld 加载失败、OS 杀进程或栈溢出等进程级故障。
framework 在 Rust 线程存活期间保持加载。

## 同进程 JSONL 通信

`start()` 创建两根管道，保存原 stdin/stdout，通过 `dup2` 将它们连接到 Rust stdio transport：

```text
Swift writer → 输入管道 → Rust stdin
Swift reader ← 输出管道 ← Rust stdout
```

`NativeBackend` 的串行队列负责 JSON 编码、字节分片重组和 continuation 表：

- `request()` 分配递增 ID，发送一行 JSON，以相同 ID 的 response 恢复调用方。
- 每个 RPC 有超时；默认 30 秒，部分调用显式使用 45 秒。
- 带 `method` 且没有 ID 的消息作为 notification 分发给 `ProbeModel.receive()`。
- 带 ID 的服务端交互请求返回“测试客户端未提供审批处理器”错误，测试程序不会自动批准工具。
- `stop()` 关闭输入管道触发 EOF，等待后端返回，再恢复原 stdin/stdout。

这是验证用的进程级桥接，一次只启动一个后端实例。生产嵌入需要设计独立上下文及事件接口，
避免多个组件同时占用进程标准流和全局环境变量。

## 会话检查顺序

```text
load / ABI 检查
  → initialize
  → initialized 通知
  → config/read
  → 客户端身份检查
  → model/list
  → thread/start
  → turn/start（第一轮）
  → 等待 turn/completed
  → turn/start（同一 threadId 的第二轮）
  → 等待 turn/completed，并检查随机口令
  → thread/read
  → 关闭后端、清理运行时变量
```

`thread/start` 使用 read-only、approvalPolicy=never，并要求模型只进行文字对话。
线程是**持久化**的（`ephemeral: false`）：app-server 明确拒绝在 ephemeral 线程上使用
`includeTurns`，而本 App 要验证历史能落盘并读回，因此启动时在 `CODEX_HOME/sessions/` 下
生成 `rollout-*.jsonl`；重复运行会累积报告与线程记录，按需清理。

第一轮让模型记住随机生成的 `ORBIT-...` 口令，第二轮要求复述；只有实际回复包含相同口令才通过。
`thread/read` + `includeTurns` 之后还会断言返回的 `turns` 数量不少于 2，避免"RPC 没报错就算过"。

「客户端身份」检查在 `config/read` 之后读取进程内实际生效的 `CODEX_USER_AGENT` 与
`CODEX_SEND_CODEX_HEADERS`，断言 UA 等于本 App 的产品身份、协商头开关已关闭；
不满足即判失败。身份与请求头的完整说明见
[原生库构建与 iOS 真机测试](native-library-build.md#客户端身份与请求头)。

`turn()` 区分启动响应与生成结束：启动响应提供 `turn.id`；`turn/completed` 才决定轮次成功与否。
可见文本优先取结束对象的 agent message，缺少时使用累计的 `item/agentMessage/delta`。
当前 UI 在轮次完成后追加回复，不把网络连接关闭或半截文本当成通过。
等待生成超过 120 秒会请求 `turn/interrupt` 并记为失败。

## 报告与凭据生命周期

结果保存在 `Documents/codex-probe-result.json`。检查完成、添加对话以及流程结束时保存快照，
UI 通过 `@Published` 更新。文件保存采用 atomic 写入和设备首次解锁后的文件保护策略。

| 字段 | 含义 |
| --- | --- |
| `phase`、`finished` | 最近保存的阶段及流程是否结束；结束不代表全部通过 |
| `checks` | 每项的 `name`、`status`、`detail` |
| `conversation` | 实际发送的提示词及收到的可见回复；当前 `mode` 为 `Codex 库` |
| `events` | 有界的最近通知方法名列表，不是完整网络抓包 |
| `baseUrl`、`model`、`threadId` | 当前请求配置和会话标识 |
| `credentialsMode` | 当前值为 `embeddedLocalTestSettings` |
| `helperModesTested` | 当前固定为 false |
| `iosVersion`、`timestamp` | 运行系统版本与报告生成时间 |

报告会替换完整 Key 和匹配 `sk-...` 的文本。结束时清空运行时字符串、删除遗留 auth 文件、
退出后端并移除环境变量；**编译进 App 的静态 Key 和本地生成的 Swift 配置仍然存在**。
这是用户指定的本地测试模式，正式分发前需替换凭据供给方式。

## 改动与当前边界

- 修改 URL、模型或测试 Key：编辑本地 `Generated/LocalTestSettings.swift`，或重新提供构建输入后重编。
- 修改界面：`CodexNativeTestApp.swift`；修改测试顺序、断言或报告：`ProbeModel.swift`。
- 修改管道、C ABI 或退出等待：`NativeBackend.swift` 与 Rust `src/lib.rs`。
- 修改包名：同时检查 `project.yml`、`build.py` 的 Bundle ID，以及文档中的 devicectl 命令。
- 当前仍保留 Codex 库原有请求身份与元数据；供应商专门兼容改造尚未实现。
- 已确认的服务端组织限制不能记作 iOS 编译或 TLS 故障，Codex 两轮对话目前仍未通过。
