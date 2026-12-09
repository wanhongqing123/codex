# iOS Codex 动态库测试 App

当前 App 只保留真实 Codex 动态库调用路径。独立 URLSession Responses 对照代码已删除。
所有会话由 App 进程内的 `CodexNative.framework` 发起，使用 Responses HTTP/SSE。

## 文档入口

- [原生库构建、开发签名和真机部署](../../../docs/native-library-build.md)：固定工具链、三端产物、App 打包签名、安装和排障。
- [测试 App 代码说明](../../../docs/ios-native-test-app.md)：逐文件职责、C ABI、线程与管道、两轮会话及报告格式。

## 本地内置测试配置

URL、模型和 Key 写在 `Generated/LocalTestSettings.swift` 的静态字符串中，并编译进 App。
该文件由构建脚本生成，权限为 0600，`Generated/` 已加入 Git 忽略。
运行时不再需要向手机复制凭据文件；每次启动会自动使用内置配置。

在本目录构建：

```sh
python3 build.py --team YOUR_TEAM_ID --profile PROFILE_UUID_OR_PATH \
  --identity YOUR_CERTIFICATE_SHA1 --credentials-file /private/path/local-test-settings.json
```

私有输入 JSON 包含 `baseUrl`、`model`、`apiKey`。首次输入和安全清理的完整命令见构建文档。
后续省略 `--credentials-file` 会复用已有本地 Swift 配置；也可以直接编辑该文件后重编。
Key 会保留在本地生成源码和 App 二进制中，结束时清理的只是运行时副本；这是本地测试模式。

## 测试内容与结果

一次启动依次验证动态库加载、ABI、独立 `CODEX_HOME`、初始化、配置及目录 RPC、
创建 ephemeral 会话、两轮随机口令记忆、读取会话和退出。报告位于
`Documents/codex-probe-result.json`，可从界面分享或使用 devicectl 取回。

真机已验证 framework 加载、后端初始化、创建会话和请求到达服务端。
此前测试 Key 的 Codex 请求返回 `codex_byok_restricted_by_api_credit_promo`；
完整 Codex 两轮对话仍未通过。早期独立 API 对照的成功属于历史记录，不计入当前路径。

当前不实现 CLI helper 模式，命令执行、沙箱和完整工具能力未验收。
主要构建与真机证据保存在 `../../target/ios-native-test/`，该目录不是持久跟踪源码。
