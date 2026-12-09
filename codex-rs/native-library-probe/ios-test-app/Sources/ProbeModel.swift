import Darwin
import Foundation
import SwiftUI

struct ProbeCheck: Codable, Identifiable {
    var id: String { name }
    let name: String
    let status: String
    let detail: String
}

struct ChatEntry: Codable, Identifiable {
    var id: String { mode + role + text }
    let role: String
    let text: String
    let mode: String

    init(role: String, text: String, mode: String = "原生会话") {
        self.role = role
        self.text = text
        self.mode = mode
    }
}

@MainActor
final class ProbeModel: ObservableObject {
    @Published var phase = "准备真机测试"
    @Published var checks: [ProbeCheck] = []
    @Published var chat: [ChatEntry] = []
    @Published var events: [String] = []
    @Published var finished = false
    @Published var reportURL: URL?
    private var started = false
    private let backend = NativeBackend()
    private var completedTurns: [String: [String: Any]] = [:]
    private var streamedText: [String: String] = [:]
    private var activeStep = "准备目录"
    private var apiKey = ""
    private var modelName = ""
    private var baseURL = "https://api.openai.com/v1"
    private var threadID = ""
    /// Product identity for this embedding. It replaces the default Codex originator and
    /// User-Agent, and switches off the Codex-only negotiation headers on provider requests.
    private let agentIdentity = "maichat_agent"
    private let agentVersion = "0.1.0"

    func run() async {
        guard !started else { return }
        started = true
        UIApplication.shared.isIdleTimerDisabled = true
        defer { UIApplication.shared.isIdleTimerDisabled = false }
        let files = FileManager.default
        let documents = files.urls(for: .documentDirectory, in: .userDomainMask)[0]
        reportURL = documents.appendingPathComponent("codex-probe-result.json")
        let home = files.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0].appendingPathComponent("CodexProbe")
        let workspace = documents.appendingPathComponent("CodexWorkspace")
        var backendStarted = false
        do {
            try files.createDirectory(at: home, withIntermediateDirectories: true)
            try files.createDirectory(at: workspace, withIntermediateDirectories: true)
            chdir(workspace.path)
            setenv("CODEX_HOME", home.path, 1)
            // Tokio's worker builders inherit the Rust standard-library default.
            setenv("RUST_MIN_STACK", "16777216", 1)
            guard let caBundle = Bundle.main.url(forResource: "ca-bundle", withExtension: "pem") else {
                throw ProbeError(message: "Public CA certificate bundle is missing")
            }
            // rustls-native-certs treats iOS as Unix and cannot find Apple's
            // system roots there. Supply a public CA bundle with verification on.
            setenv("SSL_CERT_FILE", caBundle.path, 1)
            setenv("CODEX_CA_CERTIFICATE", caBundle.path, 1)
            // Satisfies the backend's startup path requirement. This app does not
            // implement executable helper modes; no commands are approved here.
            setenv("CODEX_NATIVE_PROBE_EXECUTABLE", Bundle.main.executablePath!, 1)
            unsetenv("OPENAI_API_KEY")
            unsetenv("CODEX_API_KEY")
            // Product branding: this app reports its own identity instead of the Codex one.
            setenv("CODEX_ORIGINATOR", agentIdentity, 1)
            setenv("CODEX_USER_AGENT", "\(agentIdentity)/\(agentVersion) (ios)", 1)
            setenv("CODEX_SEND_CODEX_HEADERS", "0", 1)
            // LocalTestSettings.swift is generated, Git-ignored Swift source.
            // Its values are deliberately embedded in this local test build.
            apiKey = LocalTestSettings.apiKey
            baseURL = LocalTestSettings.baseURL
            modelName = LocalTestSettings.model
            let legacyCredentialFile = documents.appendingPathComponent("probe-credentials.json")
            if files.fileExists(atPath: legacyCredentialFile.path) { try files.removeItem(at: legacyCredentialFile) }
            guard !apiKey.isEmpty else { throw ProbeError(message: "本地测试配置未提供 API Key，请配置 LocalTestSettings.swift 后重新编译") }
            guard let endpoint = URL(string: baseURL), ["https", "http"].contains(endpoint.scheme ?? ""), endpoint.host != nil else {
                throw ProbeError(message: "Invalid API Base URL")
            }
            setenv("CODEX_IOS_TEST_API_KEY", apiKey, 1)
            let config = """
            cli_auth_credentials_store = "file"
            model_provider = "ios_api"
            model = \(tomlString(modelName))
            [model_providers.ios_api]
            name = "iOS API Test"
            base_url = \(tomlString(baseURL))
            env_key = "CODEX_IOS_TEST_API_KEY"
            wire_api = "responses"
            supports_websockets = false

            """
            try config.write(to: home.appendingPathComponent("config.toml"), atomically: true, encoding: .utf8)
            let previousAuth = home.appendingPathComponent("auth.json")
            if files.fileExists(atPath: previousAuth.path) { try files.removeItem(at: previousAuth) }
            backend.onNotification = { [weak self] method, params in
                Task { @MainActor in self?.receive(method, params) }
            }

            activeStep = "动态库与 C ABI"
            phase = activeStep
            save()
            let abi = try backend.load()
            guard abi == 1 else { throw ProbeError(message: "Unexpected ABI version \(abi)") }
            record(activeStep, "passed", "iOS ARM64 framework 已加载，ABI = \(abi)")
            try backend.start()
            backendStarted = true

            activeStep = "后端初始化"
            phase = activeStep
            let initialized = try await backend.request("initialize", ["clientInfo": ["name": agentIdentity, "version": agentVersion], "capabilities": ["experimentalApi": true]])
            guard let serverHome = initialized["codexHome"] as? String,
                  URL(fileURLWithPath: serverHome).resolvingSymlinksInPath() == home.resolvingSymlinksInPath() else {
                throw ProbeError(message: "Backend did not use the app's isolated CODEX_HOME")
            }
            backend.notify("initialized")
            record(activeStep, "passed", "initialize/initialized 成功，使用 App 沙箱内的 CODEX_HOME")

            activeStep = "配置读取"
            phase = activeStep
            _ = try await backend.request("config/read", ["includeLayers": false, "cwd": workspace.path])
            record(activeStep, "passed", "config/read 成功")

            activeStep = "URL 与 API Key 配置"
            phase = activeStep
            record(activeStep, "passed", "\(baseURL) · 使用 App 内置测试配置 · HTTP/SSE")

            activeStep = "客户端身份"
            phase = activeStep
            guard let uaPtr = getenv("CODEX_USER_AGENT"),
                  let headersPtr = getenv("CODEX_SEND_CODEX_HEADERS") else {
                throw ProbeError(message: "产品身份环境变量缺失")
            }
            let expectedUA = "\(agentIdentity)/\(agentVersion) (ios)"
            let uaValue = String(cString: uaPtr)
            let headersValue = String(cString: headersPtr)
            guard uaValue == expectedUA, headersValue == "0" else {
                throw ProbeError(message: "产品身份未生效：UA=\(uaValue)，headers=\(headersValue)")
            }
            record(activeStep, "passed", "originator 与 UA = \(agentIdentity)，x-codex-* 协商头已关闭")

            activeStep = "模型列表"
            phase = activeStep
            let catalog = try await backend.request("model/list", [:], timeout: 45)
            let models = catalog["data"] as? [[String: Any]] ?? []
            record(activeStep, "passed", "模型：\(modelName)，catalog entries = \(models.count)")

            activeStep = "创建会话"
            phase = activeStep
            // A persistent thread is required: app-server rejects `includeTurns` on ephemeral
            // threads, and this probe verifies that the stored turn history can be read back.
            let created = try await backend.request("thread/start", ["cwd": workspace.path, "model": modelName, "modelProvider": "ios_api", "sandbox": "read-only", "approvalPolicy": "never", "ephemeral": false, "developerInstructions": "仅进行简短文字对话，不要调用任何工具。"], timeout: 45)
            guard let thread = created["thread"] as? [String: Any], let id = thread["id"] as? String else {
                throw ProbeError(message: "thread/start did not return a thread ID")
            }
            threadID = id
            record(activeStep, "passed", "thread/start 成功：\(id)")

            let token = "ORBIT-" + UUID().uuidString.prefix(8)
            activeStep = "第一轮对话"
            phase = activeStep
            let first = try await turn("请记住测试口令 \(token)，并且仅回复“已记住”。不要调用工具。")
            guard !first.isEmpty else { throw ProbeError(message: "First turn returned no assistant text") }
            record(activeStep, "passed", first)

            activeStep = "第二轮上下文"
            phase = activeStep
            let second = try await turn("刚才的测试口令是什么？只回复口令，不要调用工具。")
            guard second.contains(token) else { throw ProbeError(message: "上下文校验失败。期望 \(token)，实际 \(second)") }
            record(activeStep, "passed", second)

            activeStep = "读取会话"
            phase = activeStep
            let read = try await backend.request("thread/read", ["threadId": threadID, "includeTurns": true])
            let turns = (read["thread"] as? [String: Any])?["turns"] as? [[String: Any]] ?? []
            guard turns.count >= 2 else {
                throw ProbeError(message: "thread/read 返回轮次不足：\(turns.count)")
            }
            record(activeStep, "passed", "thread/read 成功，turns = \(turns.count)")
        } catch {
            record(activeStep, "failed", error.localizedDescription)
        }

        // Remove the file credential cache even if the RPC failed during shutdown.
        let authFile = home.appendingPathComponent("auth.json")
        if files.fileExists(atPath: authFile.path) { try? files.removeItem(at: authFile) }
        apiKey = ""
        if backendStarted {
            let code = await backend.stop()
            record("后端退出", code == 0 ? "passed" : "failed", code.map { "exit = \($0)" } ?? "等待退出超时")
        }
        unsetenv("CODEX_IOS_TEST_API_KEY")
        record("清理运行时 Key", "passed", "运行时环境变量已清理；本地测试 Key 仍内置于 App")
        finished = true
        let nativePassed = checks.contains { $0.name == "第二轮上下文" && $0.status == "passed" }
        phase = nativePassed ? "两轮会话通过" : "测试完成：存在失败项"
        save()
    }

    private func turn(_ prompt: String) async throws -> String {
        chat.append(ChatEntry(role: "user", text: prompt))
        save()
        let response = try await backend.request("turn/start", ["threadId": threadID, "input": [["type": "text", "text": prompt]]], timeout: 45)
        guard let turn = response["turn"] as? [String: Any], let id = turn["id"] as? String else {
            throw ProbeError(message: "turn/start did not return a turn ID")
        }
        let deadline = Date().addingTimeInterval(120)
        while Date() < deadline {
            if let completed = completedTurns[id] {
                guard completed["status"] as? String == "completed" else {
                    throw ProbeError(message: "Turn failed: \(String(describing: completed["error"] ?? completed["status"] ?? "unknown"))")
                }
                let items = completed["items"] as? [[String: Any]] ?? []
                let texts = items.filter { $0["type"] as? String == "agentMessage" }.compactMap { $0["text"] as? String }
                let answer = (texts.isEmpty ? streamedText[id] ?? "" : texts.joined(separator: "\n")).trimmingCharacters(in: .whitespacesAndNewlines)
                chat.append(ChatEntry(role: "assistant", text: clean(answer)))
                save()
                return answer
            }
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        _ = try? await backend.request("turn/interrupt", ["threadId": threadID, "turnId": id])
        throw ProbeError(message: "等待模型回复超时（120 秒），已请求中断")
    }

    private func receive(_ method: String, _ params: [String: Any]) {
        if method == "item/agentMessage/delta", let id = params["turnId"] as? String, let delta = params["delta"] as? String {
            streamedText[id, default: ""] += delta
        }
        if method == "turn/completed", let turn = params["turn"] as? [String: Any], let id = turn["id"] as? String {
            completedTurns[id] = turn
        }
        if method != "item/agentMessage/delta" {
            events.append(method)
            if events.count > 100 { events.removeFirst() }
        }
    }

    private func clean(_ text: String) -> String {
        let redacted = apiKey.isEmpty ? text : text.replacingOccurrences(of: apiKey, with: "[REDACTED]")
        return redacted.replacingOccurrences(of: "sk-[A-Za-z0-9_-]+", with: "[REDACTED]", options: .regularExpression)
    }

    private func tomlString(_ value: String) -> String {
        let data = try! JSONSerialization.data(withJSONObject: [value], options: [.withoutEscapingSlashes])
        return String(String(data: data, encoding: .utf8)!.dropFirst().dropLast())
    }

    private func record(_ name: String, _ status: String, _ detail: String) {
        checks.append(ProbeCheck(name: name, status: status, detail: clean(detail)))
        save()
    }

    private func save() {
        guard let reportURL else { return }
        let encoder = JSONEncoder()
        guard let checkData = try? encoder.encode(checks), let chatData = try? encoder.encode(chat),
              let checkObject = try? JSONSerialization.jsonObject(with: checkData),
              let chatObject = try? JSONSerialization.jsonObject(with: chatData) else { return }
        let report: [String: Any] = ["phase": phase, "finished": finished, "iosVersion": UIDevice.current.systemVersion,
            "model": modelName, "baseUrl": baseURL, "threadId": threadID, "checks": checkObject, "conversation": chatObject, "events": events,
            "credentialsMode": "embeddedLocalTestSettings", "helperModesTested": false, "timestamp": ISO8601DateFormatter().string(from: Date())]
        if let data = try? JSONSerialization.data(withJSONObject: report, options: [.prettyPrinted, .sortedKeys]) {
            try? data.write(to: reportURL, options: [.atomic, .completeFileProtectionUntilFirstUserAuthentication])
        }
    }
}
