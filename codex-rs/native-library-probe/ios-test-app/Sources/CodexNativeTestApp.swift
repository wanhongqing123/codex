import SwiftUI

@main
struct CodexNativeTestApp: App {
    @StateObject private var model = ProbeModel()

    var body: some Scene {
        WindowGroup {
            NavigationStack {
                ScrollView {
                    VStack(alignment: .leading, spacing: 20) {
                        VStack(alignment: .leading, spacing: 8) {
                            Text("Codex · iOS Native").font(.title2.bold())
                            Text("Codex 动态库真机两轮会话测试").foregroundStyle(.secondary)
                            HStack {
                                if !model.finished { ProgressView() }
                                Text(model.phase).font(.headline)
                            }
                            Text("iOS \(UIDevice.current.systemVersion) · ARM64 · App 独立配置目录")
                                .font(.caption).foregroundStyle(.secondary)
                        }
                        ForEach(model.checks) { check in
                            HStack(alignment: .top, spacing: 12) {
                                Image(systemName: check.status == "passed" ? "checkmark.circle.fill" : "xmark.circle.fill")
                                    .foregroundStyle(check.status == "passed" ? .green : .red)
                                VStack(alignment: .leading, spacing: 5) {
                                    Text(check.name).font(.headline)
                                    Text(check.detail).font(.caption.monospaced()).textSelection(.enabled)
                                }
                            }
                            .padding().frame(maxWidth: .infinity, alignment: .leading)
                            .background(.thinMaterial, in: RoundedRectangle(cornerRadius: 14))
                        }
                        if !model.chat.isEmpty {
                            Text("会话记录").font(.title3.bold())
                            ForEach(model.chat) { entry in
                                VStack(alignment: .leading, spacing: 6) {
                                    Text("\(entry.mode) · \(entry.role == "user" ? "用户" : "助手")").font(.caption.bold()).foregroundStyle(.secondary)
                                    Text(entry.text).textSelection(.enabled)
                                }
                                .padding().frame(maxWidth: .infinity, alignment: .leading)
                                .background(entry.role == "user" ? Color.blue.opacity(0.1) : Color.green.opacity(0.1), in: RoundedRectangle(cornerRadius: 14))
                            }
                        }
                        if model.finished, let report = model.reportURL {
                            ShareLink(item: report) { Label("导出测试报告", systemImage: "square.and.arrow.up") }
                                .buttonStyle(.borderedProminent)
                        }
                        Text("所有会话请求经 Codex 动态库发出。当前使用 App 内置测试配置；命令执行和沙箱 helper 尚未测试。")
                            .font(.footnote).foregroundStyle(.secondary)
                    }
                    .padding(20)
                }
                .navigationTitle("Codex Native Test")
                .navigationBarTitleDisplayMode(.inline)
            }
            .task { await model.run() }
        }
    }
}
