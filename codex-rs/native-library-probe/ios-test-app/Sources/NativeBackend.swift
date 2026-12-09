import Darwin
import Foundation

struct ProbeError: LocalizedError {
    let message: String
    var errorDescription: String? { message }
}

/// One backend per app process. Standard streams are reserved for the probe RPC.
final class NativeBackend: @unchecked Sendable {
    typealias Runner = @convention(c) () -> Int32
    private let queue = DispatchQueue(label: "cc.dob.codexprobe.rpc")
    private var library: UnsafeMutableRawPointer?
    private var runner: Runner?
    private var writer: FileHandle?
    private var reader: FileHandle?
    private var savedInput: Int32 = -1
    private var savedOutput: Int32 = -1
    private var buffer = Data()
    private var nextID = 1
    private var pending: [Int: CheckedContinuation<[String: Any], Error>] = [:]
    private var exitCode: Int32?
    var onNotification: ((String, [String: Any]) -> Void)?

    func load() throws -> UInt32 {
        let path = Bundle.main.bundleURL.appendingPathComponent("Frameworks/CodexNative.framework/CodexNative").path
        guard let handle = dlopen(path, RTLD_NOW | RTLD_LOCAL) else {
            throw ProbeError(message: String(cString: dlerror()))
        }
        library = handle // Keep the code loaded for the lifetime of its Rust threads.
        guard let versionSymbol = dlsym(handle, "codex_native_probe_abi_version"),
              let runSymbol = dlsym(handle, "codex_native_probe_run_stdio") else {
            throw ProbeError(message: "C ABI symbols are missing")
        }
        let version = unsafeBitCast(versionSymbol, to: (@convention(c) () -> UInt32).self)
        runner = unsafeBitCast(runSymbol, to: Runner.self)
        return version()
    }

    func start() throws {
        guard let runner else { throw ProbeError(message: "Load the dylib first") }
        let input = Pipe()
        let output = Pipe()
        savedInput = dup(STDIN_FILENO)
        savedOutput = dup(STDOUT_FILENO)
        guard savedInput >= 0, savedOutput >= 0,
              dup2(input.fileHandleForReading.fileDescriptor, STDIN_FILENO) >= 0,
              dup2(output.fileHandleForWriting.fileDescriptor, STDOUT_FILENO) >= 0 else {
            throw ProbeError(message: "Unable to configure RPC pipes: \(errno)")
        }
        try input.fileHandleForReading.close()
        try output.fileHandleForWriting.close()
        writer = input.fileHandleForWriting
        reader = output.fileHandleForReading
        reader?.readabilityHandler = { [weak self] handle in
            let data = handle.availableData
            if data.isEmpty { handle.readabilityHandler = nil; return }
            self?.queue.async { [weak self] in self?.consume(data) }
        }
        let thread = Thread { [self] in
            let code = runner()
            queue.async { [self] in
                exitCode = code
                if savedInput >= 0 { dup2(savedInput, STDIN_FILENO); close(savedInput); savedInput = -1 }
                if savedOutput >= 0 { dup2(savedOutput, STDOUT_FILENO); close(savedOutput); savedOutput = -1 }
                let requests = pending
                pending.removeAll()
                for continuation in requests.values {
                    continuation.resume(throwing: ProbeError(message: "Native backend exited with code \(code)"))
                }
            }
        }
        // Match codex-async-utils::THREAD_STACK_SIZE_BYTES. GCD workers on iOS
        // have a much smaller stack, which overflows in unoptimized Rust futures.
        thread.name = "Codex.Native.Entry"
        thread.stackSize = 16 * 1024 * 1024
        thread.qualityOfService = .userInitiated
        thread.start()
    }

    func request(_ method: String, _ params: [String: Any] = [:], timeout: TimeInterval = 30) async throws -> [String: Any] {
        try await withCheckedThrowingContinuation { continuation in
            queue.async { [self] in
                let id = nextID
                nextID += 1
                pending[id] = continuation
                do { try send(["id": id, "method": method, "params": params]) }
                catch { pending.removeValue(forKey: id)?.resume(throwing: error) }
                queue.asyncAfter(deadline: .now() + timeout) { [weak self] in
                    self?.pending.removeValue(forKey: id)?.resume(throwing: ProbeError(message: "RPC timeout: \(method)"))
                }
            }
        }
    }

    func notify(_ method: String) {
        queue.async { [self] in try? send(["method": method]) }
    }

    func stop() async -> Int32? {
        queue.async { [self] in try? writer?.close(); writer = nil }
        for _ in 0..<150 {
            if let code = queue.sync(execute: { exitCode }) { return code }
            try? await Task.sleep(nanoseconds: 100_000_000)
        }
        return nil
    }

    private func send(_ message: [String: Any]) throws {
        guard let writer else { throw ProbeError(message: "RPC pipe is closed") }
        var data = try JSONSerialization.data(withJSONObject: message)
        data.append(10)
        try writer.write(contentsOf: data)
    }

    private func consume(_ data: Data) {
        buffer.append(data)
        while let newline = buffer.firstIndex(of: 10) {
            let line = Data(buffer[..<newline])
            buffer.removeSubrange(...newline)
            guard let message = try? JSONSerialization.jsonObject(with: line) as? [String: Any] else { continue }
            if let method = message["method"] as? String {
                if let id = message["id"] {
                    // The text-only test never grants permissions or approves commands.
                    try? send(["id": id, "error": ["code": -32601, "message": "No interactive approval handler in device probe"]])
                } else {
                    onNotification?(method, message["params"] as? [String: Any] ?? [:])
                }
            } else if let id = message["id"] as? Int, let continuation = pending.removeValue(forKey: id) {
                if let error = message["error"] as? [String: Any] {
                    continuation.resume(throwing: ProbeError(message: String(describing: error["message"] ?? error)))
                } else {
                    continuation.resume(returning: message["result"] as? [String: Any] ?? [:])
                }
            }
        }
    }
}
