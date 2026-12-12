#pragma once

#include "CodexAgent/Credentials.h"
#include "maichat_codex_agent.h"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace codex_agent {

// A platform may resolve these symbols or link them directly. Module ownership
// stays with the host; Runtime retains the supplied lifetime through shutdown.
struct NativeApi {
  decltype(&maichat_codex_engine_create) create = nullptr;
  decltype(&maichat_codex_engine_dispatch) dispatch = nullptr;
  decltype(&maichat_codex_engine_destroy) destroy = nullptr;
  decltype(&maichat_codex_engine_create_routed) createRouted = nullptr;
};

// Portable C++ ownership boundary for the in-process Rust engine. No Qt,
// platform event loop, MaiAgent instance or UI is required. The JSON here is
// the native backend contract documented in maichat_codex_agent.h, not a
// display protocol. Create/dispatch/take/shutdown are serialized by the host.
// Wake can run on any backend worker (even inside create); it must only
// schedule host-loop delivery, not call Runtime or user code synchronously. A
// view detach does not stop it.
class Runtime final {
public:
  using CredentialRoutes = std::map<std::string, std::shared_ptr<Credentials>>;
  using Wake = std::function<void()>;
  using RoutedResolver =
      std::function<std::int32_t(std::uint64_t, std::string_view, std::uint32_t,
                                 std::uint8_t *, std::size_t, std::size_t *)>;
  enum class DispatchKind { Command, Interrupt, ToolResult };
  struct Events {
    std::vector<std::string> json;
    // A dropped delta invalidates the entire pending batch. Reattach using
    // the original native snapshot; never display a partial transcript.
    bool overflow = false;
  };

  Runtime(NativeApi api, std::shared_ptr<void> moduleLifetime,
          std::uint64_t capabilities, Wake wake);
  ~Runtime();
  Runtime(const Runtime &) = delete;
  Runtime &operator=(const Runtime &) = delete;
  bool start(std::string_view optionsJson,
             std::shared_ptr<Credentials> credentials);
  bool startRouted(std::string_view optionsJson, CredentialRoutes credentials);
  // Native mobile hosts may supply their existing account resolver directly.
  // Captures, including the resolver context, remain alive through shutdown.
  // revoke must be nonblocking and must not destroy the borrowed context.
  bool startRouted(std::string_view optionsJson, RoutedResolver resolver,
                   std::function<void()> revoke);
  bool supports(std::uint64_t capability) const;
  bool supportsModelConfiguration() const;
  bool dispatchJson(std::string_view command,
                    DispatchKind kind = DispatchKind::Command);
  // Native status: 0 accepted, 1 invalid/closed, 2 busy, 3 failure. Retry only
  // busy with the same result envelope; never execute a host tool a second
  // time.
  std::int32_t submitJson(std::string_view command,
                          DispatchKind kind = DispatchKind::Command);
  Events takeEvents();
  // Detach delivery and cancel acquisition immediately. Poll from the host's
  // existing scheduler; never block a UI thread or destroy inside a callback.
  void beginShutdown();
  bool pollShutdown();

private:
  struct State;
  std::shared_ptr<State> state_;
  static void event(const std::uint8_t *, std::size_t, void *) noexcept;
  static std::int32_t routedCredential(std::uint64_t, const std::uint8_t *,
                                       std::size_t, std::uint32_t,
                                       std::uint8_t *, std::size_t,
                                       std::size_t *, void *) noexcept;
};

} // namespace codex_agent
