#include "CodexAgent/Runtime.h"

#include <mutex>
#include <utility>

namespace codex_agent {

struct Runtime::State {
  NativeApi api;
  std::shared_ptr<void> moduleLifetime;
  std::uint64_t capabilities = 0;
  std::uint64_t handle = 0;
  std::shared_ptr<Credentials> credentials;
  CredentialRoutes routes; // Immutable once passed to native create.
  RoutedResolver resolver;
  std::function<void()> revoke;
  std::mutex mutex;
  Wake wake;
  std::vector<std::string> events;
  std::size_t bytes = 0;
  bool overflow = false;
  bool overflowDelivered = false;
  bool closing = false;
};

Runtime::Runtime(NativeApi api, std::shared_ptr<void> moduleLifetime,
                 std::uint64_t capabilities, Wake wake)
    : state_(std::make_shared<State>()) {
  state_->api = api;
  state_->moduleLifetime = std::move(moduleLifetime);
  state_->capabilities = capabilities;
  state_->wake = std::move(wake);
}

Runtime::~Runtime() {
  beginShutdown();
  if (pollShutdown())
    return;
  // A caller that stops polling cannot make native callbacks safe to free.
  // Keep only the unfinished context resident until process exit. Normal
  // hosts retain Runtime in their scheduler and never take this fallback.
  static auto *mutex = new std::mutex;
  static auto *resident = new std::vector<std::shared_ptr<State>>;
  std::lock_guard<std::mutex> lock(*mutex);
  resident->push_back(std::move(state_));
}

bool Runtime::start(std::string_view options,
                    std::shared_ptr<Credentials> credentials) {
  const auto &s = state_;
  if (s->closing || s->handle || !credentials || !s->api.create ||
      !s->api.dispatch || !s->api.destroy)
    return false;
  s->credentials = std::move(credentials);
  return s->api.create(reinterpret_cast<const std::uint8_t *>(options.data()),
                       options.size(), event, s.get(),
                       Credentials::nativeCallback(), s->credentials.get(),
                       &s->handle) == 0;
}

bool Runtime::startRouted(std::string_view options,
                          CredentialRoutes credentials) {
  const auto &s = state_;
  if (s->closing || s->handle || credentials.empty() || !s->api.createRouted ||
      !s->api.dispatch || !s->api.destroy || !(s->capabilities & 128))
    return false;
  for (const auto &route : credentials)
    if (route.first.empty() || !route.second)
      return false;
  s->routes = std::move(credentials);
  return s->api.createRouted(
             reinterpret_cast<const std::uint8_t *>(options.data()),
             options.size(), event, s.get(), routedCredential, s.get(),
             &s->handle) == 0;
}

bool Runtime::supports(std::uint64_t capability) const {
  return !state_->closing && (state_->capabilities & capability) == capability;
}
bool Runtime::startRouted(std::string_view options, RoutedResolver resolver,
                          std::function<void()> revoke) {
  const auto &s = state_;
  if (s->closing || s->handle || !resolver || !s->api.createRouted ||
      !s->api.dispatch || !s->api.destroy || !(s->capabilities & 128))
    return false;
  s->resolver = std::move(resolver);
  s->revoke = std::move(revoke);
  return s->api.createRouted(
             reinterpret_cast<const std::uint8_t *>(options.data()),
             options.size(), event, s.get(), routedCredential, s.get(),
             &s->handle) == 0;
}
bool Runtime::supportsModelConfiguration() const {
  return supports(128) && state_->api.createRouted &&
         (!state_->routes.empty() || state_->resolver);
}
bool Runtime::dispatchJson(std::string_view command, DispatchKind kind) {
  return submitJson(command, kind) == 0;
}
std::int32_t Runtime::submitJson(std::string_view command, DispatchKind kind) {
  const auto &s = state_;
  const auto limit = kind == DispatchKind::ToolResult ? 512 * 1024 : 65536;
  if (s->closing || !s->handle || command.size() > std::size_t(limit))
    return 1;
  {
    std::lock_guard<std::mutex> lock(s->mutex);
    // Stop must remain available when transcript delivery is overloaded.
    // The original backend still validates command and thread ownership.
    if (s->overflow && kind != DispatchKind::Interrupt)
      return 1;
  }
  return s->api.dispatch(s->handle,
                         reinterpret_cast<const std::uint8_t *>(command.data()),
                         command.size());
}

Runtime::Events Runtime::takeEvents() {
  Events result;
  std::lock_guard<std::mutex> lock(state_->mutex);
  if (state_->closing)
    return result;
  if (state_->overflow) {
    result.overflow = !std::exchange(state_->overflowDelivered, true);
    return result;
  }
  result.json.swap(state_->events);
  state_->bytes = 0;
  return result;
}

void Runtime::event(const std::uint8_t *bytes, std::size_t length,
                    void *context) noexcept {
  if (!context)
    return;
  try {
    auto &s = *static_cast<State *>(context);
    Wake wake;
    {
      std::lock_guard<std::mutex> lock(s.mutex);
      if (s.closing || s.overflow)
        return;
      const bool first = s.events.empty();
      if (!bytes || length > 8 * 1024 * 1024 - s.bytes ||
          s.events.size() >= 128) {
        s.events.clear();
        s.bytes = 0;
        s.overflow = true;
        wake = s.wake;
      } else {
        s.events.emplace_back(reinterpret_cast<const char *>(bytes), length);
        s.bytes += length;
        if (first)
          wake = s.wake;
      }
    }
    if (wake)
      wake();
  } catch (...) {
    // An allocation failure is also a lost delta. Fail closed and ask the
    // host to resynchronize; no exception may cross the native callback ABI.
    auto &s = *static_cast<State *>(context);
    try {
      Wake wake;
      {
        std::lock_guard<std::mutex> lock(s.mutex);
        if (s.closing)
          return;
        s.events.clear();
        s.bytes = 0;
        s.overflow = true;
        wake = s.wake;
      }
      if (wake)
        wake();
    } catch (...) {
    }
  }
}

std::int32_t
Runtime::routedCredential(std::uint64_t generation, const std::uint8_t *name,
                          std::size_t length, std::uint32_t refresh,
                          std::uint8_t *output, std::size_t capacity,
                          std::size_t *written, void *context) noexcept {
  if (written)
    *written = 0;
  try {
    if (!context || !name || !length || length > 128 || !output || !written)
      return 2;
    const auto &s = *static_cast<const State *>(context);
    const std::string binding(reinterpret_cast<const char *>(name), length);
    if (s.resolver)
      return s.resolver(generation, binding, refresh, output, capacity,
                        written);
    const auto route = s.routes.find(binding);
    if (route == s.routes.end() || !route->second)
      return 2;
    return route->second->provide(generation, refresh, output, capacity,
                                  written);
  } catch (...) {
    if (written)
      *written = 0;
    return 2;
  }
}

void Runtime::beginShutdown() {
  {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->closing)
      return;
    state_->closing = true;
    state_->events.clear();
    state_->bytes = 0;
    state_->wake = {};
  }
  if (state_->credentials)
    state_->credentials->cancel();
  for (const auto &route : state_->routes)
    if (route.second)
      route.second->cancel();
  if (state_->revoke) {
    // Host revocation is advisory and must not unwind the destructor. Native
    // callback retention still lasts until destroy succeeds even if it throws.
    try { state_->revoke(); } catch (...) {}
  }
}

bool Runtime::pollShutdown() {
  if (!state_->closing)
    return false;
  if (!state_->handle)
    return true;
  const auto result = state_->api.destroy(state_->handle, 0);
  if (result != 0 && result != 1)
    return false;
  state_->handle = 0;
  return true;
}

} // namespace codex_agent
