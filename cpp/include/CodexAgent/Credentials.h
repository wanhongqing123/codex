#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

namespace codex_agent {

// The host owns authentication and refresh. This bridge never reads Codex login
// files or retains a second credential cache. The captured account generation
// is checked before and after acquisition; keep it alive until native shutdown
// ends.
class Credentials {
public:
  using Read = std::function<std::string()>;
  using Acquire = std::function<bool(bool, const std::atomic<bool> &)>;
  using Callback = std::int32_t (*)(std::uint64_t, std::uint32_t,
                                    std::uint8_t *, std::size_t, std::size_t *,
                                    void *);

  Credentials(std::uint64_t generation, Read read, Acquire acquire);
  void cancel();
  static Callback nativeCallback();
  // Called on a native worker, never an interface thread. Acquisition may do
  // bounded host I/O and must observe cancellation/account replacement.
  std::int32_t provide(std::uint64_t generation, std::uint32_t refresh,
                       std::uint8_t *output, std::size_t capacity,
                       std::size_t *written);

private:
  std::uint64_t generation_;
  Read read_;
  Acquire acquire_;
  std::atomic<bool> canceled_{false};
};

} // namespace codex_agent
