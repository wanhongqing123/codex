#include "CodexAgent/Credentials.h"

#include <algorithm>
#include <cstring>
#include <utility>

namespace codex_agent {
namespace {
extern "C" std::int32_t
maiCodexHostCredentialForward(std::uint64_t generation, std::uint32_t refresh,
                              std::uint8_t *output, std::size_t capacity,
                              std::size_t *written, void *context) {
  if (written)
    *written = 0;
  if (!context)
    return 2;
  // No exception crosses C; failure must not fall back to another credential
  // source.
  try {
    return static_cast<Credentials *>(context)->provide(
        generation, refresh, output, capacity, written);
  } catch (...) {
    if (written)
      *written = 0;
    return 1;
  }
}
} // namespace

Credentials::Credentials(std::uint64_t generation, Read read, Acquire acquire)
    : generation_(generation), read_(std::move(read)),
      acquire_(std::move(acquire)) {}
void Credentials::cancel() { canceled_.store(true); }
Credentials::Callback Credentials::nativeCallback() {
  return maiCodexHostCredentialForward;
}

std::int32_t Credentials::provide(std::uint64_t generation,
                                  std::uint32_t refresh, std::uint8_t *output,
                                  std::size_t capacity, std::size_t *written) {
  if (!written)
    return 1;
  *written = 0;
  if (generation == 0 || generation != generation_)
    return 2;
  if (canceled_.load())
    return 3;
  if (!output || capacity == 0 || refresh > 1 || !acquire_ || !read_)
    return 1;
  if (!acquire_(refresh != 0, canceled_))
    return canceled_.load() ? 3 : 1;
  std::string key = read_();
  const auto clear = [&key] { std::fill(key.begin(), key.end(), '\0'); };
  if (key.empty() || key.size() > capacity || key.size() > 65536 ||
      key.find_first_of(std::string("\r\n\0", 3)) != std::string::npos) {
    clear();
    return 1;
  }
  if (canceled_.load() || !acquire_(false, canceled_)) {
    clear();
    return canceled_.load() ? 3 : 1;
  }
  std::memcpy(output, key.data(), key.size());
  *written = key.size();
  clear();
  return 0;
}

} // namespace codex_agent
