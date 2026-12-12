#include "CodexAgent/Runtime.h"

#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {
using codex_agent::Credentials;
using codex_agent::NativeApi;
using codex_agent::Runtime;

void check(bool value, const char *message) {
  if (!value)
    throw std::runtime_error(message);
}

// An owned ABI fixture can hold callbacks across a busy shutdown without a
// model, disk, Qt, network, or a user's account. Real-library integration runs
// separately in the host's existing loopback supplier tests.
struct Native {
  static Native *current;
  maichat_codex_event_callback event = nullptr;
  void *context = nullptr;
  maichat_codex_credential_callback credential = nullptr;
  maichat_codex_routed_credential_callback routed = nullptr;
  void *credentialContext = nullptr;
  std::atomic<bool> busy{false};
  bool retired = false;
  int dispatched = 0;
  int destroys = 0;
  Native() { current = this; }
  ~Native() { current = nullptr; }
  void emit(std::string_view value) {
    check(!retired, "fixture cannot emit after successful destroy");
    event(reinterpret_cast<const std::uint8_t *>(value.data()), value.size(),
          context);
  }
  static std::int32_t create(const std::uint8_t *, std::size_t,
                             maichat_codex_event_callback callback,
                             void *context,
                             maichat_codex_credential_callback credential,
                             void *credentialContext, std::uint64_t *handle) {
    current->event = callback;
    current->context = context;
    current->credential = credential;
    current->credentialContext = credentialContext;
    *handle = 42;
    // ABI permits ready before create returns. Contexts must already exist.
    current->emit("{\"kind\":\"ready\"}");
    return 0;
  }
  static std::int32_t
  createRouted(const std::uint8_t *bytes, std::size_t length,
               maichat_codex_event_callback callback, void *context,
               maichat_codex_routed_credential_callback credential,
               void *credentialContext, std::uint64_t *handle) {
    current->routed = credential;
    return create(bytes, length, callback, context, nullptr, credentialContext,
                  handle);
  }
  static std::int32_t dispatch(std::uint64_t handle, const std::uint8_t *,
                               std::size_t) {
    check(handle == 42 && !current->retired, "dispatch requires live handle");
    ++current->dispatched;
    return 0;
  }
  static std::int32_t destroy(std::uint64_t handle, std::uint32_t wait) {
    check(handle == 42 && wait == 0, "shutdown must poll without blocking");
    ++current->destroys;
    if (current->busy.load())
      return 2;
    current->retired = true;
    return 0;
  }
  NativeApi api() { return {create, dispatch, destroy, createRouted}; }
};
Native *Native::current = nullptr;
std::shared_ptr<Credentials> credentials() {
  return std::make_shared<Credentials>(
      7, [] { return "owned-fixture-key"; },
      [](bool, const std::atomic<bool> &canceled) { return !canceled.load(); });
}

void orderedWorkerDelivery() {
  Native native;
  std::atomic<unsigned> wakes{0};
  Runtime runtime(native.api(), {}, 255, [&] { ++wakes; });
  check(runtime.start("{}", credentials()), "create rejected");
  check(runtime.takeEvents().json ==
            std::vector<std::string>{"{\"kind\":\"ready\"}"},
        "early ready lost");
  std::thread worker([&] {
    for (int i = 0; i < 100; ++i)
      native.emit(std::to_string(i));
  });
  worker.join();
  const auto batch = runtime.takeEvents();
  check(batch.json.size() == 100 && !batch.overflow, "worker batch lost");
  for (int i = 0; i < 100; ++i)
    check(batch.json[i] == std::to_string(i), "worker order changed");
  check(wakes == 2,
        "wake must be coalesced, not one host event per native delta");
  check(!runtime.pollShutdown(), "poll must not stop a running engine");
  check(runtime.dispatchJson("{}"), "live dispatch rejected");
  runtime.beginShutdown();
  check(!runtime.dispatchJson("{}") && !runtime.supports(4),
        "closed engine accepted work");
  check(runtime.pollShutdown(), "shutdown failed");
}

void overflowKeepsStop() {
  Native native;
  Runtime runtime(native.api(), {}, 255, [] {});
  check(runtime.start("{}", credentials()), "create rejected");
  runtime.takeEvents();
  for (int i = 0; i < 128; ++i)
    native.emit("delta");
  auto exact = runtime.takeEvents();
  check(exact.json.size() == 128 && !exact.overflow,
        "exact count budget rejected");
  for (int i = 0; i < 129; ++i)
    native.emit("delta");
  const auto result = runtime.takeEvents();
  check(result.overflow && result.json.empty(),
        "partial transcript escaped overflow");
  check(!runtime.takeEvents().overflow, "overflow notification repeated");
  check(!runtime.dispatchJson("{}"), "overflow accepted ordinary command");
  check(runtime.dispatchJson("{}", Runtime::DispatchKind::Interrupt),
        "overflow blocked Stop");
  native.emit("late");
  check(runtime.takeEvents().json.empty(), "late delta escaped overflow");
  check(native.dispatched == 1, "unexpected native admission");
}

void byteBudgetBoundary() {
  Native native;
  Runtime runtime(native.api(), {}, 255, [] {});
  check(runtime.start("{}", credentials()), "create rejected");
  runtime.takeEvents();
  const std::string exact(8 * 1024 * 1024, 'x');
  native.emit(exact);
  auto batch = runtime.takeEvents();
  check(batch.json.size() == 1 && batch.json.front().size() == exact.size(),
        "exact byte budget rejected");
  native.emit(exact);
  native.emit("x");
  batch = runtime.takeEvents();
  check(batch.overflow && batch.json.empty(),
        "byte overflow kept partial batch");
}

void canceledAcquisitionRetainsContexts() {
  Native native;
  auto module = std::make_shared<int>(1);
  const std::weak_ptr<int> weakModule = module;
  std::atomic<bool> entered{false};
  auto key = std::make_shared<Credentials>(
      7, [] { return std::string(); },
      [&](bool, const std::atomic<bool> &canceled) {
        entered.store(true);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!canceled.load() && std::chrono::steady_clock::now() < deadline)
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return false;
      });
  const std::weak_ptr<Credentials> weakKey = key;
  auto runtime = std::make_unique<Runtime>(native.api(), module, 255, [] {});
  check(runtime->startRouted("{}", {{"fixture", key}}),
        "routed create rejected");
  key.reset();
  module.reset();
  native.busy.store(true);
  std::int32_t status = -1;
  std::thread worker([&] {
    std::uint8_t output[128];
    std::size_t written = 42;
    status = native.routed(7, reinterpret_cast<const std::uint8_t *>("fixture"),
                           7, 0, output, sizeof(output), &written,
                           native.credentialContext);
    if (written != 0)
      status = -2;
  });
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!entered.load() && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  // Join before assertions that could throw: a failing fixture cannot leave a
  // joinable thread or a dangling reference to its account cancellation flag.
  runtime->beginShutdown();
  const bool busy = !runtime->pollShutdown();
  const bool retained = !weakKey.expired() && !weakModule.expired();
  worker.join();
  check(entered && busy && retained, "busy shutdown freed callback owners");
  check(status == 3, "account cancellation was not delivered to acquisition");
  native.emit("late-before-retirement");
  check(runtime->takeEvents().json.empty(),
        "delivery continued during shutdown");
  native.busy.store(false);
  check(runtime->pollShutdown(), "completed shutdown not observed");
  runtime.reset();
  check(weakKey.expired() && weakModule.expired(),
        "successful shutdown retained owners");
}

void unknownRouteAndCapabilityFailClosed() {
  Native native;
  Runtime legacy(native.api(), {}, 3, [] {});
  check(!legacy.startRouted("{}", {{"fixture", credentials()}}),
        "legacy capability accepted routed create");
  Runtime runtime(native.api(), {}, 255, [] {});
  check(!runtime.startRouted("{}", {{"fixture", {}}}),
        "missing provider accepted");
  check(runtime.startRouted("{}", {{"fixture", credentials()}}),
        "valid route rejected");
  check(runtime.supportsModelConfiguration(), "routed capability missing");
  std::uint8_t output[128];
  std::size_t written = 42;
  auto status =
      native.routed(7, reinterpret_cast<const std::uint8_t *>("other"), 5, 0,
                    output, sizeof(output), &written, native.credentialContext);
  check(status == 2 && written == 0, "unknown route reused a credential");
  status =
      native.routed(8, reinterpret_cast<const std::uint8_t *>("fixture"), 7, 0,
                    output, sizeof(output), &written, native.credentialContext);
  check(status == 2 && written == 0, "foreign account generation accepted");
  check(!runtime.start("{}", credentials()), "live engine started twice");
}
void mobileResolverRetainsItsContextThroughBusyShutdown() {
  Native native;
  bool revoked = false;
  auto context = std::make_shared<int>(42);
  std::weak_ptr<int> retained = context;
  auto runtime = std::make_unique<Runtime>(
      native.api(), std::make_shared<int>(1), 511, [] {});
  check(runtime->startRouted(
            "{}",
            [context, &revoked](std::uint64_t generation,
                                std::string_view binding, std::uint32_t,
                                std::uint8_t *output, std::size_t capacity,
                                std::size_t *written) {
              *written = 0;
              if (revoked)
                return std::int32_t(3);
              if (generation != 7 || binding != "fixture" || capacity < 1)
                return std::int32_t(2);
              output[0] = 'k';
              *written = 1;
              return std::int32_t(0);
            },
            [&] { revoked = true; }),
        "mobile resolver rejected");
  context.reset();
  check(runtime->supportsModelConfiguration(),
        "raw resolver lost routed capability");
  std::uint8_t output[8];
  std::size_t written = 0;
  check(native.routed(7, reinterpret_cast<const std::uint8_t *>("fixture"), 7,
                      0, output, sizeof(output), &written,
                      native.credentialContext) == 0 &&
            written == 1,
        "mobile resolver not called");
  native.busy.store(true);
  runtime->beginShutdown();
  check(revoked && !runtime->pollShutdown() && !retained.expired(),
        "busy native lost mobile resolver context");
  native.busy.store(false);
  check(runtime->pollShutdown(), "mobile native shutdown failed");
  runtime.reset();
  check(retained.expired(),
        "mobile resolver context retained after completion");
}
} // namespace

int main() {
  const std::pair<const char *, void (*)()> tests[] = {
      {"ordered worker delivery", orderedWorkerDelivery},
      {"mobile resolver context lifetime",
       mobileResolverRetainsItsContextThroughBusyShutdown},
      {"overflow preserves Stop", overflowKeepsStop},
      {"byte budget boundary", byteBudgetBoundary},
      {"canceled acquisition lifetime", canceledAcquisitionRetainsContexts},
      {"route and capability rejection", unknownRouteAndCapabilityFailClosed},
  };
  unsigned failed = 0;
  for (const auto &test : tests) {
    try {
      test.second();
      std::cout << "PASS " << test.first << '\n';
    } catch (const std::exception &error) {
      ++failed;
      std::cerr << "FAIL " << test.first << ": " << error.what() << '\n';
    }
  }
  return failed ? 1 : 0;
}
