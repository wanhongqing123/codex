# Portable C++ host interface

`codex_agent_cpp` is the public C++ ownership interface to the embedded Codex
runtime. It uses the C++17 standard library and the original C ABI. It has no Qt,
MaiAgent, UI, model-client, or platform event-loop dependency.

```text
Desktop Qt / future iOS / future Android adapters
                       |
        codex_agent::Runtime + Credentials (C++17)
                       |
                original C ABI
                       |
               in-process Rust Codex
```

The platform supplies a resolved `NativeApi`, a shared module-lifetime token,
host credentials, and a wake callback that schedules delivery on its event loop.
It may use static linking instead of a dynamic loader. The wake callback can run
on a backend worker, including before `start` returns; it must not synchronously
call back into Runtime. Runtime owns the credentials and callback context until
native shutdown succeeds. `beginShutdown` immediately cancels acquisition and
detaches events; the host schedules repeated nonblocking `pollShutdown` calls.
It must keep Runtime alive while shutdown is busy. An abandoned busy instance
retains its contexts until process exit rather than freeing native callback data.

`takeEvents` swaps out all pending native callbacks in order. A burst schedules
one wake. The adapter does not discard events or reject commands based on
queue length, aggregate bytes or its own command length check. The native ABI
validates each command. Hosts should drain promptly and batch presentation work.
A stalled host can retain increasing amounts of memory. An invalid native
callback or allocation failure invalidates the transcript and preserves Stop.
The JSON contract is documented in
`../codex-rs/maichat-agent/include/maichat_codex_agent.h`. This is a backend API;
MaiChat's typed, backend-neutral conversation protocol remains a separate layer.
Qt model menus, presentation and supplier/account-service adapters stay in the
desktop host. This extraction does not claim mobile platform integration.

Host tools are **not registered** by this interface. The user selects the initial
common-tool scope before integration; linking this target grants no tools,
permission decisions, account-data access, or additional model authentication.

An opted-in host can supply `host_tools` in native options (capability bit8).
Definitions enter the original Core dynamic-tool registry. Live requests carry
one-use native IDs and a host-only `approval_granted` marker. Protected calls
are published only after their live approval is consumed. The host validates
the marker, account owner, cancellation and its own selected-tool directory
before entering its ordinary tool implementation. `complete_host_tool` consumes
a one-use host request, verifies the original active turn, then submits the
public `Op::DynamicToolResult`. Core owns its original waiter. Completion,
cancellation and turn-end events retire the host request. A model call ID or
history item alone cannot recreate that authority. New tools are supplied as
host definitions and callbacks without modifying Core or this adapter.
Its bounded result envelope may use 512 KiB via `DispatchKind::ToolResult`;
ordinary commands retain the 64 KiB bound. Retry only status2/busy result
submission, with the same envelope; never repeat execution to retry a result.

Standalone verification (no Qt or Rust build required):

```sh
cmake -S cpp -B <owned-existing-cpp-build> -DCMAKE_BUILD_TYPE=Release
cmake --build <owned-existing-cpp-build> --parallel 3
ctest --test-dir <owned-existing-cpp-build> --output-on-failure
```

The owned ABI fixture checks callback ordering, large bursts, Stop after
callback loss, unknown/replaced credential routes and cancellation while native
shutdown is busy. Real native-library tests are run separately by the host.

Mobile hosts may use the `RoutedResolver` overload of `startRouted` to adapt
their existing account-service callback without duplicating credential caches.
The resolver receives the original generation, route binding and forced-refresh
flag, and writes only to the borrowed bounded output buffer during that call.
The host supplies a nonblocking revocation callback and keeps captured platform
contexts alive until native shutdown succeeds. This overload grants no tools or
login fallback and does not turn platform compilation into mobile UI acceptance.
