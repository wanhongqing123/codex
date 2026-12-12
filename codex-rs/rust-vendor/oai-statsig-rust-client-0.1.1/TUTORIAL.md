# Statsig Rust Client Tutorial

This guide starts with the smallest useful client and gradually adds the parts
you usually need in a real application: richer evaluations, custom events, user
updates, local startup paths, adapter customization, and shutdown behavior.

The examples use `tokio` because the network-backed SDK APIs are async.

## 1. Create a client and check a gate

Start with the user identity you want Statsig to evaluate, construct a client,
initialize it, and then read a gate:

```rust
use statsig_client::{StatsigClient, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let user = StatsigUser::new("user-123")
        .with_email("alice@example.com")
        .with_custom("plan", "pro");

    let client = StatsigClient::new("client-your-sdk-key", user)?;
    client.initialize().await?;

    if client.check_gate("new_checkout") {
        println!("show the new checkout");
    }

    client.shutdown().await?;
    Ok(())
}
```

`check_gate` returns `false` for a missing gate or an uninitialized client. If
you want the same value plus useful debugging metadata, read a full gate
snapshot instead:

```rust
let gate = client.get_feature_gate("new_checkout");
println!(
    "gate={} enabled={} reason={}",
    gate.name(),
    gate.value(),
    gate.details().reason(),
);
```

The reason tells you whether the answer came from network values, cache values,
bootstrap values, or an empty store.

## 2. Log a custom event

Custom events use the same client. The shortest form is just an event name:

```rust
client.log_event("checkout_started");
```

For events with more context, build a `LogEvent`:

```rust
use statsig_client::LogEvent;

client.log_event(
    LogEvent::new("purchase_completed")
        .with_value(129.99)
        .with_metadata([("currency", "USD"), ("sku", "starter_annual")]),
);
```

Events are queued and flushed in the background. Call `flush_events` when you
need a delivery boundary before continuing or exiting:

```rust
let flushed = client.flush_events().await?;
println!("flushed {flushed} event(s)");
```

## 3. Read configs, experiments, and layers

Feature gates are booleans. For parameterized values, use dynamic configs,
experiments, or layers:

```rust
let config = client.get_dynamic_config("checkout_config");
let button_text = config.get_str("button_text").unwrap_or("Checkout");

let experiment = client.get_experiment("checkout_copy_test");
let heading = experiment.get_str("heading").unwrap_or("Complete order");
let assigned_group = experiment.group_name();

let layer = client.get_layer("checkout_layer");
let max_items = layer.get_u64("max_items").unwrap_or(10);
```

The typed accessors return `Option<T>`, so provide a product default when a
parameter is missing or has the wrong type. A successful layer parameter read
also records the layer exposure by default.

For larger configuration surfaces, parameter stores let one named store map
parameters to static values or live gates, configs, experiments, and layers:

```rust
let store = client.get_parameter_store("checkout_parameters");
let use_new_layout = store.get_bool("use_new_layout").unwrap_or(false);
let title = store
    .get_string("title")
    .unwrap_or_else(|| "Checkout".to_string());
```

## 4. Update the current user

When user attributes change, pass a replacement `StatsigUser` to `update_user`:

```rust
let updated_user = StatsigUser::new("user-123")
    .with_email("alice@example.com")
    .with_custom("plan", "enterprise")
    .with_custom("beta_tester", true);

client.update_user(updated_user).await?;
```

For a different user, the SDK makes the replacement user current, applies any
available cached values for that user, and then fetches fresh values. For the
same user, this is also the normal way to refresh evaluations after
initialization.

If you need a timeout or want a call to fail unless fresh values arrive, use the
per-call options:

```rust
use std::time::Duration;
use statsig_client::{FreshValuePolicy, UpdateUserOpts};

client
    .update_user_with_opts(
        StatsigUser::new("user-123"),
        UpdateUserOpts {
            timeout: Some(Duration::from_secs(2)),
            fresh_value_policy: FreshValuePolicy::RequireFresh,
        },
    )
    .await?;
```

## 5. Configure cache, environment, and network behavior

Use `StatsigOptions` when the defaults are not enough:

```rust
use std::path::PathBuf;
use std::time::Duration;
use statsig_client::{StatsigClient, StatsigEnvironment, StatsigOptions, StatsigUser};

let options = StatsigOptions::new()
    .with_environment(StatsigEnvironment::new().with_tier("production"))
    .with_root_cache_directory(PathBuf::from(".statsig-cache"))
    .with_network_timeout(Duration::from_secs(5));

let client = StatsigClient::with_options(
    "client-your-sdk-key",
    StatsigUser::new("user-123"),
    options,
)?;
```

Useful option families include:

- initialization endpoint, hashing mode, retry count, and retry backoff
- shared network timeout and request/response byte limits
- event logging batch sizing, cache sizing, compression, and shutdown strategy
- StableID persistence
- custom adapters for evaluations, event logging, SDK exceptions, and StableIDs

## 6. Start from local values

Network initialization is the normal path:

```rust
client.initialize().await?;
```

For faster startup, you can initialize from local values instead:

```rust
use statsig_client::UpdateStrategy;

client.initialize_local(UpdateStrategy::Cache)?;
```

`UpdateStrategy::Cache` loads cached values immediately when present and warms
the cache in the background. If you already have initialize-response bytes from
your own bootstrap path, apply them directly:

```rust
client.initialize_local(UpdateStrategy::Bootstrap(bootstrap_json))?;
```

Bootstrap payloads are validated strictly. If you need explicit validation or
refresh behavior, use `BootstrapWithOpts`:

```rust
use statsig_client::{BootstrapValuesOpts, RefreshMode, UpdateStrategy};

client.initialize_local(UpdateStrategy::BootstrapWithOpts {
    values: bootstrap_json,
    opts: BootstrapValuesOpts::allow_missing_user(),
    refresh: RefreshMode::WarmCache,
})?;
```

The same local strategies are available when replacing the current user:

```rust
client.update_user_local(
    StatsigUser::new("user-456"),
    UpdateStrategy::CacheWithOpts {
        refresh: RefreshMode::WarmCache,
    },
)?;
```

`RefreshMode` controls what the follow-up background refresh may do:

- `None`: use only the local values you supplied
- `WarmCache`: fetch fresh values in the background and update cache storage only
- `ReplaceCurrent`: fetch fresh values in the background and replace the live
  client values on success

`ReplaceCurrent` is intentionally sharp-edged. A gate can evaluate to `false`
from local values and later become `true` after the background refresh completes,
which can make already-rendered UI appear to flip.

## 7. Control exposure logging

Normal evaluation methods record exposures automatically. If you need to inspect
a value without counting an exposure yet, use the `with_opts` form and disable
exposure logging for that read:

```rust
use statsig_client::{ExposureLoggingMode, FeatureGateEvaluationOpts};

let enabled = client.check_gate_with_opts(
    "new_checkout",
    FeatureGateEvaluationOpts {
        exposure_logging_mode: ExposureLoggingMode::Disabled,
    },
);
```

If the user is later actually exposed, log it manually:

```rust
if enabled {
    client.manually_log_gate_exposure("new_checkout");
}
```

There are equivalent manual APIs for dynamic configs, experiments, and layer
parameters:

```rust
client.manually_log_dynamic_config_exposure("checkout_config");
client.manually_log_experiment_exposure("checkout_copy_test");
client.manually_log_layer_parameter_exposure("checkout_layer", "max_items");
```

## 8. Supply custom adapters

Adapters let you replace individual SDK data sources or sinks while keeping the
client API unchanged. This is useful when evaluations come from your own proxy,
when events should go through an internal pipeline, or when you want fully local
tests.

The example below provides a custom fresh-evaluations source and a custom event
delivery sink:

```rust
use bytes::Bytes;
use statsig_client::adapters::{
    EvaluationsAdapter, EvaluationsDataSource, EventDeliveryRequest, EventDeliverySink,
    EventDeliverySinkFuture, EventLoggingAdapter, FreshEvaluationsData,
    FreshEvaluationsRequest, FreshEvaluationsSource, FreshEvaluationsSourceFuture,
};
use statsig_client::StatsigOptions;

#[derive(Debug)]
struct MyFreshSource;

impl FreshEvaluationsSource for MyFreshSource {
    fn load_fresh_evaluations<'a>(
        &'a self,
        _request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a> {
        Box::pin(async move {
            let bytes = Bytes::from_static(include_bytes!("path/to/initialize.json"));
            Ok(Some(FreshEvaluationsData::new(
                bytes,
                EvaluationsDataSource::custom("MyProxy"),
            )))
        })
    }
}

#[derive(Debug)]
struct MyEventSink;

impl EventDeliverySink for MyEventSink {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move {
            println!("delivering {} event(s)", request.events.len());
            Ok(())
        })
    }
}

let options = StatsigOptions::new()
    .with_evaluations_adapter(
        EvaluationsAdapter::named("MyEvaluationsAdapter").with_fresh_source(MyFreshSource),
    )
    .with_event_logging_adapter(
        EventLoggingAdapter::named("MyEventLoggingAdapter").with_delivery_sink(MyEventSink),
    );
```

`EvaluationsAdapter` can combine cache sources, fresh sources, and cache sinks.
`EventLoggingAdapter` can combine backlog sources, delivery sinks, and backlog
sinks. The SDK tries configured sources and sinks in order according to the
adapter contract, so you can add fallback behavior without changing callers.

## 9. Run a cluster with one networked leader

Cluster mode is useful when several processes on the same host need the same
SDK data, but you want only one of them to talk to Statsig over the network.

The leader owns network traffic. It fetches fresh evaluations, writes the shared
evaluation cache, drains follower event spool files, and drains follower SDK
exception backlog files:

```rust
use std::path::PathBuf;
use statsig_client::adapters::cluster::{
    ClusterLeaderEvaluationsAdapter, ClusterLeaderEventLoggingAdapter,
    ClusterLeaderSdkExceptionAdapter,
};
use statsig_client::StatsigOptions;

let cluster_cache = PathBuf::from(".statsig-cluster-cache");
let leader_options = StatsigOptions::new()
    .with_root_cache_directory(&cluster_cache)
    .with_evaluations_adapter(
        ClusterLeaderEvaluationsAdapter::with_cache_directory(&cluster_cache),
    )
    .with_event_logging_adapter(
        ClusterLeaderEventLoggingAdapter::with_cache_directory(&cluster_cache),
    )
    .with_sdk_exception_adapter(
        ClusterLeaderSdkExceptionAdapter::with_cache_directory(&cluster_cache),
    );
```

Followers point at the same directory, read evaluations from the leader-owned
cache, and spool their events and SDK exception reports for the leader to send:

```rust
use statsig_client::adapters::cluster::{
    ClusterFollowerEvaluationsAdapter, ClusterFollowerEventLoggingAdapter,
    ClusterFollowerSdkExceptionAdapter,
};

let follower_options = StatsigOptions::new()
    .with_root_cache_directory(&cluster_cache)
    .with_disable_all_network_traffic(true)
    .with_evaluations_adapter(
        ClusterFollowerEvaluationsAdapter::with_cache_directory(&cluster_cache),
    )
    .with_event_logging_adapter(
        ClusterFollowerEventLoggingAdapter::with_cache_directory(&cluster_cache),
    )
    .with_sdk_exception_adapter(
        ClusterFollowerSdkExceptionAdapter::with_cache_directory(&cluster_cache),
    );
```

The important deployment rule is ordering: initialize the leader first so it can
write evaluation data for the user before followers try to initialize. Follower
"fresh" evaluation reads come from that shared leader cache; if no leader has
written values yet, follower initialization fails instead of reaching the
network.

The runnable [`cluster_mode`](examples/cluster_mode.rs) example shows the full
leader/follower process setup, including a coordinator that starts the leader
before its followers.

## 10. Configure queue sizing

Event logging has three related capacity controls. They solve different
problems:

- `with_event_logging_flush_batch_size`: how many events go into one outbound
  batch before the SDK splits work. Default: `100`. Valid range: `10..=500`.
- `with_event_logging_max_pending_batches`: how many batches may wait in memory
  before older batches are dropped under sustained backpressure. Default: `20`.
  Valid range: `2..=20`.
- `with_log_event_worker_channel_capacity`: capacity of the bounded command and
  completion channels around the event logger worker. Default: `32`. Valid
  range: `1..=1024`.

Configure them together when you know your traffic shape:

```rust
use statsig_client::StatsigOptions;

let options = StatsigOptions::new()
    .with_event_logging_flush_batch_size(50)
    .with_event_logging_max_pending_batches(10)
    .with_log_event_worker_channel_capacity(128);
```

Use a larger batch size when delivery overhead matters more than per-event
latency. Use fewer pending batches when you want a tighter memory bound under a
bad downstream. Increase the worker channel capacity when many callers can
submit event work concurrently and you want more room before channel-level
backpressure appears.

These settings are separate from `with_event_logging_cache_max_events`, which
controls how many undelivered events may be retained in the SDK-managed backlog
cache after delivery failures or shutdown storage.

## 11. Choose a shutdown strategy

Always shut down a client you are done with:

```rust
client.shutdown().await?;
```

By default, event logging uses `ShutdownStrategy::AttemptFlush`: finish active
flushes, try to send remaining queued events, and store leftovers if the final
attempt fails.

For other shutdown tradeoffs, configure the event logging strategy up front:

```rust
use statsig_client::{ShutdownStrategy, StatsigOptions};

let options = StatsigOptions::new()
    .with_event_logging_shutdown_strategy(ShutdownStrategy::Store);
```

The available strategies are:

- `AttemptFlush`: prioritize delivery before exit; this is the default
- `Store`: stop active flushes and ask the event logging adapter to persist
  remaining events
- `DropEvents`: stop active flushes and discard remaining queued events

If your process has a hard shutdown budget, apply a per-call timeout:

```rust
use std::time::Duration;
use statsig_client::ShutdownOpts;

client
    .shutdown_with_opts(ShutdownOpts {
        timeout: Some(Duration::from_millis(250)),
    })
    .await?;
```

## 12. A practical progression

Most applications can adopt the SDK in stages:

1. Create the client, call `initialize`, and replace hard-coded booleans with
   `check_gate`.
2. Add custom events with `log_event`.
3. Move tunable values into dynamic configs, experiments, layers, or parameter
   stores.
4. Add `update_user` when user state changes after startup.
5. Introduce cache-backed or bootstrap-backed local startup when startup latency
   matters.
6. Use cluster mode when one process should own network traffic for several local
   SDK clients.
7. Tune queue sizing, custom adapters, and explicit shutdown behavior only when
   your runtime or infrastructure needs them.

The `examples/` directory contains runnable versions of several of these flows:
`check_gate`, `log_event`, `update_user`, `file_cache`, `stable_id_override`,
`cluster_mode`, and `custom_adapters`.
