# Examples

These examples are written as small teaching resources for the crate's most
common workflows.

Except for `custom_adapters.rs`, they use the crate's default production Statsig
endpoints, so set a client SDK key before running them:

```sh
export STATSIG_CLIENT_KEY="client-..."
```

Optional environment variables:

- `STATSIG_USER_ID` defaults to `example-user`
- `STATSIG_GATE_NAME` defaults to `example_gate`
- `STATSIG_STABLE_ID` defaults to `example-stable-id` for the StableID override example
- `STATSIG_CACHE_DIR` defaults to `.statsig-cache` for the file-cache example
- `STATSIG_CLUSTER_CACHE_DIR` defaults to `.statsig-cluster-cache` for the cluster-mode example
- `STATSIG_CLUSTER_FOLLOWER_COUNT` defaults to `2` for the cluster-mode example

Run an example with:

```sh
cargo run --example check_gate
cargo run --example cluster_mode
cargo run --example custom_adapters
cargo run --example file_cache
cargo run --example log_event
cargo run --example stable_id_override
cargo run --example update_user
```

Example guide:

- `check_gate.rs`: initialize a client, check a gate, and inspect evaluation details
- `cluster_mode.rs`: fork leader and follower processes that share cluster evaluation and event caches
- `custom_adapters.rs`: demonstrate custom evaluation and event logging adapters with canned local data
- `file_cache.rs`: point the built-in evaluation cache source and sink at a local directory
- `log_event.rs`: queue simple and rich custom events, then flush them
- `stable_id_override.rs`: override the SDK StableID with `customIDs.stableID` and keep it sticky across `update_user`
- `update_user.rs`: replace the current user after initialization and fetch fresh values
