# Statsig Rust Client

A Rust client SDK for Statsig applications.

This crate provides a Rust entrypoint for client-side Statsig usage.
It initializes evaluations for a `StatsigUser`, checks feature gates from a
local evaluation store, and queues exposure events for background flushing.

For a guided walkthrough from first use through advanced configuration, see
[`TUTORIAL.md`](TUTORIAL.md).

## Examples

The crate includes small teaching-oriented examples under [`examples/`](examples).
They use production Statsig endpoints by default.

1. Set a client SDK key:

```sh
export STATSIG_CLIENT_KEY="client-..."
```

2. Run any example with `cargo run --example <name>`:

```sh
cargo run --example check_gate
cargo run --example file_cache
cargo run --example log_event
cargo run --example stable_id_override
cargo run --example update_user
```

See [`examples/README.md`](examples/README.md) for optional environment
variables and a short guide to what each example demonstrates.

## Development

### Test

Run the unit and integration tests with:

```sh
cargo test
```

### Bench

Run all Criterion benchmarks with:

```sh
cargo bench
```

Run an individual benchmark target with:

```sh
cargo bench --bench check_gate
cargo bench --bench client_initialize
cargo bench --bench log_event
cargo bench --bench top_level_check_gate
cargo bench --bench top_level_get_feature_gate
cargo bench --bench top_level_get_dynamic_config
cargo bench --bench top_level_get_experiment
cargo bench --bench top_level_get_layer
```

See [`benches/README.md`](benches/README.md) for the benchmark inventory,
measurement boundaries, and known coverage gaps.

## License

This project is licensed under the [Apache License 2.0](LICENSE).
