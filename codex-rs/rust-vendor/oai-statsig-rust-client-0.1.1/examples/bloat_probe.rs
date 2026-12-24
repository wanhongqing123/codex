use std::error::Error;
use std::hint::black_box;

use bytes::Bytes;
use statsig_client::adapters::{
    EvaluationsAdapter, EventDeliveryRequest, EventDeliverySink, EventDeliverySinkFuture,
    EventLoggingAdapter, FreshEvaluationsData, FreshEvaluationsRequest, FreshEvaluationsSource,
    FreshEvaluationsSourceFuture,
};
use statsig_client::{LogEvent, StatsigClient, StatsigOptions, StatsigUser};

const INITIALIZE_RESPONSE: &[u8] = br#"{
  "has_updates": true,
  "time": 1700000000000,
  "feature_gates": {
    "a_gate": {"value": true, "rule_id": "gate-rule", "id_type": "userID"}
  },
  "dynamic_configs": {
    "a_config": {"value": {"a_bool": true, "a_number": 42, "a_string": "config-value"}, "rule_id": "config-rule", "id_type": "userID"},
    "an_experiment": {"value": {"experiment_string": "experiment-value"}, "rule_id": "experiment-rule", "id_type": "stableID", "is_experiment_active": true, "is_user_in_experiment": true}
  },
  "layer_configs": {
    "a_layer": {"value": {"layer_string": "layer-value"}, "rule_id": "layer-rule", "id_type": "userID", "allocated_experiment_name": "allocated-experiment", "explicit_parameters": ["layer_string"], "parameter_rule_ids": {"layer_string": "parameter-rule"}}
  }
}"#;

#[derive(Debug)]
struct ProbeFreshEvaluationsSource;

impl FreshEvaluationsSource for ProbeFreshEvaluationsSource {
    fn load_fresh_evaluations<'a>(
        &'a self,
        request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a> {
        Box::pin(async move {
            black_box((
                request.sdk_key,
                request.user,
                request.stable_id,
                &request.options.initialization.initialize_url,
                request.previous_evaluations,
                request.options.network.timeout,
            ));

            Ok(Some(FreshEvaluationsData::network(Bytes::from_static(
                INITIALIZE_RESPONSE,
            ))))
        })
    }
}

#[derive(Debug)]
struct ProbeEventDeliverySink;

impl EventDeliverySink for ProbeEventDeliverySink {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move {
            let serialized_events = serde_json::to_value(request.events)?;
            black_box((
                request.sdk_key,
                request.stable_id,
                &request.options.event_logging.log_event_url,
                request.options.network.timeout,
                request.options.event_logging.compression,
                request.flush_type,
                request.flushing_interval,
                request.options.event_logging.batch_size,
                request.options.event_logging.max_pending_batches,
                request.retry_count,
                request.events.len(),
                serialized_events,
            ));

            Ok(())
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let options = StatsigOptions::new()
        .with_disable_all_caching(true)
        .with_evaluations_adapter(
            EvaluationsAdapter::named("ProbeEvaluationsAdapter")
                .with_fresh_source(ProbeFreshEvaluationsSource),
        )
        .with_event_logging_adapter(
            EventLoggingAdapter::named("ProbeEventLoggingAdapter")
                .with_delivery_sink(ProbeEventDeliverySink),
        )
        .with_event_logging_flush_batch_size(10);

    let user = StatsigUser::new("probe-user")
        .with_custom_id("stableID", "probe-stable-id")
        .with_email("probe@example.com")
        .with_custom("plan", "enterprise");

    let client = StatsigClient::with_options("secret-key", user, options)?;

    black_box(client.initialize().await?);
    black_box(
        client.initialize_local(statsig_client::UpdateStrategy::BootstrapWithOpts {
            values: INITIALIZE_RESPONSE,
            opts: statsig_client::BootstrapValuesOpts::allow_missing_user(),
            refresh: statsig_client::RefreshMode::None,
        })?,
    );

    black_box(client.check_gate("a_gate"));

    let gate = client.get_feature_gate(String::from("a_gate"));
    black_box(gate.value());
    black_box(gate.rule_id());
    black_box(gate.details());

    let config = client.get_dynamic_config("a_config");
    black_box(config.get_bool("a_bool"));
    black_box(config.get_u64("a_number"));
    black_box(config.get_str("a_string"));

    let experiment = client.get_experiment("an_experiment");
    black_box(experiment.get_str("experiment_string"));
    black_box(experiment.id_type());

    let layer = client.get_layer("a_layer");
    black_box(layer.get_str("layer_string"));
    black_box(layer.rule_id());

    client.log_event(
        LogEvent::new("probe_event")
            .with_value(42_u64)
            .with_metadata([("source", "bloat_probe"), ("kind", "ci")]),
    );
    black_box(client.flush_events().await?);

    let next_user = StatsigUser::new("probe-user-2").with_custom_id("stableID", "probe-stable-id");
    black_box(client.update_user(next_user).await?);

    let final_user = StatsigUser::new("probe-user-3").with_custom_id("stableID", "probe-stable-id");
    black_box(client.update_user_local(
        final_user,
        statsig_client::UpdateStrategy::BootstrapWithOpts {
            values: INITIALIZE_RESPONSE,
            opts: statsig_client::BootstrapValuesOpts::allow_missing_user(),
            refresh: statsig_client::RefreshMode::None,
        },
    )?);
    let current_state = client.current_state();
    black_box(current_state.loading_status());
    black_box(current_state.user());

    client.shutdown().await?;
    Ok(())
}
