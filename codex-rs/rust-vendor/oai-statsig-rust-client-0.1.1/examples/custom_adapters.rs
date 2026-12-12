use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use statsig_client::adapters::{
    EvaluationsAdapter, EvaluationsDataSource, EventDeliveryRequest, EventDeliverySink,
    EventDeliverySinkFuture, EventLoggingAdapter, FreshEvaluationsData, FreshEvaluationsRequest,
    FreshEvaluationsSource, FreshEvaluationsSourceFuture, SdkExceptionAdapter, StableIdAdapter,
};
use statsig_client::{
    InitializeHashAlgorithm, LogEvent, StatsigClient, StatsigError, StatsigOptions, StatsigUser,
};

const INITIALIZE_RESPONSE: &[u8] = include_bytes!("custom_initialize_response.json");

#[derive(Debug)]
struct MockAdapterBackend {
    delivered_batches: AtomicUsize,
}

impl MockAdapterBackend {
    fn new() -> Self {
        Self {
            delivered_batches: AtomicUsize::new(0),
        }
    }

    fn fetch_evaluations(
        &self,
        request: FreshEvaluationsRequest<'_>,
    ) -> Result<Bytes, StatsigError> {
        let user_id = request.user.user_id.as_deref().unwrap_or("<missing>");
        let stable_id = request.stable_id;

        println!(
            "mock custom adapter fetch sdk_key={} userID={} stableID={} hash={}",
            request.sdk_key,
            user_id,
            stable_id,
            initialize_hash_algorithm_label(request.options.initialization.hash_algorithm)
        );

        Ok(Bytes::from_static(INITIALIZE_RESPONSE))
    }

    fn deliver_events(&self, request: EventDeliveryRequest<'_>) -> Result<(), StatsigError> {
        let batch_number = self.delivered_batches.fetch_add(1, Ordering::Relaxed) + 1;
        let events_json = serde_json::to_string_pretty(request.events)?;

        println!(
            "mock custom adapter event batch={} sdk_key={} flush_type={} event_count={}",
            batch_number,
            request.sdk_key,
            request.flush_type,
            request.events.len()
        );
        println!("{events_json}");

        Ok(())
    }

    fn delivered_batches(&self) -> usize {
        self.delivered_batches.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Debug)]
struct MockEvaluationsSource {
    backend: Arc<MockAdapterBackend>,
}

impl MockEvaluationsSource {
    fn new(backend: Arc<MockAdapterBackend>) -> Self {
        Self { backend }
    }
}

impl FreshEvaluationsSource for MockEvaluationsSource {
    fn load_fresh_evaluations<'a>(
        &'a self,
        request: FreshEvaluationsRequest<'a>,
    ) -> FreshEvaluationsSourceFuture<'a> {
        Box::pin(async move {
            let response = self.backend.fetch_evaluations(request)?;

            Ok(Some(FreshEvaluationsData::new(
                response,
                EvaluationsDataSource::custom("Mock"),
            )))
        })
    }
}

#[derive(Clone, Debug)]
struct MockEventDeliverySink {
    backend: Arc<MockAdapterBackend>,
}

impl MockEventDeliverySink {
    fn new(backend: Arc<MockAdapterBackend>) -> Self {
        Self { backend }
    }
}

impl EventDeliverySink for MockEventDeliverySink {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move { self.backend.deliver_events(request) })
    }
}

fn initialize_hash_algorithm_label(hash_algorithm: InitializeHashAlgorithm) -> &'static str {
    match hash_algorithm {
        InitializeHashAlgorithm::Djb2 => "djb2",
        InitializeHashAlgorithm::None => "none",
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let backend = Arc::new(MockAdapterBackend::new());

    // These wrappers stand in for any caller-owned data source. This example
    // keeps everything local by serving canned bytes and printing event batches.
    let options = StatsigOptions::new()
        .with_disable_all_network_traffic(true)
        .with_disable_all_caching(true)
        .with_initialize_hash_algorithm(InitializeHashAlgorithm::None)
        .with_stable_id_adapter(StableIdAdapter::noop())
        .with_sdk_exception_adapter(SdkExceptionAdapter::noop())
        .with_event_logging_fast_flush_enabled(false)
        .with_evaluations_adapter(
            EvaluationsAdapter::named("MockEvaluationsAdapter")
                .with_fresh_source(MockEvaluationsSource::new(Arc::clone(&backend))),
        )
        .with_event_logging_adapter(
            EventLoggingAdapter::named("MockEventLoggingAdapter")
                .with_delivery_sink(MockEventDeliverySink::new(Arc::clone(&backend))),
        );

    let user = StatsigUser::new("custom-adapter-example-user")
        .with_custom_id("stableID", "custom-adapter-example-stable-id")
        .with_email("custom-adapter-example@example.com")
        .with_custom("plan", "mock");
    let client = StatsigClient::with_options("client-custom-adapter-example", user, options)?;

    client.initialize().await?;

    let gate = client.get_feature_gate("custom_demo_gate");
    println!(
        "gate={} enabled={} reason={}",
        gate.name(),
        gate.value(),
        gate.details().reason()
    );

    let config = client.get_dynamic_config("custom_demo_config");
    let welcome_message = config.get_str("welcome_message").unwrap_or("<missing>");
    println!(
        "config={} welcome_message={} reason={}",
        config.name(),
        welcome_message,
        config.details().reason()
    );

    client.log_event(
        LogEvent::new("custom_adapter_example_event")
            .with_value(1_u64)
            .with_metadata([("source", "custom_adapter"), ("mode", "mock")]),
    );

    let flushed = client.flush_events().await?;
    println!(
        "flushed {flushed} event(s) through {} mock custom adapter batch(es)",
        backend.delivered_batches()
    );

    client.shutdown().await?;
    Ok(())
}
