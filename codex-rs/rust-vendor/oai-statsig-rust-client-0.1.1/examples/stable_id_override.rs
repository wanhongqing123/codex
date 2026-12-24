use std::env;
use std::error::Error;
use std::sync::Arc;

use statsig_client::{LogEvent, StatsigClient, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let user_id = optional_env("STATSIG_USER_ID", "example-user");
    let stable_id = optional_env("STATSIG_STABLE_ID", "example-stable-id");
    let gate_name: Arc<str> = Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));

    // Supplying `customIDs.stableID` overrides the SDK-managed StableID.
    // The override is sticky, so later `update_user` calls keep using it even
    // when the replacement user snapshot omits `customIDs.stableID`.
    let initial_user = StatsigUser::new(user_id.clone())
        .with_custom_id("stableID", stable_id.clone())
        .with_custom_id("accountID", "acme-account")
        .with_email("alice@example.com")
        .with_custom("plan", "free");

    let client = StatsigClient::new(sdk_key, initial_user)?;
    client.initialize().await?;

    let before = client.get_feature_gate(Arc::clone(&gate_name));
    println!("stable_id_override={stable_id}");
    println!(
        "before update: gate={} enabled={} reason={}",
        before.name(),
        before.value(),
        before.details().reason()
    );

    // This replacement user intentionally omits `customIDs.stableID`. The SDK
    // still reuses the earlier override for cache and network metadata.
    let updated_user = StatsigUser::new(user_id)
        .with_email("alice@example.com")
        .with_custom("plan", "pro")
        .with_custom("team", "growth");
    client.update_user(updated_user).await?;

    let after = client.get_feature_gate(gate_name);
    println!(
        "after update: gate={} enabled={} reason={}",
        after.name(),
        after.value(),
        after.details().reason()
    );

    // Any later event flushes keep the same StableID metadata automatically.
    client.log_event(LogEvent::new("stable_id_override_example"));
    let flushed = client.flush_events().await?;
    println!("flushed {flushed} event(s)");

    client.shutdown().await?;
    Ok(())
}

fn required_env(name: &str) -> Result<String, Box<dyn Error>> {
    env::var(name).map_err(|_| {
        std::io::Error::other(format!(
            "missing {name}; set it before running this example"
        ))
        .into()
    })
}

fn optional_env(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}
