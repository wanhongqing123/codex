use std::env;
use std::error::Error;

use statsig_client::{LogEvent, StatsigClient, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let user_id = optional_env("STATSIG_USER_ID", "example-user");

    let user = StatsigUser::new(user_id)
        .with_email("alice@example.com")
        .with_custom("plan", "pro");
    let client = StatsigClient::new(sdk_key, user)?;

    // Initializing first gives the SDK a full user context before you start
    // queuing exposures or custom events.
    client.initialize().await?;

    // The simplest form is just an event name.
    client.log_event("checkout_started");

    // Richer events can include a scalar value and string metadata.
    let purchase_event = LogEvent::new("purchase_completed")
        .with_value(129.99)
        .with_metadata([("currency", "USD"), ("sku", "starter_annual")]);
    client.log_event(purchase_event);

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
