use std::env;
use std::error::Error;
use std::sync::Arc;

use statsig_client::{StatsigClient, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let user_id = optional_env("STATSIG_USER_ID", "example-user");
    let gate_name = optional_env("STATSIG_GATE_NAME", "example_gate");
    let shared_gate_name = Arc::new(optional_env("STATSIG_GATE_NAME", "example_gate"));
    let shared_gate_name_str: Arc<str> =
        Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));

    // Start with a concrete user snapshot. Add whatever fields your project uses
    // for targeting so the example matches real evaluation traffic.
    let user = StatsigUser::new(user_id)
        .with_email("alice@example.com")
        .with_custom("plan", "pro")
        .with_custom("team", "growth");

    let client = StatsigClient::new(sdk_key, user)?;
    client.initialize().await?;

    // `check_gate` accepts the form that matches what you already have:
    // - `&'static str` for static names
    // - `String` for owned names
    // - `Arc<String>` when you want shared ownership without copying string contents
    // - `Arc<str>` when you already have a shared string slice
    let is_enabled_static = client.check_gate("example_gate");
    let is_enabled_owned = client.check_gate(gate_name);
    let is_enabled_shared_string = client.check_gate(Arc::clone(&shared_gate_name));
    let is_enabled_shared_str = client.check_gate(Arc::clone(&shared_gate_name_str));

    // `get_feature_gate` returns the same decision plus metadata that is useful
    // while debugging or learning where the value came from.
    let gate = client.get_feature_gate(shared_gate_name_str);

    println!(
        "gate={} enabled_static={} enabled_owned={} enabled_shared_string={} enabled_shared_str={}",
        gate.name(),
        is_enabled_static,
        is_enabled_owned,
        is_enabled_shared_string,
        is_enabled_shared_str,
    );
    println!("reason={}", gate.details().reason());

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
