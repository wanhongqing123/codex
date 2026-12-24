use std::env;
use std::error::Error;
use std::sync::Arc;

use statsig_client::{StatsigClient, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let user_id = optional_env("STATSIG_USER_ID", "example-user");
    let gate_name: Arc<str> = Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));

    // Build the user state you know at startup.
    let initial_user = StatsigUser::new(user_id.clone())
        .with_email("alice@example.com")
        .with_custom("plan", "free")
        .with_custom("team", "growth");

    let client = StatsigClient::new(sdk_key, initial_user)?;
    client.initialize().await?;

    let before = client.get_feature_gate(Arc::clone(&gate_name));
    println!(
        "before update: gate={} enabled={} reason={}",
        before.name(),
        before.value(),
        before.details().reason()
    );

    // To change user properties after initialization, construct a replacement
    // `StatsigUser` and pass it to `update_user`. The SDK makes that user
    // current immediately, applies any cache values for that user, and then
    // refreshes from the fresh source.
    let updated_user = StatsigUser::new(user_id)
        .with_email("alice@example.com")
        .with_custom("plan", "pro")
        .with_custom("team", "growth")
        .with_custom("beta_tester", true);
    client.update_user(updated_user).await?;

    let current_state = client.current_state();
    println!("current_user={:?}", current_state.user().user_id.as_deref());

    let after = client.get_feature_gate(gate_name);
    println!(
        "after update: gate={} enabled={} reason={}",
        after.name(),
        after.value(),
        after.details().reason()
    );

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
