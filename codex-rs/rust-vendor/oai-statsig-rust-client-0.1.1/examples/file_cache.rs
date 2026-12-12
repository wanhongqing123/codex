use std::env;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;

use statsig_client::{StatsigClient, StatsigOptions, StatsigUser};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let user_id = optional_env("STATSIG_USER_ID", "example-user");
    let gate_name: Arc<str> = Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));
    let cache_dir = PathBuf::from(optional_env("STATSIG_CACHE_DIR", ".statsig-cache"));

    let user = StatsigUser::new(user_id)
        .with_email("alice@example.com")
        .with_custom("plan", "pro");

    // Point the built-in evaluation cache source and sink at a local directory.
    // Add `with_cache_compression(...)` when one of the optional
    // compression features is enabled.
    let options = StatsigOptions::new().with_root_cache_directory(&cache_dir);
    let client = StatsigClient::with_options(sdk_key, user, options)?;

    println!("using file cache at {}", cache_dir.display());

    // A successful initialize writes the latest payload into the cache
    // automatically. On later runs for the same user, the SDK can read this
    // directory before fresh values arrive.
    client.initialize().await?;

    let gate = client.get_feature_gate(gate_name);
    println!(
        "gate={} enabled={} reason={}",
        gate.name(),
        gate.value(),
        gate.details().reason()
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
