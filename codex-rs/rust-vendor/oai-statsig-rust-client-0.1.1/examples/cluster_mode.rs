use std::env;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use statsig_client::adapters::cluster::{
    ClusterFollowerEvaluationsAdapter, ClusterFollowerEventLoggingAdapter,
    ClusterFollowerSdkExceptionAdapter, ClusterLeaderEvaluationsAdapter,
    ClusterLeaderEventLoggingAdapter, ClusterLeaderSdkExceptionAdapter,
};
use statsig_client::{LogEvent, StatsigClient, StatsigOptions, StatsigUser};

const ROLE_ENV: &str = "STATSIG_CLUSTER_ROLE";
const READY_FILE_ENV: &str = "STATSIG_CLUSTER_READY_FILE";
const DONE_FILE_ENV: &str = "STATSIG_CLUSTER_DONE_FILE";
const FOLLOWER_COUNT_ENV: &str = "STATSIG_CLUSTER_FOLLOWER_COUNT";
const FOLLOWER_INDEX_ENV: &str = "STATSIG_CLUSTER_FOLLOWER_INDEX";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    // The first process runs as a coordinator. It re-runs this same binary with
    // STATSIG_CLUSTER_ROLE set so each child process owns a single client role.
    match env::var(ROLE_ENV) {
        Ok(role) if role == "leader" => run_leader().await,
        Ok(role) if role == "follower" => run_follower().await,
        Ok(role) => Err(std::io::Error::other(format!("unsupported cluster role {role}")).into()),
        Err(env::VarError::NotPresent) => run_coordinator(),
        Err(error) => Err(error.into()),
    }
}

async fn run_leader() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let gate_name: Arc<str> = Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));
    let cache_dir = cluster_cache_dir();
    let ready_file = PathBuf::from(required_env(READY_FILE_ENV)?);
    let done_file = PathBuf::from(required_env(DONE_FILE_ENV)?);
    let user = example_user();

    let options = StatsigOptions::new()
        .with_root_cache_directory(&cache_dir)
        // The leader wraps the default evaluation adapter and is the only process that
        // talks to Statsig. Its evaluation fetches keep the shared disk cache
        // fresh for followers.
        .with_evaluations_adapter(ClusterLeaderEvaluationsAdapter::with_cache_directory(
            &cache_dir,
        ))
        // Leader flushes include any event batches that followers have spooled
        // into the shared cluster directory.
        .with_event_logging_adapter(ClusterLeaderEventLoggingAdapter::with_cache_directory(
            &cache_dir,
        ))
        // The leader is responsible for draining SDK exception reports written
        // by followers.
        .with_sdk_exception_adapter(ClusterLeaderSdkExceptionAdapter::with_cache_directory(
            &cache_dir,
        ));
    let client = StatsigClient::with_options(sdk_key, user, options)?;

    client.initialize().await?;
    let gate = client.get_feature_gate(Arc::clone(&gate_name));
    println!(
        "[leader] gate={} enabled={} reason={}",
        gate.name(),
        gate.value(),
        gate.details().reason()
    );

    // Followers should not start until the leader has completed initialization
    // and written evaluation data to the shared cache.
    write_marker(&ready_file)?;
    client.log_event(LogEvent::new("cluster_leader_example"));

    let mut flushed_count = 0;
    while !done_file.exists() {
        flushed_count += client.flush_events().await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    flushed_count += client.flush_events().await?;
    println!("[leader] flushed_events={flushed_count}");

    client.shutdown().await?;
    Ok(())
}

async fn run_follower() -> Result<(), Box<dyn Error>> {
    let sdk_key = required_env("STATSIG_CLIENT_KEY")?;
    let gate_name: Arc<str> = Arc::from(optional_env("STATSIG_GATE_NAME", "example_gate"));
    let cache_dir = cluster_cache_dir();
    let follower_index = optional_env(FOLLOWER_INDEX_ENV, "0");
    let user = example_user();

    let options = StatsigOptions::new()
        .with_root_cache_directory(&cache_dir)
        // Followers are configured defensively so accidental network access
        // fails closed. Cluster follower adapters only use local disk IO.
        .with_disable_all_network_traffic(true)
        .with_sdk_exception_adapter(ClusterFollowerSdkExceptionAdapter::with_cache_directory(
            &cache_dir,
        ))
        // Follower "fresh" evaluations read the leader-owned cache, which lets
        // gate details report whether the leader cache was recognized.
        .with_evaluations_adapter(ClusterFollowerEvaluationsAdapter::with_cache_directory(
            &cache_dir,
        ))
        // Follower flushes do not send events. They append batches to the shared
        // cluster spool for the leader to drain.
        .with_event_logging_adapter(ClusterFollowerEventLoggingAdapter::with_cache_directory(
            &cache_dir,
        ));
    let client = StatsigClient::with_options(sdk_key, user, options)?;

    client.initialize().await?;
    let gate = client.get_feature_gate(gate_name);
    println!(
        "[follower {follower_index}] gate={} enabled={} reason={}",
        gate.name(),
        gate.value(),
        gate.details().reason()
    );

    client.log_event(LogEvent::new(format!(
        "cluster_follower_{follower_index}_example"
    )));
    let spooled_count = client.flush_events().await?;
    println!("[follower {follower_index}] spooled_events={spooled_count}");

    client.shutdown().await?;
    Ok(())
}

fn run_coordinator() -> Result<(), Box<dyn Error>> {
    let cache_dir = cluster_cache_dir();
    let ready_file = cache_dir.join("cluster-example-leader-ready");
    let done_file = cache_dir.join("cluster-example-followers-done");
    let follower_count = optional_env_usize(FOLLOWER_COUNT_ENV, 2)?;
    let executable = env::current_exe()?;

    fs::create_dir_all(&cache_dir)?;
    remove_file_if_exists(&ready_file)?;
    remove_file_if_exists(&done_file)?;

    println!("using cluster cache at {}", cache_dir.display());
    println!("forking leader and {follower_count} follower process(es)");

    // Start the leader first so it can populate shared cache files before any
    // follower attempts to evaluate.
    let mut leader = spawn_cluster_role(&executable, "leader", None, &ready_file, &done_file)?;
    if let Err(error) = wait_for_file_or_exit(&ready_file, &mut leader, Duration::from_secs(30)) {
        let _ = leader.kill();
        let _ = leader.wait();
        return Err(error);
    }

    // Each follower is a separate process with its own StatsigClient. They all
    // point at the same cache directory to demonstrate the cluster IO contract.
    let mut followers = Vec::with_capacity(follower_count);
    for index in 0..follower_count {
        followers.push(spawn_cluster_role(
            &executable,
            "follower",
            Some(index),
            &ready_file,
            &done_file,
        )?);
    }

    let mut follower_error = None;
    for follower in &mut followers {
        let status = follower.wait()?;
        if follower_error.is_none()
            && let Err(error) = ensure_success("follower", status)
        {
            follower_error = Some(error);
        }
    }

    // Signal the leader after followers exit so it can perform one final drain
    // of the shared event spool.
    write_marker(&done_file)?;
    let leader_status = leader.wait()?;
    ensure_success("leader", leader_status)?;

    if let Some(error) = follower_error {
        return Err(error);
    }

    Ok(())
}

fn spawn_cluster_role(
    executable: &Path,
    role: &'static str,
    follower_index: Option<usize>,
    ready_file: &Path,
    done_file: &Path,
) -> Result<Child, Box<dyn Error>> {
    let mut command = Command::new(executable);
    command
        .env(ROLE_ENV, role)
        .env(READY_FILE_ENV, ready_file)
        .env(DONE_FILE_ENV, done_file);

    if let Some(index) = follower_index {
        command.env(FOLLOWER_INDEX_ENV, index.to_string());
    }

    Ok(command.spawn()?)
}

fn wait_for_file_or_exit(
    path: &Path,
    child: &mut Child,
    timeout: Duration,
) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return Ok(());
        }

        if let Some(status) = child.try_wait()? {
            return ensure_success("leader", status);
        }

        thread::sleep(Duration::from_millis(50));
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("timed out waiting for {}", path.display()),
    )
    .into())
}

fn ensure_success(role: &str, status: ExitStatus) -> Result<(), Box<dyn Error>> {
    if status.success() {
        return Ok(());
    }

    Err(std::io::Error::other(format!("{role} exited with {status}")).into())
}

fn write_marker(path: &Path) -> Result<(), Box<dyn Error>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, b"ok")?;
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> Result<(), Box<dyn Error>> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn example_user() -> StatsigUser {
    StatsigUser::new(optional_env("STATSIG_USER_ID", "example-user"))
        .with_email("alice@example.com")
        .with_custom("plan", "pro")
        .with_custom("team", "growth")
}

fn cluster_cache_dir() -> PathBuf {
    PathBuf::from(optional_env(
        "STATSIG_CLUSTER_CACHE_DIR",
        ".statsig-cluster-cache",
    ))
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
    match env::var(name) {
        Ok(value) => value,
        Err(_) => default.to_string(),
    }
}

fn optional_env_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
    match env::var(name) {
        Ok(value) => value.parse::<usize>().map_err(|error| {
            std::io::Error::other(format!("invalid {name} value {value}: {error}")).into()
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}
