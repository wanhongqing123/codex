//! Two real supplier requests over one original manager/store. Keys are owned
//! fixture values; no login, external supplier or product account is touched.
use codex_core::StartThreadOptions;
use codex_exec_server::EnvironmentManager;
use codex_extension_api::ExtensionRegistryBuilder;
use codex_maichat_agent::{
    MaichatAgent, MaichatEngine,
    credentials::{CredentialFuture, MaichatCredentials},
    host_model::MaichatModel,
};
use codex_protocol::{
    protocol::{EventMsg, ThreadHistoryMode},
    turn_input::{TurnInput, TurnInputRequest},
    user_input::UserInput,
};
use serde_json::json;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::Arc,
    time::Duration,
};
struct Key(&'static str);
impl MaichatCredentials for Key {
    fn credential(&self, _: bool) -> CredentialFuture<'_> {
        Box::pin(async { Ok(self.0.to_owned()) })
    }
}
#[test]
fn new_root_uses_its_own_host_credentials_without_replacing_another_root() -> anyhow::Result<()> {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| -> anyhow::Result<()> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()?;
            runtime.block_on(Box::pin(run()))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("Owned supplier control panicked"))?
}
async fn answer(agent: MaichatAgent, expected: &str) -> anyhow::Result<codex_protocol::ThreadId> {
    let (commands, mut events) = agent.into_parts();
    commands
        .send(TurnInputRequest::new(TurnInput::UserInput {
            content: vec![UserInput::Text {
                text: "Owned profile prompt".to_owned(),
                text_elements: Vec::new(),
            }],
            client_id: None,
        }))
        .await?;
    let mut observed = false;
    loop {
        match events.next_event().await?.msg {
            EventMsg::AgentMessage(message) => observed |= message.message == expected,
            EventMsg::TurnComplete(event) => {
                anyhow::ensure!(event.error.is_none(), "Owned turn failed");
                break;
            }
            EventMsg::Error(_) => anyhow::bail!("Owned supplier failed"),
            _ => (),
        }
    }
    anyhow::ensure!(observed, "Wrong supplier answer");
    let id = commands.thread_id();
    commands.shutdown().await?;
    Ok(id)
}
async fn run() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    let server = std::thread::spawn(move || -> anyhow::Result<Vec<String>> {
        let mut paths = Vec::new();
        for round in 0..3 {
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            let mut stream = loop {
                match listener.accept() {
                    Ok((s, _)) => break s,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        anyhow::ensure!(
                            std::time::Instant::now() < deadline,
                            "Owned supplier deadline"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => return Err(e.into()),
                }
            };
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            let mut bytes = Vec::new();
            let mut buf = [0u8; 8192];
            let split = loop {
                let n = stream.read(&mut buf)?;
                anyhow::ensure!(n > 0, "Missing request");
                bytes.extend_from_slice(&buf[..n]);
                anyhow::ensure!(bytes.len() < 1024 * 1024, "Owned request budget");
                if let Some(p) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                    break p + 4;
                }
            };
            let headers = std::str::from_utf8(&bytes[..split])?;
            let profile = if headers.starts_with("POST /a/v1/responses ") {
                "A"
            } else if headers.starts_with("POST /b/v1/responses ") {
                "B"
            } else {
                anyhow::bail!("Wrong owned path")
            };
            let length = headers
                .lines()
                .find_map(|s| {
                    s.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                })
                .ok_or_else(|| anyhow::anyhow!("Missing length"))?;
            let auth = headers.lines().find_map(|s| {
                s.split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                    .map(|(_, v)| v.trim().to_owned())
            });
            anyhow::ensure!(
                auth.as_deref() == Some(format!("Bearer owned-host-{profile}").as_str()),
                "Wrong host credential for supplier"
            );
            while bytes.len() - split < length {
                let n = stream.read(&mut buf)?;
                anyhow::ensure!(n > 0, "Missing body");
                bytes.extend_from_slice(&buf[..n]);
            }
            let body: serde_json::Value = serde_json::from_slice(&bytes[split..split + length])?;
            anyhow::ensure!(
                body["model"] == format!("owned-{profile}"),
                "Wrong model route"
            );
            let answer = format!("Owned supplier {profile}");
            let events = [
                json!({"type":"response.created","response":{"id":"owned-response"}}),
                json!({"type":"response.output_item.done","item":{"type":"message","id":format!("owned-answer-{profile}-{round}"),"role":"assistant","content":[{"type":"output_text","text":answer}]}}),
                json!({"type":"response.completed","response":{"id":"owned-response","usage":{"input_tokens":0,"input_tokens_details":null,"output_tokens":0,"output_tokens_details":null,"total_tokens":0}}}),
            ];
            let sse = events
                .into_iter()
                .map(|v| format!("data: {v}\n\n"))
                .collect::<String>();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse.len(),
                sse
            )?;
            stream.flush()?;
            paths.push(profile.to_owned());
        }
        Ok(paths)
    });
    let home = tempfile::TempDir::new()?;
    let workspace = tempfile::TempDir::new()?;
    std::fs::write(
        home.path().join("config.toml"),
        "[features]\nrespect_system_proxy=false\n",
    )?;
    std::fs::write(
        home.path().join("environments.toml"),
        "default=\"none\"\ninclude_local=false\n",
    )?;
    let config = async |profile: &str| -> anyhow::Result<_> {
        let model: MaichatModel = serde_json::from_value(
            json!({"id":format!("owned-{profile}"),"base_url":format!("http://{address}/{}/v1",profile.to_lowercase()),"wire_api":"responses"}),
        )?;
        let mut cfg = model
            .config_builder(home.path().to_owned(), workspace.path().to_owned(), None)
            .build()
            .await?;
        model.apply_model_settings(&mut cfg);
        Ok(cfg)
    };
    let a = config("A").await?;
    let b = config("B").await?;
    let env = Arc::new(
        EnvironmentManager::from_codex_home(a.codex_home.clone(), None, a.http_client_factory())
            .await?,
    );
    let engine = MaichatEngine::from_config(
        &a,
        env,
        Arc::new(ExtensionRegistryBuilder::new().build()),
        Arc::new(Key("owned-host-A")),
    )
    .await?;
    let other_root = tempfile::TempDir::new()?;
    let other_model: MaichatModel = serde_json::from_value(json!({"id":"owned-B",
        "base_url":format!("http://{address}/b/v1"), "wire_api":"responses"}))?;
    let mut other = other_model
        .config_builder(
            other_root.path().to_owned(),
            workspace.path().to_owned(),
            None,
        )
        .build()
        .await?;
    other_model.apply_model_settings(&mut other);
    let foreign_db = other.sqlite.state_db_path();
    assert!(
        engine
            .start_with_credentials(
                StartThreadOptions::new(other),
                Arc::new(Key("owned-host-B"))
            )
            .await
            .is_err()
    );
    assert!(!foreign_db.exists());
    let mut first = StartThreadOptions::new(a);
    first.history_mode = Some(ThreadHistoryMode::Paginated);
    let a = engine.start(first).await?;
    let mut forbidden = StartThreadOptions::new(b.clone());
    forbidden.session_source = Some(codex_protocol::protocol::SessionSource::Internal(
        codex_protocol::protocol::InternalSessionSource::Guardian,
    ));
    assert!(
        engine
            .start_with_credentials(forbidden, Arc::new(Key("owned-must-not-be-used")))
            .await
            .is_err()
    );
    let mut second = StartThreadOptions::new(b.clone());
    second.history_mode = Some(ThreadHistoryMode::Paginated);
    let b_agent = engine
        .start_with_credentials(second, Arc::new(Key("owned-host-B")))
        .await?;
    let (first_id, second_id) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::try_join!(
            answer(a, "Owned supplier A"),
            answer(b_agent, "Owned supplier B")
        )
    })
    .await??;
    assert_ne!(first_id, second_id);
    let resumed = engine
        .resume_with_credentials(b, second_id, Arc::new(Key("owned-host-B")))
        .await?;
    let resumed_id =
        tokio::time::timeout(Duration::from_secs(20), answer(resumed, "Owned supplier B"))
            .await??;
    assert_eq!(resumed_id, second_id);
    let mut paths = server
        .join()
        .map_err(|_| anyhow::anyhow!("Owned HTTP worker panicked"))??;
    paths.sort();
    assert_eq!(paths, vec!["A", "B", "B"]);
    let catalog = engine.catalog(None).await?;
    eprintln!(
        "Owned catalog IDs/models: {:?}",
        catalog
            .items
            .iter()
            .map(|r| (r.thread_id, r.model.clone(), r.parent_thread_id))
            .collect::<Vec<_>>()
    );
    eprintln!("Owned expected root IDs: {first_id} {second_id}");
    assert_eq!(catalog.items.len(), 2);
    Ok(())
}
