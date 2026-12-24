use codex_maichat_agent::native::*;
use serde_json::{Value, json};
use std::ffi::c_void;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;
use tempfile::TempDir;

struct Cleanup {
    handle: u64,
    context: Option<Box<mpsc::Sender<Value>>>,
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        if self.handle != 0 && maichat_codex_engine_destroy(self.handle, 15000) != OK {
            // On a failed shutdown the ABI still owns a borrowed context.
            // Keep this owned test context live rather than create a false UAF.
            if let Some(context) = self.context.take() {
                let _ = Box::leak(context);
            }
        }
    }
}

unsafe extern "C" fn receive(bytes: *const u8, len: usize, ctx: *mut c_void) {
    let sender = unsafe { &*(ctx as *const mpsc::Sender<Value>) };
    let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
    let _ = sender.send(serde_json::from_slice(bytes).unwrap());
}
unsafe extern "C" fn credential(
    generation: u64,
    _: u32,
    out: *mut u8,
    capacity: usize,
    written: *mut usize,
    _: *mut c_void,
) -> i32 {
    if generation != 77 {
        return 2;
    }
    let key = b"owned-host-model-key";
    if capacity < key.len() {
        return 1;
    }
    unsafe {
        std::ptr::copy_nonoverlapping(key.as_ptr(), out, key.len());
        *written = key.len();
    }
    0
}
fn wait(rx: &mpsc::Receiver<Value>, kind: &str) -> Value {
    loop {
        let value = rx.recv_timeout(Duration::from_secs(20)).unwrap();
        assert_ne!(value["kind"], "error", "owned backend error: {value}");
        if value["kind"] == kind {
            return value;
        }
    }
}

#[test]
fn direct_supplier_stream_uses_only_maichat_host_credentials() -> anyhow::Result<()> {
    run_case(false)
}
#[test]
fn normal_local_environment_uses_the_trimmed_helper_and_original_store() -> anyhow::Result<()> {
    run_case(true)
}
fn run_case(local_execution: bool) -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}/v1", listener.local_addr()?);
    listener.set_nonblocking(true)?;
    let (observed_tx, observed_rx) = mpsc::channel();
    let server = std::thread::spawn(move || -> anyhow::Result<()> {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    anyhow::ensure!(
                        std::time::Instant::now() < deadline,
                        "owned HTTP accept deadline"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e.into()),
            }
        };
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut bytes = Vec::new();
        let mut buffer = [0_u8; 8192];
        let split = loop {
            let count = stream.read(&mut buffer)?;
            anyhow::ensure!(count > 0, "request ended before headers");
            bytes.extend_from_slice(&buffer[..count]);
            anyhow::ensure!(bytes.len() < 1024 * 1024, "owned request budget");
            if let Some(end) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let headers = String::from_utf8(bytes[..split].to_vec())?;
        anyhow::ensure!(
            headers.starts_with("POST /v1/responses "),
            "unexpected owned model route"
        );
        let length = headers
            .lines()
            .find_map(|line| {
                line.split_once(':').and_then(|(key, value)| {
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
            })
            .ok_or_else(|| anyhow::anyhow!("owned request content-length missing"))?;
        while bytes.len() - split < length {
            let count = stream.read(&mut buffer)?;
            anyhow::ensure!(count > 0, "request body ended");
            bytes.extend_from_slice(&buffer[..count]);
        }
        let auth = headers.lines().find_map(|line| {
            line.split_once(':')
                .filter(|(key, _)| key.eq_ignore_ascii_case("authorization"))
                .map(|(_, value)| value.trim().to_owned())
        });
        anyhow::ensure!(
            auth.as_deref() == Some("Bearer owned-host-model-key"),
            "host model credential was not used"
        );
        let body = std::str::from_utf8(&bytes[split..split + length])?;
        let parsed: Value = serde_json::from_str(body)?;
        anyhow::ensure!(parsed["model"] == "owned-model", "model route changed");
        anyhow::ensure!(
            parsed["reasoning"]["effort"] == "high",
            "host reasoning selection was not used"
        );
        anyhow::ensure!(
            parsed["reasoning"].get("summary").is_none(),
            "unconfirmed reasoning-summary capability was inferred"
        );
        anyhow::ensure!(
            !body.contains("owned-host-model-key") && !body.contains("owned-legacy-codex-key"),
            "credential leaked into model body"
        );
        let item = json!({"type":"message","role":"assistant","id":"owned-answer","content":[{"type":"output_text","text":"Owned native model answer"}]});
        let events = [
            json!({"type":"response.created","response":{"id":"owned-response"}}),
            json!({"type":"response.output_item.done","item":item}),
            json!({"type":"response.completed","response":{"id":"owned-response","usage":{"input_tokens":0,"input_tokens_details":null,"output_tokens":0,"output_tokens_details":null,"total_tokens":0}}}),
        ];
        let sse = events
            .into_iter()
            .map(|value| format!("data: {value}\n\n"))
            .collect::<String>();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            sse.len(),
            sse
        )?;
        stream.flush()?;
        observed_tx.send(())?;
        Ok(())
    });
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    std::fs::write(
        home.path().join("config.toml"),
        "[features]\nrespect_system_proxy=false\n",
    )?;
    if !local_execution {
        std::fs::write(
            home.path().join("environments.toml"),
            "default=\"none\"\ninclude_local=false\n",
        )?;
    }
    let legacy = r#"{"OPENAI_API_KEY":"owned-legacy-codex-key"}"#;
    std::fs::write(home.path().join("auth.json"), legacy)?;
    let mut native_options = json!({"storage_directory":home.path(),"workspace":workspace.path(),"account_generation":77,"model":{"id":"owned-model","base_url":url,"wire_api":"responses", "reasoning_effort":"high", "context_window":1048576, "reasoning_efforts":["low","high","max"]}});
    if local_execution {
        native_options["helper_executable"] = env!("CARGO_BIN_EXE_maichat-codex-helper").into();
    }
    let options = serde_json::to_vec(&native_options)?;
    let (tx, rx) = mpsc::channel::<Value>();
    let tx = Box::new(tx);
    let ctx = (&*tx as *const mpsc::Sender<Value>)
        .cast_mut()
        .cast::<c_void>();
    let mut handle = 0;
    assert_eq!(
        unsafe {
            maichat_codex_engine_create(
                options.as_ptr(),
                options.len(),
                Some(receive),
                ctx,
                Some(credential),
                std::ptr::null_mut(),
                &mut handle,
            )
        },
        OK
    );
    let mut cleanup = Cleanup {
        handle,
        context: Some(tx),
    };
    wait(&rx, "ready");
    let send = |value: Value| {
        let bytes = serde_json::to_vec(&value).unwrap();
        unsafe { maichat_codex_engine_dispatch(handle, bytes.as_ptr(), bytes.len()) }
    };
    assert_eq!(
        send(json!({"command":"start","request_id":"owned-start"})),
        OK
    );
    let started = wait(&rx, "session_started");
    let thread = started["thread_id"].as_str().unwrap();
    assert_eq!(
        send(
            json!({"command":"send","request_id":"owned-input","thread_id":thread,"text":"Owned native model prompt"})
        ),
        OK
    );
    let mut answer = false;
    let mut captured = Vec::new();
    let mut observed_types = std::collections::VecDeque::new();
    loop {
        let event = rx.recv_timeout(Duration::from_secs(20)).map_err(|error|
            anyhow::anyhow!("Owned completion timeout local={local_execution}; recent event types={observed_types:?}: {error}"))?;
        if observed_types.len() == 16 {
            observed_types.pop_front();
        }
        observed_types.push_back((
            event["kind"].as_str().unwrap_or("").to_owned(),
            event["payload"]["msg"]["type"]
                .as_str()
                .unwrap_or("")
                .to_owned(),
        ));
        assert_ne!(event["kind"], "error", "owned backend error: {event}");
        if event["kind"] == "core_event" {
            let msg = &event["payload"]["msg"];
            if matches!(
                msg["type"].as_str(),
                Some(
                    "item_started"
                        | "item_completed"
                        | "agent_message_content_delta"
                        | "task_started"
                        | "task_complete"
                )
            ) {
                captured.push(event.clone());
            }
            assert_ne!(msg["type"], "error", "owned core error: {msg}");
            if msg["type"] == "agent_message" && msg["message"] == "Owned native model answer" {
                answer = true;
            }
            if msg["type"] == "task_complete" {
                assert!(msg["error"].is_null());
                break;
            }
        }
    }
    assert!(answer);
    if let Some(path) = std::env::var_os("MAICHAT_OWNED_EVENT_CAPTURE") {
        std::fs::write(path, serde_json::to_vec_pretty(&captured)?)?;
    }
    assert_eq!(
        send(
            json!({"command":"history", "request_id":"owned-history-1", "thread_id":thread,
                            "cursor":null, "limit":1})
        ),
        OK
    );
    let first = wait(&rx, "history_page");
    assert_eq!(first["request_id"], "owned-history-1");
    assert_eq!(first["payload"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["payload"]["items"][0]["item"]["id"], "owned-answer");
    assert_eq!(first["payload"]["items"][0]["item"]["type"], "AgentMessage");
    let cursor = first["payload"]["next_cursor"]
        .as_str()
        .expect("original older-item cursor");
    assert_eq!(
        send(
            json!({"command":"history", "request_id":"owned-history-2", "thread_id":thread,
                            "cursor":cursor, "limit":1})
        ),
        OK
    );
    let second = wait(&rx, "history_page");
    assert_eq!(second["payload"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(second["payload"]["items"][0]["item"]["type"], "UserMessage");
    assert_ne!(second["payload"]["items"][0]["item"]["id"], "owned-answer");
    assert!(second["payload"]["next_cursor"].is_null());
    if let Some(path) = std::env::var_os("MAICHAT_OWNED_HISTORY_CAPTURE") {
        std::fs::write(path, serde_json::to_vec_pretty(&vec![first, second])?)?;
    }
    assert_eq!(
        send(json!({"command":"catalog","request_id":"owned-catalog","cursor":null})),
        OK
    );
    let catalog = wait(&rx, "catalog");
    assert!(
        catalog["payload"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == thread)
    );
    assert_eq!(
        send(json!({"command":"close","request_id":"owned-close-for-resume","thread_id":thread})),
        OK
    );
    wait(&rx, "session_closed");
    assert_eq!(
        send(json!({"command":"resume","request_id":"owned-resume","thread_id":thread})),
        OK
    );
    let resumed = wait(&rx, "session_started");
    assert_eq!(resumed["thread_id"], thread);
    assert_eq!(
        send(
            json!({"command":"history","request_id":"owned-resumed-history","thread_id":thread,"cursor":null,"limit":10})
        ),
        OK
    );
    let restored = wait(&rx, "history_page");
    assert_eq!(restored["payload"]["items"].as_array().unwrap().len(), 2);
    assert!(
        restored["payload"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["item"]["id"] == "owned-answer")
    );
    observed_rx.recv_timeout(Duration::from_secs(2))?;
    assert_eq!(maichat_codex_engine_destroy(handle, 15000), OK);
    cleanup.handle = 0;
    server
        .join()
        .map_err(|_| anyhow::anyhow!("owned HTTP worker panicked"))??;
    assert_eq!(
        std::fs::read_to_string(home.path().join("auth.json"))?,
        legacy
    );
    Ok(())
}
