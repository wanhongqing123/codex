//! Native host route selection, same-provider updates and cold resume. All
//! suppliers, credentials and account directories are owned test fixtures.
use codex_maichat_agent::native::*;
use serde_json::{Value, json};
use std::{
    ffi::c_void,
    io::{Read, Write},
    net::TcpListener,
    sync::{Mutex, mpsc},
    time::Duration,
};
struct Context {
    tx: mpsc::Sender<Value>,
    bindings: Mutex<Vec<String>>,
}
struct Cleanup {
    handle: u64,
    context: Option<Box<Context>>,
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        if self.handle != 0 && maichat_codex_engine_destroy(self.handle, 15000) != OK {
            if let Some(context) = self.context.take() {
                let _ = Box::leak(context);
            }
        }
    }
}
unsafe extern "C" fn event(data: *const u8, len: usize, ctx: *mut c_void) {
    let context = unsafe { &*(ctx as *const Context) };
    if let Ok(value) = serde_json::from_slice(unsafe { std::slice::from_raw_parts(data, len) }) {
        let _ = context.tx.send(value);
    }
}
unsafe extern "C" fn key(
    generation: u64,
    binding: *const u8,
    len: usize,
    _refresh: u32,
    out: *mut u8,
    cap: usize,
    written: *mut usize,
    ctx: *mut c_void,
) -> i32 {
    if generation != 91 {
        return 2;
    }
    let Ok(binding) = std::str::from_utf8(unsafe { std::slice::from_raw_parts(binding, len) })
    else {
        return 2;
    };
    let value = match binding {
        "owned-provider-A" => b"owned-key-A".as_slice(),
        "owned-provider-B" => b"owned-key-B".as_slice(),
        _ => return 2,
    };
    if cap < value.len() {
        return 1;
    }
    unsafe {
        std::ptr::copy_nonoverlapping(value.as_ptr(), out, value.len());
        *written = value.len();
    }
    if let Ok(mut calls) = unsafe { &*(ctx as *const Context) }.bindings.lock() {
        calls.push(binding.to_owned());
    }
    0
}
fn wait(rx: &mpsc::Receiver<Value>, kind: &str, request: &str) -> anyhow::Result<Value> {
    loop {
        let v = rx.recv_timeout(Duration::from_secs(20))?;
        if v["request_id"] == request && v["kind"] == kind {
            return Ok(v);
        }
        anyhow::ensure!(
            v["kind"] != "error",
            "Owned route operation failed: {}",
            v["payload"]
        );
    }
}
fn model(id: &str, url: &str) -> Value {
    json!({"id":id,"base_url":url,"wire_api":"responses",
    "reasoning_effort":"high","reasoning_efforts":["low","high"],"context_window":1048576})
}
#[test]
fn native_routes_keep_credentials_and_reject_cross_provider_mutation() -> anyhow::Result<()> {
    assert_ne!(maichat_codex_capabilities() & 512, 0);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    let server = std::thread::spawn(move || -> anyhow::Result<Vec<(String, bool)>> {
        let mut observed = Vec::new();
        for round in 0..5 {
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            let mut stream = loop {
                match listener.accept() {
                    Ok((s, _)) => break s,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        anyhow::ensure!(
                            std::time::Instant::now() < deadline,
                            "Owned HTTP deadline"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => return Err(e.into()),
                }
            };
            // Accepted sockets can inherit the nonblocking listener on macOS.
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            let mut bytes = Vec::new();
            let mut buf = [0u8; 8192];
            let split = loop {
                let n = stream.read(&mut buf)?;
                anyhow::ensure!(n > 0, "Missing owned request");
                bytes.extend_from_slice(&buf[..n]);
                anyhow::ensure!(bytes.len() < 1024 * 1024, "Owned request budget");
                if let Some(p) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                    break p + 4;
                }
            };
            let headers = std::str::from_utf8(&bytes[..split])?;
            let provider = if headers.starts_with("POST /a/v1/responses ") {
                "A"
            } else if headers.starts_with("POST /b/v1/responses ") {
                "B"
            } else {
                anyhow::bail!("Wrong owned endpoint")
            };
            let length = headers
                .lines()
                .find_map(|l| {
                    l.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                })
                .ok_or_else(|| anyhow::anyhow!("Missing length"))?;
            let auth = headers.lines().find_map(|l| {
                l.split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                    .map(|(_, v)| v.trim().to_owned())
            });
            anyhow::ensure!(
                auth.as_deref() == Some(format!("Bearer owned-key-{provider}").as_str()),
                "Wrong provider credential"
            );
            while bytes.len() - split < length {
                let n = stream.read(&mut buf)?;
                anyhow::ensure!(n > 0, "Missing body");
                bytes.extend_from_slice(&buf[..n]);
            }
            let body: Value = serde_json::from_slice(&bytes[split..split + length])?;
            // Inspect the delivered instructions, never an assistant's reply
            // or a user's text that happens to discuss a different product.
            let mut instructions = body["instructions"].as_str().unwrap_or_default().to_owned();
            for item in body["input"].as_array().into_iter().flatten() {
                if matches!(item["role"].as_str(), Some("developer" | "system")) {
                    for content in item["content"].as_array().into_iter().flatten() {
                        instructions.push_str(content["text"].as_str().unwrap_or_default());
                    }
                }
            }
            let branded = instructions.contains("MaiChat AI assistant") &&
                instructions.matches("<maichat_surface>").count() == 1 &&
                !instructions.contains("running in the Codex CLI") &&
                instructions.contains("AGENTS.md");
            let expected = if round == 0 {
                "owned-A"
            } else if provider == "A" {
                "owned-A2"
            } else {
                "owned-B"
            };
            anyhow::ensure!(body["model"] == expected, "Wrong selected model");
            if expected == "owned-A2" {
                anyhow::ensure!(
                    body["reasoning"]["effort"] == "low",
                    "Wrong accepted effort"
                );
            }
            let answer = format!("Owned answer {expected}");
            let frames = [
                json!({"type":"response.created","response":{"id":format!("owned-response-{round}")}}),
                json!({"type":"response.output_item.done","item":{"type":"message","role":"assistant","id":format!("owned-answer-{round}"),"content":[{"type":"output_text","text":answer}]}}),
                json!({"type":"response.completed","response":{"id":format!("owned-response-{round}"),"usage":{"input_tokens":0,"input_tokens_details":null,"output_tokens":0,"output_tokens_details":null,"total_tokens":0}}}),
            ];
            let sse = frames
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
            observed.push((expected.to_owned(), branded));
        }
        Ok(observed)
    });
    let home = tempfile::TempDir::new()?;
    let work = tempfile::TempDir::new()?;
    std::fs::write(
        home.path().join("environments.toml"),
        "default=\"none\"\ninclude_local=false\n",
    )?;
    std::fs::write(
        home.path().join("config.toml"),
        "[features]\nrespect_system_proxy=false\n",
    )?;
    let a = format!("http://{addr}/a/v1");
    let b = format!("http://{addr}/b/v1");
    let options = serde_json::to_vec(
        &json!({"storage_directory":home.path(),"workspace":work.path(),"account_generation":91,
        "credential_binding":"owned-provider-A","model":model("owned-A",&a),"model_routes":[
            {"credential_binding":"owned-provider-A","model":model("owned-A2",&a)},
            {"credential_binding":"owned-provider-B","model":model("owned-B",&b)}]}),
    )?;
    let (tx, rx) = mpsc::channel();
    let context = Box::new(Context {
        tx,
        bindings: Mutex::new(Vec::new()),
    });
    let ctx = (&*context as *const Context).cast_mut().cast::<c_void>();
    let mut handle = 0;
    assert_eq!(
        unsafe {
            maichat_codex_engine_create_routed(
                options.as_ptr(),
                options.len(),
                Some(event),
                ctx,
                Some(key),
                ctx,
                &mut handle,
            )
        },
        OK
    );
    let mut cleanup = Cleanup {
        handle,
        context: Some(context),
    };
    wait(&rx, "ready", "")?;
    let send = |v: Value| {
        let data = serde_json::to_vec(&v).unwrap();
        assert_eq!(
            unsafe { maichat_codex_engine_dispatch(handle, data.as_ptr(), data.len()) },
            OK
        );
    };
    send(json!({"command":"start","request_id":"start-A"}));
    let started = wait(&rx, "session_started", "start-A")?;
    let first = started["thread_id"].as_str().unwrap().to_owned();
    // The following model switch must also change a populated thread.
    send(json!({"command":"send","request_id":"identity","thread_id":first,"text":"Who are you?"}));
    loop {
        let event = rx.recv_timeout(Duration::from_secs(20))?;
        anyhow::ensure!(event["kind"] != "error", "Initial identity request failed");
        if event["kind"] == "core_event" && event["payload"]["msg"]["type"] == "task_complete" {
            assert!(event["payload"]["msg"]["error"].is_null());
            break;
        }
    }
    send(json!({"command":"permission_policy","request_id":"initial","thread_id":first}));
    assert_eq!(
        wait(&rx, "permission_policy", "initial")?["payload"]["policy"],
        "ask"
    );
    for policy in ["assisted", "full_access", "ask", "assisted"] {
        send(
            json!({"command":"select_permission_policy","request_id":"pick","thread_id":first,"policy":policy}),
        );
        assert_eq!(
            wait(&rx, "permission_policy", "pick")?["payload"]["policy"],
            policy
        );
    }
    send(json!({"command":"model_configuration","request_id":"model-A","thread_id":first}));
    let state = wait(&rx, "model_configuration", "model-A")?;
    assert_eq!(state["payload"]["model"], "owned-A");
    assert_eq!(state["payload"]["choices"].as_array().unwrap().len(), 2);
    send(
        json!({"command":"select_model","request_id":"forbidden","thread_id":first,"model_route":"owned-B"}),
    );
    let rejected = wait(&rx, "error", "forbidden")?;
    assert_eq!(
        rejected["payload"],
        "new_conversation_required_for_provider_change"
    );
    send(
        json!({"command":"select_model","request_id":"select-A2","thread_id":first,"model_route":"owned-A2","effort":"low"}),
    );
    let changed = wait(&rx, "model_configuration", "select-A2")?;
    assert_eq!(changed["payload"]["model"], "owned-A2");
    assert_eq!(changed["payload"]["effort"], "low");
    if let Some(path) = std::env::var_os("MAICHAT_OWNED_MODEL_CONFIGURATION_CAPTURE") {
        std::fs::write(path, serde_json::to_vec_pretty(&changed)?)?;
    }
    send(json!({"command":"resume","request_id":"warm-A2","thread_id":first}));
    let warm = wait(&rx, "session_started", "warm-A2")?;
    assert_eq!(warm["payload"]["model"], "owned-A2");
    assert_eq!(warm["payload"]["reasoning_effort"], "low");
    send(json!({"command":"start","request_id":"start-B","model_route":"owned-B"}));
    let started = wait(&rx, "session_started", "start-B")?;
    let second = started["thread_id"].as_str().unwrap().to_owned();
    assert_ne!(first, second);
    send(
        json!({"command":"send","request_id":"input-A2","thread_id":first,"text":"Owned A prompt"}),
    );
    send(
        json!({"command":"send","request_id":"input-B","thread_id":second,"text":"Owned B prompt"}),
    );
    let mut done = std::collections::HashSet::new();
    while done.len() < 2 {
        let v = rx.recv_timeout(Duration::from_secs(20))?;
        anyhow::ensure!(v["kind"] != "error", "Owned routed turn failed");
        if v["kind"] == "core_event" && v["payload"]["msg"]["type"] == "task_complete" {
            assert!(v["payload"]["msg"]["error"].is_null());
            done.insert(v["thread_id"].as_str().unwrap().to_owned());
        }
    }
    assert!(done.contains(&first) && done.contains(&second));
    send(json!({"command":"close","request_id":"close-B","thread_id":second}));
    wait(&rx, "session_closed", "close-B")?;
    send(json!({"command":"resume","request_id":"resume-B","thread_id":second}));
    let resumed = wait(&rx, "session_started", "resume-B")?;
    assert_eq!(resumed["thread_id"], second);
    assert_eq!(resumed["payload"]["model"], "owned-B");
    send(
        json!({"command":"send","request_id":"input-resumed-B","thread_id":second,"text":"Owned resumed prompt"}),
    );
    loop {
        let v = rx.recv_timeout(Duration::from_secs(20))?;
        anyhow::ensure!(v["kind"] != "error", "Owned resumed turn failed");
        if v["kind"] == "core_event" && v["payload"]["msg"]["type"] == "task_complete" {
            assert!(v["payload"]["msg"]["error"].is_null());
            break;
        }
    }
    send(json!({"command":"close","request_id":"close-A2","thread_id":first}));
    wait(&rx, "session_closed", "close-A2")?;
    send(json!({"command":"resume","request_id":"cold-A2","thread_id":first}));
    let cold = wait(&rx, "session_started", "cold-A2")?;
    send(json!({"command":"permission_policy","request_id":"restored","thread_id":first}));
    assert_eq!(
        wait(&rx, "permission_policy", "restored")?["payload"]["policy"],
        "assisted"
    );
    assert_eq!(cold["payload"]["model"], "owned-A2");
    assert_eq!(cold["payload"]["reasoning_effort"], "low");
    send(
        json!({"command":"send","request_id":"input-cold-A2","thread_id":first,"text":"Owned selected model resume"}),
    );
    loop {
        let value = rx.recv_timeout(Duration::from_secs(20))?;
        anyhow::ensure!(value["kind"] != "error", "Owned selected resume failed");
        if value["kind"] == "core_event" && value["payload"]["msg"]["type"] == "task_complete" {
            assert!(value["payload"]["msg"]["error"].is_null());
            break;
        }
    }
    send(json!({"command":"catalog","request_id":"catalog"}));
    let catalog = wait(&rx, "catalog", "catalog")?;
    assert_eq!(catalog["payload"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(maichat_codex_engine_destroy(handle, 15000), OK);
    cleanup.handle = 0;
    let mut observed = server
        .join()
        .map_err(|_| anyhow::anyhow!("Owned HTTP worker panicked"))??;
    observed.sort();
    assert_eq!(
        observed,
        ["owned-A", "owned-A2", "owned-A2", "owned-B", "owned-B"]
            .map(|model| (model.to_owned(), true))
    );
    let bindings = cleanup.context.as_ref().unwrap().bindings.lock().unwrap();
    assert!(
        bindings.iter().any(|s| s == "owned-provider-A")
            && bindings.iter().any(|s| s == "owned-provider-B")
    );
    Ok(())
}
