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
fn live_question_binds_original_handle_and_rejects_replay() -> anyhow::Result<()> {
    run_case(Case::Question)
}
#[test]
fn stopping_turn_expires_the_original_question_handle() -> anyhow::Result<()> {
    run_case(Case::StopQuestion)
}
#[test]
fn original_local_command_executes_and_reaches_the_model_continuation() -> anyhow::Result<()> {
    run_case(Case::LocalExec)
}
#[test]
fn full_access_executes_owned_command_without_prompt() -> anyhow::Result<()> {
    run_case(Case::FullExec)
}
#[test]
fn original_exec_approval_answers_once_and_reaches_real_execution() -> anyhow::Result<()> {
    run_case(Case::ApproveExec)
}
#[test]
fn stop_expires_exec_approval_without_launching_the_command() -> anyhow::Result<()> {
    run_case(Case::StopExec)
}
#[derive(Clone, Copy)]
enum Case {
    Question,
    StopQuestion,
    LocalExec,
    FullExec,
    ApproveExec,
    StopExec,
}
fn run_case(case: Case) -> anyhow::Result<()> {
    let stop = matches!(case, Case::StopQuestion | Case::StopExec);
    let local_execution = matches!(
        case,
        Case::LocalExec | Case::FullExec | Case::ApproveExec | Case::StopExec
    );
    let approval = matches!(case, Case::ApproveExec | Case::StopExec);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}/v1", listener.local_addr()?);
    listener.set_nonblocking(true)?;
    let (observed_tx, observed_rx) = mpsc::channel();
    let http_rounds = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_rounds = std::sync::Arc::clone(&http_rounds);
    let server = std::thread::spawn(move || -> anyhow::Result<()> {
        for round in 0..if stop { 1 } else { 2 } {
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
                !body.contains("owned-host-model-key") && !body.contains("owned-legacy-codex-key"),
                "credential leaked into model body"
            );
            if round == 1 {
                anyhow::ensure!(
                    body.contains(if local_execution {
                        "Owned local execution"
                    } else {
                        "Owned selected"
                    }),
                    "Original question answer missing from model continuation"
                );
            }
            let item = if round == 0 && local_execution {
                let command = if cfg!(windows) {
                    "Write-Output 'Owned local execution'"
                } else {
                    "printf 'Owned local execution'"
                };
                let mut arguments = json!({"cmd":command, "login":false,"max_output_tokens":64});
                if approval {
                    arguments["sandbox_permissions"] = "require_escalated".into();
                    arguments["justification"] = "Owned one-time execution approval".into();
                }
                json!({"type":"function_call", "id":"owned-local-item", "call_id":"owned-local-call",
                       "name":"exec_command", "arguments":arguments.to_string()})
            } else if round == 0 {
                json!({"type":"function_call","id":"owned-question-item","call_id":"owned-ask-call",
                "name":"request_user_input","arguments":json!({"questions":[{"id":"owned_field",
                "header":"Owned", "question":"Choose an owned option", "options":[
                    {"label":"Owned selected","description":"Owned first option"},
                    {"label":"Owned other","description":"Owned second option"}]}]}).to_string()})
            } else {
                json!({"type":"message","role":"assistant","id":"owned-answer","content":[{"type":"output_text","text":"Owned question continuation"}]})
            };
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
            server_rounds.store(round + 1, std::sync::atomic::Ordering::Relaxed);
            observed_tx.send(())?;
        }
        Ok(())
    });
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    std::fs::write(
        home.path().join("config.toml"),
        "approval_policy=\"on-request\"\napprovals_reviewer=\"user\"\n[features]\nrespect_system_proxy=false\n",
    )?;
    if !local_execution {
        std::fs::write(
            home.path().join("environments.toml"),
            "default=\"none\"\ninclude_local=false\n",
        )?;
    }
    let legacy = r#"{"OPENAI_API_KEY":"owned-legacy-codex-key"}"#;
    std::fs::write(home.path().join("auth.json"), legacy)?;
    let mut native_options = json!({"storage_directory":home.path(),"workspace":workspace.path(),"account_generation":77,"model":{"id":"owned-model","base_url":url,"wire_api":"responses"}});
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
    // Exercise the original on-request scenario via the live host control.
    // A config file cannot override the restricted default for a new thread.
    if matches!(case, Case::LocalExec | Case::FullExec) {
        let policy = if matches!(case, Case::FullExec) {
            "full_access"
        } else {
            "assisted"
        };
        assert_eq!(
            send(
                json!({"command":"select_permission_policy","request_id":"pick","thread_id":thread,"policy":policy})
            ),
            OK
        );
        assert_eq!(wait(&rx, "permission_policy")["payload"]["policy"], policy);
    }
    assert_eq!(
        send(
            json!({"command":"send","request_id":"owned-input","thread_id":thread,"text":"Owned native model prompt"})
        ),
        OK
    );
    let mut approval_id = String::new();
    let mut approval_closed = !approval;
    let mut aborted = false;
    if approval {
        let prompt = wait(&rx, "approval");
        // No in-flight escalation may answer or clear this original waiter.
        assert_eq!(
            send(
                json!({"command":"select_permission_policy","request_id":"busy","thread_id":thread,"policy":"full_access"})
            ),
            OK
        );
        loop {
            let response = rx.recv_timeout(Duration::from_secs(20))?;
            if response["request_id"] == "busy" {
                assert_eq!(response["kind"], "error");
                assert_eq!(response["payload"], "permission_policy_rejected");
                break;
            }
        }
        if let Some(path) = std::env::var_os("MAICHAT_OWNED_APPROVAL_CAPTURE") {
            if !stop {
                std::fs::write(path, serde_json::to_vec_pretty(&prompt)?)?;
            }
        }
        approval_id = prompt["payload"]["id"].as_str().unwrap().to_owned();
        assert_ne!(approval_id, "owned-local-call");
        assert_eq!(prompt["payload"]["call_id"], "owned-local-call");
        let allow = prompt["payload"]["choices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|choice| choice["kind"] == "approve")
            .unwrap()["key"]
            .as_str()
            .unwrap();
        assert_eq!(
            send(
                json!({"command":"pending_approvals","request_id":"owned-reopen-approval","thread_id":thread})
            ),
            OK
        );
        let reopened = wait(&rx, "approval");
        assert_eq!(reopened["payload"]["id"], approval_id);
        if stop {
            assert_eq!(
                send(
                    json!({"command":"interrupt","request_id":"owned-stop-approval","thread_id":thread})
                ),
                OK
            );
        } else {
            assert_eq!(
                send(
                    json!({"command":"decide_approval","request_id":"owned-bad-choice","thread_id":thread,
                                  "approval_id":approval_id,"choice_key":"not-offered"})
                ),
                OK
            );
            loop {
                let event = rx.recv_timeout(Duration::from_secs(20))?;
                if event["kind"] == "error" && event["request_id"] == "owned-bad-choice" {
                    break;
                }
            }
            assert_eq!(
                send(
                    json!({"command":"decide_approval","request_id":"owned-allow","thread_id":thread,
                                  "approval_id":approval_id,"choice_key":allow})
                ),
                OK
            );
        }
    }
    if local_execution {
        let mut executed = false;
        let mut answered = false;
        let mut captured = Vec::new();
        let mut observed_types = std::collections::VecDeque::new();
        loop {
            let event = rx.recv_timeout(Duration::from_secs(20)).map_err(|error| anyhow::anyhow!(
                "Owned local completion timeout; HTTP rounds={}; recent event types={observed_types:?}: {error}",
                http_rounds.load(std::sync::atomic::Ordering::Relaxed)))?;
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
            assert_ne!(event["kind"], "error", "Owned command failed: {event}");
            if event["kind"] == "approval_closed" && event["payload"] == approval_id {
                approval_closed = true;
            }
            if stop && approval_closed && aborted {
                break;
            }
            if event["kind"] != "core_event" {
                continue;
            }
            captured.push(event.clone());
            let msg = &event["payload"]["msg"];
            assert_ne!(msg["type"], "error", "Owned Core command failed: {msg}");
            if stop && msg["type"] == "exec_command_begin" {
                panic!("Denied owned command launched before approval");
            }
            if stop && msg["type"] == "turn_aborted" {
                aborted = true;
                if approval_closed {
                    break;
                }
            }
            if msg["type"] == "exec_command_end" && msg["call_id"] == "owned-local-call" {
                assert_eq!(msg["exit_code"], 0, "Owned command result: {msg}");
                assert!(
                    msg["aggregated_output"]
                        .as_str()
                        .unwrap()
                        .contains("Owned local execution")
                );
                executed = true;
            }
            if msg["type"] == "agent_message" && msg["message"] == "Owned question continuation" {
                answered = true;
            }
            if msg["type"] == "task_complete" {
                assert!(msg["error"].is_null());
                break;
            }
        }
        if stop {
            assert!(aborted && approval_closed && !executed);
        } else {
            assert!(
                executed && answered,
                "Owned command did not execute and continue"
            );
        }
        if let Some(path) = std::env::var_os("MAICHAT_OWNED_TOOL_CAPTURE") {
            std::fs::write(path, serde_json::to_vec_pretty(&captured)?)?;
        }
    } else {
        let question = wait(&rx, "question");
        if !stop {
            if let Some(path) = std::env::var_os("MAICHAT_OWNED_QUESTION_CAPTURE") {
                std::fs::write(path, serde_json::to_vec_pretty(&question)?)?;
            }
        }
        let question_id = question["payload"]["id"].as_str().unwrap();
        assert!(!question_id.is_empty());
        assert_ne!(question_id, "owned-ask-call");
        assert_eq!(question["payload"]["call_id"], "owned-ask-call");
        assert_eq!(question["payload"]["questions"][0]["id"], "owned_field");
        assert_eq!(
            send(
                json!({"command":"pending_questions","request_id":"owned-reopen", "thread_id":thread})
            ),
            OK
        );
        let repeated = wait(&rx, "question");
        assert_eq!(repeated["payload"]["id"], question_id);
        assert_eq!(repeated["request_id"], "owned-reopen");
        if stop {
            assert_eq!(
                send(json!({"command":"interrupt", "request_id":"owned-stop", "thread_id":thread})),
                OK
            );
            let mut aborted = false;
            let mut closed = false;
            while !aborted || !closed {
                let event = rx.recv_timeout(Duration::from_secs(20))?;
                assert_ne!(event["kind"], "error", "Owned stop failed: {event}");
                if event["kind"] == "question_closed" {
                    assert_eq!(event["payload"], question_id);
                    closed = true;
                }
                if event["kind"] == "core_event"
                    && event["payload"]["msg"]["type"] == "turn_aborted"
                {
                    aborted = true;
                }
            }
        } else {
            assert_eq!(
                send(
                    json!({"command":"answer_question","request_id":"owned-invalid", "thread_id":thread,
                          "question_id":question_id,"answers":[]})
                ),
                OK
            );
            loop {
                let event = rx.recv_timeout(Duration::from_secs(20))?;
                if event["kind"] == "error" && event["request_id"] == "owned-invalid" {
                    break;
                }
            }
            assert_eq!(
                send(
                    json!({"command":"answer_question","request_id":"owned-answer-input", "thread_id":thread,
                          "question_id":question_id,"answers":[["Owned selected"]]})
                ),
                OK
            );
            let mut completed = false;
            let mut answered = false;
            let mut closed = false;
            while !completed || !closed {
                let event = rx.recv_timeout(Duration::from_secs(20))?;
                assert_ne!(event["kind"], "error", "Owned answer failed: {event}");
                if event["kind"] == "question_closed" {
                    assert_eq!(event["payload"], question_id);
                    closed = true;
                }
                if event["kind"] == "core_event" {
                    let msg = &event["payload"]["msg"];
                    assert_ne!(msg["type"], "error", "Owned Core failed: {msg}");
                    if msg["type"] == "agent_message"
                        && msg["message"] == "Owned question continuation"
                    {
                        answered = true;
                    }
                    if msg["type"] == "task_complete" {
                        assert!(msg["error"].is_null());
                        completed = true;
                    }
                }
            }
            assert!(answered);
        }
        assert_eq!(
            send(
                json!({"command":"answer_question","request_id":"owned-replay", "thread_id":thread,
                          "question_id":question_id,"answers":[["Owned selected"]]})
            ),
            OK
        );
        loop {
            let event = rx.recv_timeout(Duration::from_secs(20))?;
            if event["kind"] == "error" && event["request_id"] == "owned-replay" {
                break;
            }
        }
    }
    while approval && !approval_closed {
        let event = rx.recv_timeout(Duration::from_secs(20))?;
        if event["kind"] == "approval_closed" && event["payload"] == approval_id {
            approval_closed = true;
        }
    }
    if approval {
        assert_eq!(
            send(
                json!({"command":"decide_approval","request_id":"owned-approval-replay","thread_id":thread,
                              "approval_id":approval_id,"choice_key":"0"})
            ),
            OK
        );
        loop {
            let event = rx.recv_timeout(Duration::from_secs(20))?;
            if event["kind"] == "error" && event["request_id"] == "owned-approval-replay" {
                break;
            }
        }
    }
    if local_execution && !stop {
        assert_eq!(
            send(
                json!({"command":"history","request_id":"owned-tool-history",
            "thread_id":thread,"cursor":null,"limit":150})
            ),
            OK
        );
        let history = wait(&rx, "history_page");
        let tool = history["payload"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["item"]["type"] == "CommandExecution")
            .expect("original stored tool");
        let turn_id = tool["turn_id"].as_str().unwrap();
        let item_id = tool["item"]["id"].as_str().unwrap();
        assert_eq!(
            send(
                json!({"command":"tool_field","request_id":"owned-tool-field",
            "thread_id":thread,"turn_id":turn_id,"item_id":item_id,"field":"output",
            "cursor":null,"max_bytes":256})
            ),
            OK
        );
        let page = wait(&rx, "tool_page");
        assert_eq!(page["payload"]["message_id"], item_id);
        assert_eq!(page["payload"]["turn_id"], turn_id);
        assert!(
            page["payload"]["text"]
                .as_str()
                .unwrap()
                .contains("Owned local execution")
        );
        assert!(page["payload"]["next_cursor"].is_null());
        assert_eq!(
            send(
                json!({"command":"tool_field","request_id":"owned-wrong-turn",
            "thread_id":thread,"turn_id":"not-the-original-turn","item_id":item_id,"field":"output",
            "cursor":null,"max_bytes":256})
            ),
            OK
        );
        loop {
            let event = rx.recv_timeout(Duration::from_secs(20))?;
            if event["kind"] == "error" && event["request_id"] == "owned-wrong-turn" {
                break;
            }
        }
    }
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
