use std::ffi::c_void;
use std::sync::mpsc;
use std::time::Duration;

use codex_maichat_agent::native::*;
use serde_json::Value;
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

unsafe extern "C" fn receive(bytes: *const u8, len: usize, context: *mut c_void) {
    // Sender is alive until successful destroy; input is borrowed during callback.
    let sender = unsafe { &*(context as *const mpsc::Sender<Value>) };
    let data = unsafe { std::slice::from_raw_parts(bytes, len) };
    let value = serde_json::from_slice(data).expect("native callback JSON");
    let _ = sender.send(value);
}

unsafe extern "C" fn credential(
    generation: u64,
    _: u32,
    bytes: *mut u8,
    capacity: usize,
    length: *mut usize,
    _: *mut c_void,
) -> i32 {
    if generation != 77 {
        return 2;
    }
    let owned = b"owned-loopback-not-a-real-key";
    if capacity < owned.len() {
        return 1;
    }
    // Native bridge supplies these writable ranges for this callback only.
    unsafe {
        std::ptr::copy_nonoverlapping(owned.as_ptr(), bytes, owned.len());
        *length = owned.len();
    }
    0
}

fn wait(receiver: &mpsc::Receiver<Value>, kind: &str) -> Value {
    loop {
        let value = receiver
            .recv_timeout(Duration::from_secs(15))
            .expect("native callback deadline");
        assert_ne!(
            value["kind"], "error",
            "unexpected owned backend error: {value}"
        );
        if value["kind"] == kind {
            return value;
        }
    }
}

#[test]
fn native_handle_owns_start_interrupt_close_and_callback_fence() -> anyhow::Result<()> {
    assert_eq!(maichat_codex_abi_version(), 3);
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    std::fs::write(
        home.path().join("config.toml"),
        r#"
model = "owned-model"
model_provider = "owned"
[model_providers.owned]
name = "Owned lifecycle only"
base_url = "http://127.0.0.1:9/v1"
wire_api = "responses"
requires_openai_auth = false
"#,
    )?;
    std::fs::write(
        home.path().join("environments.toml"),
        "default = \"none\"\ninclude_local = false\n",
    )?;
    let options = serde_json::to_vec(
        &serde_json::json!({"storage_directory":home.path(),"workspace":workspace.path(),"account_generation":77,
            "model":{"id":"owned-model","base_url":"http://127.0.0.1:9/v1","wire_api":"responses"}}),
    )?;
    let (sender, receiver) = mpsc::channel::<Value>();
    let sender = Box::new(sender);
    let context = (&*sender as *const mpsc::Sender<Value>)
        .cast_mut()
        .cast::<c_void>();
    let mut handle = 0;
    // All buffers/context are owned by this test through the final destroy fence.
    assert_eq!(
        unsafe {
            maichat_codex_engine_create(
                options.as_ptr(),
                options.len(),
                Some(receive),
                context,
                Some(credential),
                std::ptr::null_mut(),
                &mut handle,
            )
        },
        OK
    );
    let mut cleanup = Cleanup {
        handle,
        context: Some(sender),
    };
    assert_ne!(handle, 0);
    wait(&receiver, "ready");
    let dispatch = |value: Value| {
        let bytes = serde_json::to_vec(&value).unwrap();
        // Caller-owned readable bytes live through this synchronous copy.
        unsafe { maichat_codex_engine_dispatch(handle, bytes.as_ptr(), bytes.len()) }
    };
    assert_eq!(
        dispatch(serde_json::json!({"command":"start","request_id":"owned-start"})),
        OK
    );
    let started = wait(&receiver, "session_started");
    let thread = started["thread_id"].as_str().unwrap();
    assert_eq!(started["request_id"], "owned-start");
    // Goal edits live in Core and must not cause an implicit provider turn.
    for (argument, status) in [
        ("review owned fixture", "active"),
        ("status", "active"),
        ("pause", "paused"),
        ("resume", "active"),
        ("clear", ""),
        ("", ""),
    ] {
        assert_eq!(
            dispatch(serde_json::json!({"command":"session_control","thread_id":thread,
                "request_id":"owned-goal","action":"goal","argument":argument})),
            OK
        );
        let result = wait(&receiver, "session_control");
        let goal = &result["payload"]["goal"];
        if status.is_empty() {
            assert!(goal.is_null());
        } else {
            assert_eq!(goal["status"], status);
            assert_eq!(goal["objective"], "review owned fixture");
        }
    }

    assert_eq!(
        dispatch(
            serde_json::json!({"command":"interrupt","request_id":"owned-interrupt","thread_id":thread})
        ),
        OK
    );
    let accepted = wait(&receiver, "accepted");
    assert_eq!(accepted["request_id"], "owned-interrupt");
    assert_eq!(
        dispatch(
            serde_json::json!({"command":"close","request_id":"owned-close","thread_id":thread})
        ),
        OK
    );
    wait(&receiver, "session_closed");
    assert_eq!(maichat_codex_engine_destroy(handle, 15000), OK);
    cleanup.handle = 0;
    assert_eq!(maichat_codex_engine_destroy(handle, 1), INVALID);
    assert_eq!(
        dispatch(serde_json::json!({"command":"start","request_id":"stale"})),
        INVALID
    );
    while receiver.try_recv().is_ok() {}
    std::thread::sleep(Duration::from_millis(30));
    assert!(receiver.try_recv().is_err());
    drop(cleanup);
    Ok(())
}
