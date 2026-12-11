//! Controls for the trimmed original executor entry points. All files belong
//! to fresh test directories; no model, account, Agent server or desktop starts.
use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::TempDir;

fn helper() -> Command {
    Command::new(env!("CARGO_BIN_EXE_maichat-codex-helper"))
}
#[test]
fn public_cli_and_login_are_not_available() -> anyhow::Result<()> {
    for command in ["login", "app-server", "--help"] {
        let result = helper().arg(command).output()?;
        assert_eq!(result.status.code(), Some(64));
        assert!(result.stdout.is_empty());
    }
    Ok(())
}
#[test]
fn original_patch_helper_changes_only_the_owned_fixture() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let result = helper()
        .current_dir(directory.path())
        .args([
            codex_apply_patch::CODEX_CORE_APPLY_PATCH_ARG1,
            "*** Begin Patch\n*** Add File: owned.txt\n+Owned executor body\n*** End Patch\n",
        ])
        .output()?;
    assert!(
        result.status.success(),
        "owned patch failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(directory.path().join("owned.txt"))?,
        "Owned executor body\n"
    );
    Ok(())
}
#[test]
fn original_filesystem_helper_reads_owned_metadata() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let path = directory.path().join("owned.txt");
    std::fs::write(&path, "Owned executor body")?;
    let mut child = helper()
        .arg(codex_exec_server::CODEX_FS_HELPER_ARG1)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take().unwrap();
    writeln!(
        input,
        "{}",
        serde_json::json!({"operation":"fs/getMetadata", "params":{"path":codex_utils_path_uri::PathUri::from_host_native_path(&path)?, "sandbox":null}})
    )?;
    drop(input);
    let result = child.wait_with_output()?;
    assert!(
        result.status.success(),
        "owned metadata helper failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let response: serde_json::Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(response["status"], "ok");
    assert_eq!(response["payload"]["response"]["size"], 19);
    Ok(())
}
#[cfg(unix)]
#[test]
fn original_arg0_helper_preserves_the_requested_child_identity() -> anyhow::Result<()> {
    let result = helper()
        .args([
            codex_exec_server::CODEX_ARG0_EXEC_HELPER_ARG1,
            "owned-argv-zero",
            "/bin/sh",
            "-c",
            "printf '%s' \"$0\"",
        ])
        .output()?;
    assert!(result.status.success());
    assert_eq!(result.stdout, b"owned-argv-zero");
    Ok(())
}
