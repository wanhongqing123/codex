//! Executor-only re-entry points from the original local backend. This process
//! owns no Agent, model, account, history, app-server, TUI or login transport.
use std::path::Path;

fn main() {
    let mut args = std::env::args_os();
    let executable = args.next().unwrap_or_default();
    #[cfg(target_os = "linux")]
    if Path::new(&executable)
        .file_name()
        .is_some_and(|name| name == "codex-linux-sandbox")
    {
        codex_linux_sandbox::run_main();
    }
    let _ = Path::new(&executable);
    let operation = args.next().unwrap_or_default();
    #[cfg(unix)]
    if operation == codex_exec_server::CODEX_ARG0_EXEC_HELPER_ARG1 {
        codex_exec_server::run_arg0_exec_helper_main();
    }
    if operation == codex_exec_server::CODEX_FS_HELPER_ARG1 {
        codex_exec_server::run_fs_helper_main();
    }
    #[cfg(windows)]
    {
        if operation == codex_sandboxing::CODEX_WINDOWS_MXC_ARG1 {
            codex_sandboxing::run_windows_mxc_main();
        }
        if operation == codex_windows_sandbox::CODEX_WINDOWS_SANDBOX_ARG1 {
            codex_windows_sandbox::run_windows_sandbox_wrapper_main();
        }
    }
    if operation == codex_apply_patch::CODEX_CORE_APPLY_PATCH_ARG1 {
        let patch = args.next().and_then(|value| value.into_string().ok());
        let result = patch.and_then(|patch| {
            let cwd = codex_utils_absolute_path::AbsolutePathBuf::current_dir().ok()?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()?;
            let mut stdout = std::io::stdout();
            let mut stderr = std::io::stderr();
            Some(
                runtime
                    .block_on(codex_apply_patch::apply_patch(
                        &patch,
                        &cwd.into(),
                        &mut stdout,
                        &mut stderr,
                        codex_exec_server::LOCAL_FS.as_ref(),
                        None,
                    ))
                    .is_ok(),
            )
        });
        std::process::exit(if result == Some(true) { 0 } else { 1 });
    }
    eprintln!("Only internal executor operations are supported.");
    std::process::exit(64);
}
