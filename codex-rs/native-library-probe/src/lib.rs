//! Build/link feasibility probe, not a production embedding API.
//!
//! The exported runner references the real app-server entry point so the native
//! linker must include its execution path, rather than just an ABI version stub.

/// Returns the version of this experimental C ABI.
#[unsafe(no_mangle)]
pub extern "C" fn codex_native_probe_abi_version() -> u32 {
    1
}

/// Runs the real app-server on the host process's stdin/stdout until shutdown.
///
/// This blocking, single-invocation probe must run outside any Tokio runtime.
/// Set CODEX_HOME and CODEX_NATIVE_PROBE_EXECUTABLE before starting the host.
/// The latter must point to an absolute Codex executable path for helper modes.
/// This probe does not provide a GUI
/// event bridge, helper executable installation, or production lifecycle support.
/// Returns 0 on graceful shutdown, 1 on an I/O/runtime error, 2 on a caught panic,
/// or 3 when app-server requires forced shutdown. Never exits the host process.
#[unsafe(no_mangle)]
pub extern "C" fn codex_native_probe_run_stdio() -> i32 {
    std::panic::catch_unwind(|| {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                eprintln!("codex native probe runtime error: {error}");
                return 1;
            }
        };
        let options = codex_app_server::AppServerRuntimeOptions {
            install_shutdown_signal_handler: false,
            ..Default::default()
        };
        let arg0_paths = codex_arg0::Arg0DispatchPaths {
            codex_self_exe: std::env::var_os("CODEX_NATIVE_PROBE_EXECUTABLE")
                .map(std::path::PathBuf::from),
            ..Default::default()
        };
        let result = runtime.block_on(codex_app_server::run_main_with_transport_options(
            arg0_paths,
            Default::default(),
            Default::default(),
            false,
            false,
            codex_app_server::AppServerTransport::Stdio,
            codex_protocol::protocol::SessionSource::Exec,
            Default::default(),
            options,
        ));
        // A DLL must not hang indefinitely while dropping blocked I/O tasks.
        runtime.shutdown_timeout(std::time::Duration::from_secs(2));
        match result {
            Ok(codex_app_server::AppServerExit::Graceful) => 0,
            Ok(codex_app_server::AppServerExit::Forced) => 3,
            Err(error) => {
                eprintln!("codex native probe app-server error: {error}");
                1
            }
        }
    })
    .unwrap_or(2)
}
