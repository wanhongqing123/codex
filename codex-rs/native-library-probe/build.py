#!/usr/bin/env python3
"""Build the real app-server C ABI probe and save per-target evidence."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import time


TARGETS = {
    "macos": ("aarch64-apple-darwin", "cdylib", "libcodex_native_probe.dylib"),
    "ios": ("aarch64-apple-ios", "staticlib", "libcodex_native_probe.a"),
    "ios-dylib": ("aarch64-apple-ios", "cdylib", "libcodex_native_probe.dylib"),
    "ios-sim": ("aarch64-apple-ios-sim", "staticlib", "libcodex_native_probe.a"),
    "android": ("aarch64-linux-android", "cdylib", "libcodex_native_probe.so"),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("platforms", nargs="+", choices=TARGETS)
    args = parser.parse_args()
    workspace = Path(__file__).resolve().parent.parent
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", workspace / "target")).resolve()
    evidence = target_dir / "native-library-probe-logs"
    evidence.mkdir(parents=True, exist_ok=True)
    results = []
    for platform in args.platforms:
        target, crate_type, filename = TARGETS[platform]
        env = os.environ.copy()
        env.setdefault("CARGO_BUILD_JOBS", "4")
        env.setdefault("CARGO_INCREMENTAL", "0")
        env["CARGO_TARGET_DIR"] = str(target_dir)
        if platform.startswith("ios"):
            env.setdefault("IPHONEOS_DEPLOYMENT_TARGET", "17.0")
        if platform == "android":
            ndk = env.get("ANDROID_NDK_HOME") or env.get("ANDROID_NDK_ROOT")
            if not ndk:
                parser.error("Android requires ANDROID_NDK_HOME or ANDROID_NDK_ROOT")
            toolchains = Path(ndk) / "toolchains/llvm/prebuilt"
            prebuilt = next(toolchains.glob("darwin-*"), None)
            if prebuilt is None:
                parser.error(f"No macOS NDK toolchain under {toolchains}")
            env["CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER"] = str(
                prebuilt / "bin/aarch64-linux-android28-clang"
            )
            env["CC_aarch64_linux_android"] = env["CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER"]
            env["CXX_aarch64_linux_android"] = str(prebuilt / "bin/aarch64-linux-android28-clang++")
            env["AR_aarch64_linux_android"] = str(prebuilt / "bin/llvm-ar")
            env["RANLIB_aarch64_linux_android"] = str(prebuilt / "bin/llvm-ranlib")
        command = [
            "cargo", "rustc", "--locked", "-p", "codex-native-library-probe",
            "--lib", "--profile", "dev-small", "--target", target,
            "--crate-type", crate_type,
        ]
        if platform == "android":
            command.extend([
                "--", "-C", "link-arg=-Wl,-z,max-page-size=16384",
                "-C", "link-arg=-Wl,-z,common-page-size=16384",
            ])
        log_path = evidence / f"{platform}.log"
        if shutil.disk_usage(target_dir).free < 4 * 1024**3:
            raise SystemExit("Less than 4 GiB free; stopping before another build")
        print(f"Building {platform}: {' '.join(command)}; log: {log_path}", flush=True)
        started = time.monotonic()
        with log_path.open("w") as log:
            status = subprocess.run(command, cwd=workspace, env=env, stdout=log, stderr=subprocess.STDOUT)
        artifact = target_dir / target / "dev-small" / filename
        # Custom profiles use their own directory, rather than debug/.
        result = {
            "platform": platform, "target": target, "crate_type": crate_type,
            "exit_code": status.returncode,
            "seconds": round(time.monotonic() - started, 1),
            "log": str(log_path),
            "artifact": str(artifact) if status.returncode == 0 and artifact.is_file() else None,
            "command": command,
        }
        results.append(result)
        (evidence / "results.json").write_text(json.dumps(results, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        if status.returncode:
            print("\n".join(log_path.read_text(errors="replace").splitlines()[-35:]), flush=True)
    return int(any(result["exit_code"] != 0 for result in results))


if __name__ == "__main__":
    raise SystemExit(main())
