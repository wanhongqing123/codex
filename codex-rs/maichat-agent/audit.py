#!/usr/bin/env python3
"""Check the embedded target's resolved runtime closure without fetching crates."""
import argparse
import json
from pathlib import Path
import re
import subprocess

FORBIDDEN = {
    "codex-tui", "codex-cli", "codex-app-server", "codex-app-server-daemon",
    "codex-app-server-transport", "codex-app-server-client",
    "codex-app-server-remote-client", "codex-app-server-test-client",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--target", default=None)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    command = [args.cargo, "tree", "--offline", "--locked", "-p", "codex-maichat-agent",
               "--edges", "normal", "--prefix", "none", "--format", "{p}"]
    if args.target:
        command.extend(["--target", args.target])
    result = subprocess.run(command, cwd=Path(__file__).resolve().parent.parent,
                            text=True, capture_output=True, check=True)
    packages = sorted(set(re.findall(r"^(\S+) v", result.stdout, re.MULTILINE)))
    blocked = sorted(FORBIDDEN.intersection(packages))
    report = {
        "target": args.target or "host", "runtimePackages": packages,
        "forbiddenRuntimePackages": blocked,
        "mcpRetained": "codex-mcp" in packages and "codex-rmcp-client" in packages,
        "modelClientRetained": "codex-client" in packages and "codex-http-client" in packages,
        "serverProtocolTypesRetained": "codex-app-server-protocol" in packages,
        "scope": "Cargo runtime dependencies; excludes dev/build; no binary-size or execution claim",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    if blocked or not report["mcpRetained"] or not report["modelClientRetained"]:
        raise SystemExit("Embedded runtime dependency contract failed: " + str(blocked))
    print("Embedded runtime closure passed; MCP and model clients retained.")


if __name__ == "__main__":
    main()
