#!/usr/bin/env python3
"""Export pinned embedded sources without Git metadata or build directories.

Retain all target/build/test path dependencies needed to resolve the embedded
workspace. The product's resolved normal runtime closure is checked separately by
audit.py; test-only source presence never implies a runtime client/server.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib


def git(repository, *arguments):
    return subprocess.check_output(["git", "-C", str(repository), *arguments])


def prune_unused_patches(manifest_path, lock_path, lock):
    unused = lock.get("patch", {}).get("unused", [])
    if not unused:
        return []
    text = manifest_path.read_text(encoding="utf-8")
    table = re.search(r"(?ms)^\[patch\.crates-io\]\n.*?(?=^\[|\Z)", text)
    if not table:
        raise SystemExit("Unused patch table was not found")
    block = table.group()
    for entry in unused:
        block, count = re.subn(r"(?m)^" + re.escape(entry["name"]) + r"\s*=.*\n", "", block)
        if count != 1:
            raise SystemExit("Unused patch declaration was not uniquely found: " + entry["name"])
    manifest_path.write_text(text[:table.start()] + block + text[table.end():], encoding="utf-8")
    lock_text = lock_path.read_text(encoding="utf-8")
    for entry in unused:
        pattern = r"(?ms)^\[\[patch\.unused\]\]\n.*?(?=^\[|\Z)"
        candidates = list(re.finditer(pattern, lock_text))
        matching = [candidate for candidate in candidates
                    if tomllib.loads(candidate.group())["patch"]["unused"][0] == entry]
        if len(matching) != 1:
            raise SystemExit("Unused locked patch was not uniquely found")
        match = matching[0]
        lock_text = lock_text[:match.start()] + lock_text[match.end():]
    lock_path.write_text(lock_text, encoding="utf-8")
    return [entry["name"] for entry in unused]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--ref", default="HEAD", help="Committed source revision; working files are never exported")
    args = parser.parse_args()
    repository = Path(__file__).resolve().parents[2]
    destination = args.destination.absolute()
    if destination.exists():
        raise SystemExit("Destination must not exist; no replacement or merging is performed")
    commit = git(repository, "rev-parse", "--verify", "--end-of-options", args.ref + "^{commit}").decode().strip()
    def manifest_at(path):
        return tomllib.loads(git(repository, "show", commit + ":" + str(path.relative_to(repository))).decode("utf-8"))
    workspace_root = repository / "codex-rs"
    workspace = manifest_at(workspace_root / "Cargo.toml")["workspace"]
    selected = set()
    pending = [workspace_root / "maichat-agent"]
    while pending:
        package = pending.pop().resolve()
        if package in selected:
            continue
        if not package.is_relative_to(workspace_root):
            raise SystemExit("External path dependency cannot be exported: " + str(package))
        selected.add(package)
        manifest = manifest_at(package / "Cargo.toml")
        for table in [manifest, *manifest.get("target", {}).values()]:
            for kind in ("dependencies", "build-dependencies", "dev-dependencies"):
                for name, dependency in table.get(kind, {}).items():
                    if not isinstance(dependency, dict):
                        continue
                    base = package
                    if dependency.get("workspace"):
                        dependency = workspace["dependencies"][name]
                        base = workspace_root
                    if isinstance(dependency, dict) and "path" in dependency:
                        pending.append(base / dependency["path"])
    members = sorted(str(path.relative_to(workspace_root)) for path in selected)
    removed = sorted(member for member in workspace["members"]
                     if (workspace_root / member).resolve() not in selected)
    prefixes = ["codex-rs/" + member.rstrip("/") + "/" for member in removed]
    prefixes.extend(["codex-cli/", "sdk/"])
    selected_prefixes = ["codex-rs/" + member.rstrip("/") + "/" for member in members]
    destination.mkdir(parents=True)
    process = subprocess.Popen(["git", "-C", str(repository), "archive", "--format=tar", commit],
                               stdout=subprocess.PIPE)
    with tarfile.open(fileobj=process.stdout, mode="r|") as archive:
        for entry in archive:
            omitted = False
            for prefix in prefixes:
                if entry.name.startswith(prefix) or entry.name == prefix.rstrip("/"):
                    # A removed frontend can contain an independently selected
                    # test-support crate. Keep only that nested crate, not the
                    # frontend's manifest, executable or transport implementation.
                    nested = [selected for selected in selected_prefixes if selected.startswith(prefix)]
                    if not any(entry.name.startswith(selected) or entry.name == selected.rstrip("/")
                               for selected in nested):
                        omitted = True
                        break
            if omitted:
                continue
            archive.extract(entry, destination, filter="data")
    if process.wait() != 0:
        raise SystemExit("Source archive failed; incomplete destination retained for inspection")
    manifest_path = destination / "codex-rs/Cargo.toml"
    original_manifest = manifest_path.read_text(encoding="utf-8")
    replacement = "members = [\n" + "".join("    " + json.dumps(member) + ",\n" for member in members) + "]"
    compact, count = re.subn(r"members = \[.*?\]", lambda _: replacement,
                            original_manifest, count=1, flags=re.DOTALL)
    if count != 1:
        raise SystemExit("Workspace member replacement failed")
    manifest_path.write_text(compact, encoding="utf-8")
    lock_path = destination / "codex-rs/Cargo.lock"
    original_lock = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    resolution = subprocess.run([args.cargo, "tree", "--offline", "-p", "codex-maichat-agent",
                                 "--edges", "normal", "--prefix", "none", "--format", "{p}"],
                                cwd=manifest_path.parent, capture_output=True, text=True)
    if resolution.returncode:
        raise SystemExit("Offline lock normalization failed; incomplete source retained:\n" + resolution.stderr)
    normalized_lock = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    def packages(lock):
        return {(entry["name"], entry["version"], entry.get("source", "")): entry.get("checksum")
                for entry in lock["package"]}
    before, after = packages(original_lock), packages(normalized_lock)
    if not after.keys() <= before.keys() or any(before[key] != value for key, value in after.items()):
        raise SystemExit("Lock normalization added/changed a pinned dependency; source not accepted")
    # Even unused git patches can force Cargo to open an unrelated Git cache.
    # Remove only declarations Cargo explicitly classified as unused, never a
    # source needed by a retained package or the runtime dependency closure.
    removed_patches = prune_unused_patches(manifest_path, lock_path, normalized_lock)
    files = {}
    for path in sorted(destination.rglob("*")):
        if path.is_file() and not path.is_symlink() and path != destination / "MAI_UPSTREAM.json":
            with path.open("rb") as stream:
                files[str(path.relative_to(destination))] = {
                    "bytes": path.stat().st_size,
                    "sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
                }
    report = {
        "repository": "https://github.com/wanhongqing123/codex",
        "branch": "maichat/agent",
        "exporterSha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "commit": commit,
        "license": "Apache-2.0; retain LICENSE, NOTICE and component notices",
        "localPatches": ["Workspace members restricted to embedded path dependency closure",
                         "Unused lock packages pruned offline; retained versions/sources/checksums unchanged",
                         "Cargo-classified unused Git patch declarations removed"],
        "removedLockPackages": len(before) - len(after),
        "removedUnusedPatches": removed_patches,
        "removedWorkspaceMembers": removed,
        "removedRootPaths": ["codex-cli", "sdk"],
        "sourcePackages": members,
        "files": files,
        "symlinks": {str(path.relative_to(destination)): os.readlink(path)
                     for path in destination.rglob("*") if path.is_symlink()},
        "boundary": "Source export only; registry/git crate vendor and target builds are separate",
    }
    (destination / "MAI_UPSTREAM.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"commit": commit, "files": len(files),
                      "bytes": sum(value["bytes"] for value in files.values()),
                      "removedWorkspaceMembers": len(removed)}, indent=2))


if __name__ == "__main__":
    main()
