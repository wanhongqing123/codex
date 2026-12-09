#!/usr/bin/env python3
"""Package the existing iOS dylib and build a signed device-only test app."""

import argparse
import json
import os
from pathlib import Path
import plistlib
import shutil
import subprocess


def swift_literal(value):
    """Encode a single-line value as a non-interpolated Swift raw string."""
    if not isinstance(value, str) or any(ord(char) < 32 for char in value):
        raise ValueError("Local test settings must be strings without control characters")
    marker = "#"
    while f'"{marker}' in value or f"\\{marker}(" in value:
        marker += "#"
    return f'{marker}"{value}"{marker}'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--team", required=True)
    parser.add_argument("--profile", required=True, help="Existing development profile path, name, or UUID")
    parser.add_argument("--identity", default="Apple Development")
    parser.add_argument("--ca-bundle", type=Path, default=Path("/etc/ssl/cert.pem"), help="Public PEM root certificate bundle")
    parser.add_argument("--credentials-file", type=Path, help="Private JSON input used to generate embedded local Swift test settings")
    args = parser.parse_args()
    source = Path(__file__).resolve().parent
    workspace = source.parent.parent
    output = workspace / "target/ios-native-test"
    ca_data = args.ca_bundle.read_bytes()
    if b"-----BEGIN CERTIFICATE-----" not in ca_data or b"PRIVATE KEY-----" in ca_data:
        parser.error("CA bundle must contain public certificates only")
    (source / "Generated").mkdir(exist_ok=True)
    settings_path = source / "Generated/LocalTestSettings.swift"
    if args.credentials_file or not settings_path.exists():
        settings = {"baseUrl": "https://api.openai.com/v1", "model": "gpt-6.1-sol", "apiKey": ""}
        if args.credentials_file:
            supplied = json.loads(args.credentials_file.read_text())
            if not isinstance(supplied, dict):
                parser.error("Credentials input must be a JSON object")
            settings.update({key: supplied[key] for key in settings if key in supplied})
            if not settings["apiKey"]:
                parser.error("Credentials input must contain a nonempty apiKey")
        try:
            generated = (
                "// Generated local test configuration. Git-ignored; contains an embedded test key.\n"
                "enum LocalTestSettings {\n"
                f"    static let baseURL = {swift_literal(settings['baseUrl'])}\n"
                f"    static let model = {swift_literal(settings['model'])}\n"
                f"    static let apiKey = {swift_literal(settings['apiKey'])}\n"
                "}\n"
            )
        except ValueError as error:
            parser.error(str(error))
        descriptor = os.open(settings_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            stream.write(generated)
        settings_path.chmod(0o600)
    shutil.copy2(args.ca_bundle, source / "Generated/ca-bundle.pem")
    profiles = [Path(args.profile).expanduser()]
    for directory in [Path.home() / "Library/Developer/Xcode/UserData/Provisioning Profiles",
                      Path.home() / "Library/MobileDevice/Provisioning Profiles"]:
        profiles.extend(directory.glob("*.mobileprovision"))
    provision = None
    for path in profiles:
        if not path.is_file():
            continue
        decoded = plistlib.loads(subprocess.check_output(["security", "cms", "-D", "-i", str(path)], stderr=subprocess.DEVNULL))
        if str(path) == args.profile or args.profile in (decoded.get("UUID"), decoded.get("Name")):
            provision = (path, decoded)
            break
    if provision is None:
        parser.error("Could not find the requested installed provisioning profile")
    if args.team not in provision[1].get("TeamIdentifier", []):
        parser.error("The provisioning profile belongs to a different team")
    library = workspace / "target/aarch64-apple-ios/dev-small/libcodex_native_probe.dylib"
    if not library.is_file():
        parser.error("Build the native probe's ios-dylib target first")
    framework = output / "Frameworks/CodexNative.framework"
    framework.mkdir(parents=True, exist_ok=True)
    binary = framework / "CodexNative"
    shutil.copy2(library, binary)
    with (framework / "Info.plist").open("wb") as stream:
        plistlib.dump({
            "CFBundleExecutable": "CodexNative",
            "CFBundleIdentifier": "cc.dob.codexnative.framework",
            "CFBundleName": "CodexNative",
            "CFBundlePackageType": "FMWK",
            "CFBundleVersion": "1",
            "CFBundleShortVersionString": "0.1.0",
            "CFBundleSupportedPlatforms": ["iPhoneOS"],
            "MinimumOSVersion": "17.0",
        }, stream)
    subprocess.run(["install_name_tool", "-id", "@rpath/CodexNative.framework/CodexNative", str(binary)], check=True)
    subprocess.run(["codesign", "--force", "--sign", "-", str(binary)], check=True)
    subprocess.run(["xcodegen", "generate", "--spec", "project.yml"], cwd=source, check=True)
    command = [
        "xcodebuild", "-project", str(source / "CodexNativeTest.xcodeproj"),
        "-scheme", "CodexNativeTest", "-configuration", "Debug", "-sdk", "iphoneos",
        "-destination", "generic/platform=iOS", "-derivedDataPath", str(output / "DerivedData"),
        "CODE_SIGNING_ALLOWED=NO", "CODE_SIGNING_REQUIRED=NO", f"DEVELOPMENT_TEAM={args.team}",
        "build",
    ]
    log = output / "xcodebuild.log"
    with log.open("w") as stream:
        result = subprocess.run(command, cwd=source, stdout=stream, stderr=subprocess.STDOUT)
    if result.returncode:
        print("\n".join(log.read_text(errors="replace").splitlines()[-65:]))
        raise SystemExit(result.returncode)
    app = output / "DerivedData/Build/Products/Debug-iphoneos/CodexNativeTest.app"
    # Sign with the already installed profile, including Xcode-managed wildcard
    # profiles, without registering a new App ID or contacting the signing portal.
    bundle_id = "cc.dob.codexnativeprobe"
    prefix = provision[1]["ApplicationIdentifierPrefix"][0]
    entitlements = {
        "application-identifier": f"{prefix}.{bundle_id}",
        "com.apple.developer.team-identifier": args.team,
        "get-task-allow": provision[1]["Entitlements"].get("get-task-allow", False),
        "keychain-access-groups": [f"{prefix}.{bundle_id}"],
    }
    entitlement_file = output / "development-entitlements.plist"
    with entitlement_file.open("wb") as stream:
        plistlib.dump(entitlements, stream)
    shutil.copy2(provision[0], app / "embedded.mobileprovision")
    for embedded in (app / "Frameworks").glob("*.framework"):
        subprocess.run(["codesign", "--force", "--sign", args.identity, "--generate-entitlement-der", str(embedded)], check=True)
    for embedded in app.glob("*.dylib"):
        subprocess.run(["codesign", "--force", "--sign", args.identity, "--generate-entitlement-der", str(embedded)], check=True)
    subprocess.run(["codesign", "--force", "--sign", args.identity, "--entitlements", str(entitlement_file),
                    "--generate-entitlement-der", str(app)], check=True)
    subprocess.run(["codesign", "--verify", "--deep", "--strict", str(app)], check=True)
    print(app)


if __name__ == "__main__":
    main()
