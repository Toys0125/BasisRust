"""Build or run the frozen 1,000-player week-sync UDP integration test."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
from datetime import datetime, timezone


ROOT = pathlib.Path(__file__).resolve().parents[2]
SERVER = ROOT / "BasisRustServer"
TEST_NAME = "week_sim::week_sync_1000_players"
LEGACY_TEST_NAME = f"admin_runtime::wire_tests::{TEST_NAME}"


def simulation_test(executable: pathlib.Path) -> str:
    """An exact Rust test filter with zero matches still exits successfully."""
    listing = subprocess.run(
        [str(executable), "--list", "--ignored"], cwd=ROOT, capture_output=True,
        text=True, encoding="utf-8", errors="replace", check=True,
    )
    names = {line.removesuffix(": test") for line in listing.stdout.splitlines()}
    for name in (TEST_NAME, LEGACY_TEST_NAME):
        if name in names:
            return name
    raise ValueError("binary has no supported week simulation test")


def sha256(path: pathlib.Path) -> str:
    with path.open("rb") as source:
        if hasattr(hashlib, "file_digest"):
            return hashlib.file_digest(source, "sha256").hexdigest()
        # Older standalone Python installations have no hashlib.file_digest.
        digest = hashlib.sha256()
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
        return digest.hexdigest()


def source_files() -> list[pathlib.Path]:
    """Include newly tracked modules without recording build products or local captures."""
    result = subprocess.run(
        ["git", "ls-files", "-z", "--", "BasisRustServer/*.rs", "BasisRustServer/*.toml",
         "BasisRustServer/Cargo.lock", "scripts/sim/*.py"],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True,
    )
    paths = [ROOT / os.fsdecode(name) for name in result.stdout.split(b"\0") if name]
    if not paths or not any(path.suffix == ".rs" for path in paths):
        raise ValueError("Git reported no tracked server sources")
    return paths


def audio_inputs(path: pathlib.Path) -> list[pathlib.Path]:
    path = path.resolve(strict=True)
    if path.is_file():
        files = [path]
    elif path.is_dir():
        files = sorted(
            child.resolve() for child in path.iterdir()
            if child.is_file() and child.suffix.lower() in {".opus", ".ogg"}
        )
    else:
        raise ValueError(f"audio path is neither a file nor directory: {path}")
    if not files:
        raise ValueError(f"no .opus or .ogg audio files found at {path}")
    return files


def write_manifest(path: pathlib.Path, manifest: dict) -> None:
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")


def parse_options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audio", required=True, type=pathlib.Path, help="preencoded Ogg Opus file or directory")
    parser.add_argument("--peak", type=int, default=1000)
    parser.add_argument("--hours", type=int, default=168)
    parser.add_argument("--output", type=pathlib.Path, default=pathlib.Path("captures/week-simulation/full"))
    parser.add_argument("--binary", type=pathlib.Path, help="use an existing frozen test executable; skip the build")
    args = parser.parse_args(argv)

    if not 4 <= args.peak <= 1000:
        parser.error("--peak must be between 4 and 1000")
    if not 1 <= args.hours <= 168:
        parser.error("--hours must be between 1 and 168")
    if args.binary and not args.binary.is_file():
        parser.error(f"--binary is not a file: {args.binary}")
    args.output = (ROOT / args.output).resolve()
    if args.output.exists():
        parser.error(f"refusing to overwrite evidence in {args.output}")
    try:
        args.audio = args.audio.resolve(strict=True)
        audio = audio_inputs(args.audio)
        sources = source_files()
        source = [{"path": str(path.relative_to(ROOT)), "sha256": sha256(path)} for path in sources]
    except subprocess.CalledProcessError as error:
        parser.error(f"git ls-files failed: {os.fsdecode(error.stderr).strip()}")
    except (OSError, ValueError) as error:
        parser.error(str(error))
    return args, audio, source


def initial_manifest(args, audio, source):
    git_head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    return {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "git_head": git_head.stdout.strip() if git_head.returncode == 0 else None,
        "git_head_error": git_head.stderr.strip() if git_head.returncode else None,
        "peak": args.peak,
        "hours": args.hours,
        "audio": [{"path": str(path), "sha256": sha256(path)} for path in audio],
        "source": source,
        "build": None,
        "run": None,
        "result_validation": None,
    }


def build_artifacts(build_output):
    artifacts = []
    for line in build_output.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        target = event.get("target", {})
        profile = event.get("profile", {})
        if (event.get("reason") == "compiler-artifact"
                and target.get("name") == "basis_server_core"
                and profile.get("test") is True and event.get("executable")):
            artifacts.append(pathlib.Path(event["executable"]))
    return artifacts


def freeze_binary(args, manifest):
    output = args.output
    manifest_path = output / "manifest.json"
    if args.binary:
        binary = args.binary.resolve(strict=True)
        manifest["build"] = {
            "command": None,
            "binary_input": str(binary),
            "build_skipped": True,
            "source_provenance_note": (
                "The hashes describe the current workspace. The supplied binary may have been built elsewhere."
            ),
        }
    else:
        build_command = [
            "cargo", "test", "--locked", "--release", "-p", "basis-server-core",
            "--lib", "--no-run", "--message-format=json",
        ]
        build_env = os.environ.copy()
        build_env["CARGO_PROFILE_RELEASE_DEBUG"] = "1"
        build_proc = subprocess.run(
            build_command, cwd=SERVER, env=build_env, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
        )
        (output / "build.jsonl").write_text(build_proc.stdout, encoding="utf-8")
        (output / "build.stderr.log").write_text(build_proc.stderr, encoding="utf-8")
        manifest["build"] = {
            "command": build_command,
            "cwd": str(SERVER),
            "CARGO_PROFILE_RELEASE_DEBUG": "1",
            "exit_code": build_proc.returncode,
        }
        write_manifest(manifest_path, manifest)
        if build_proc.returncode:
            print(f"build failed. Evidence saved in {output}", file=sys.stderr)
            return None

        artifacts = build_artifacts(build_proc.stdout)
        if len(artifacts) != 1:
            manifest["build"]["artifact_candidates"] = [str(path) for path in artifacts]
            manifest["build"]["error"] = "expected exactly one basis_server_core test executable"
            write_manifest(manifest_path, manifest)
            print(f"could not identify one test executable. Evidence saved in {output}", file=sys.stderr)
            return None
        binary = artifacts[0]
        manifest["build"]["artifact"] = str(binary)
    executable = output / ("basis-server-core-test.exe" if os.name == "nt" else "basis-server-core-test")
    shutil.copy2(binary, executable)
    manifest["build"].update(frozen_binary=executable.name, binary_sha256=sha256(executable))
    write_manifest(manifest_path, manifest)
    return executable


def run_simulation(args, executable, manifest):
    output = args.output
    manifest_path = output / "manifest.json"
    result_path = output / "result.json"
    run_command = [
        str(executable), "--exact", simulation_test(executable), "--ignored", "--nocapture",
        "--test-threads=1",
    ]
    run_env = os.environ.copy()
    run_env.update({
        "BASIS_WEEK_PEAK_PLAYERS": str(args.peak),
        "BASIS_WEEK_HOURS": str(args.hours),
        "BASIS_WEEK_OUTPUT": str(result_path),
        "BASIS_WEEK_OPUS_FILE": str(args.audio),
        "RAYON_NUM_THREADS": "16",
        "RUST_BACKTRACE": "1",
    })
    manifest["run"] = {
        "command": run_command,
        "cwd": str(ROOT),
        "environment": {key: run_env[key] for key in (
            "BASIS_WEEK_PEAK_PLAYERS", "BASIS_WEEK_HOURS", "BASIS_WEEK_OUTPUT",
            "BASIS_WEEK_OPUS_FILE", "RAYON_NUM_THREADS", "RUST_BACKTRACE",
        )},
        "exit_code": None,
        "status": "running",
        "log": "run.log",
    }
    write_manifest(manifest_path, manifest)
    try:
        with (output / "run.log").open("w", encoding="utf-8", buffering=1) as run_log:
            run_proc = subprocess.run(
                run_command, cwd=ROOT, env=run_env, text=True,
                stdout=run_log, stderr=subprocess.STDOUT, check=False,
            )
    except (KeyboardInterrupt, OSError) as error:
        manifest["run"].update(status="interrupted" if isinstance(error, KeyboardInterrupt) else "failed",
                               error=f"{type(error).__name__}: {error}")
        write_manifest(manifest_path, manifest)
        raise
    manifest["run"].update(exit_code=run_proc.returncode, status="finished")
    write_manifest(manifest_path, manifest)
    return run_proc.returncode


def validate_result(args, audio, manifest):
    output = args.output
    manifest_path = output / "manifest.json"
    result_path = output / "result.json"
    try:
        result = json.loads(result_path.read_text(encoding="utf-8"))
        if not isinstance(result, dict):
            raise ValueError("expected an object in result.json")
        checks = {
            "valid": result.get("valid") is True,
            "requested_peak": result.get("requested_peak") == args.peak,
            "logical_hours": result.get("logical_hours") == args.hours,
            "logical_seconds": result.get("logical_seconds") == args.hours * 3600,
            "observed_peak": args.hours < 19 or result.get("observed_peak") == args.peak,
            "audio_files": len(result.get("audio_files", [])) == len(audio),
            "protocol_errors": result.get("protocol_errors") == 0,
        }
        if not all(checks.values()):
            raise ValueError(f"result did not meet expected values: {checks}")
        manifest["result_validation"] = {"valid": True, "checks": checks}
    except (OSError, TypeError, ValueError) as error:
        manifest["result_validation"] = {"valid": False, "error": str(error)}
        write_manifest(manifest_path, manifest)
        print(f"result validation failed ({error}). Evidence saved in {output}", file=sys.stderr)
        return 2
    write_manifest(manifest_path, manifest)
    print(f"week simulation passed. Evidence saved in {output}")
    return 0


def main(argv=None) -> int:
    args, audio, source = parse_options(argv)
    manifest = initial_manifest(args, audio, source)
    args.output.mkdir(parents=True)
    manifest_path = args.output / "manifest.json"
    write_manifest(manifest_path, manifest)
    try:
        executable = freeze_binary(args, manifest)
        if executable is None:
            return manifest["build"].get("exit_code") or 2
        code = run_simulation(args, executable, manifest)
    except (OSError, ValueError, subprocess.CalledProcessError, KeyboardInterrupt) as error:
        manifest["result_validation"] = {"valid": False, "error": f"{type(error).__name__}: {error}"}
        write_manifest(manifest_path, manifest)
        print(f"week simulation stopped. Evidence saved in {args.output}", file=sys.stderr)
        return 130 if isinstance(error, KeyboardInterrupt) else 2
    if code:
        manifest["result_validation"] = {"valid": False, "error": "test process exited nonzero"}
        write_manifest(manifest_path, manifest)
        print(f"week simulation failed. Evidence saved in {args.output}", file=sys.stderr)
        return code
    return validate_result(args, audio, manifest)
