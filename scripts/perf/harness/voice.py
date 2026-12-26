"""Prepare reproducible Opus clips and run a local Windows voice/avatar suite."""

import argparse
import concurrent.futures
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time

from .io import ROOT, PERF, sha256, write_json
from .opus import ogg_packets


def workload_command(binaries, output, encoded, name, clients, percent, warmup, window, platform_name):
    executable = ".exe" if platform_name == "nt" else ""
    command = [sys.executable, str(ROOT / "scripts/perf/run-windows-avatar-workload.py"),
               "--server", str(binaries / f"server{executable}"), "--client", str(binaries / f"client{executable}"),
               "--server-config", str(ROOT / "docs/performance/fixtures/avatar-cpu-only-server.xml"),
               "--clients", str(clients), "--workers", "4", "--warmup-seconds", str(warmup),
               "--window-seconds", str(window), "--no-server-avatar-diagnostics", "--output", str(output / name),
               "--client-voice-all-clients"]
    # Every suite run uses the same receive population, including the avatar baseline.
    # The child flag explicitly disables the Linux bulk-unreliable socket filter.
    command.extend(["--voice-speaker-percent", str(percent)])
    if percent:
        command.extend(["--voice-audio-folder", str(encoded), "--no-voice-reencode"])
    if platform_name != "nt":
        # The Linux shared epoll receiver currently discards unreliable voice payloads.
        command.append("--no-client-shared-receive")
    return command


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audio-folder", type=pathlib.Path, required=True)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--clients", type=int, default=1000)
    parser.add_argument("--warmup-seconds", type=int, default=45)
    parser.add_argument("--baseline-seconds", type=int, default=60)
    parser.add_argument("--normal-seconds", type=int, default=120)
    parser.add_argument("--stress-seconds", type=int, default=180)
    parser.add_argument("--client-voice-all-clients", action="store_true",
                        help="compatibility flag; the suite always measures voice reception on every client")
    args = parser.parse_args(argv)
    output = args.output.resolve()
    source = args.audio_folder.resolve()
    if output.exists():
        parser.error(f"output directory already exists: {output}")
    if not source.is_dir():
        parser.error(f"audio folder missing: {source}")
    files = sorted(path for path in source.iterdir() if path.suffix.lower() in (".opus", ".ogg") and path.is_file())
    if not files:
        parser.error(f"no Ogg Opus audio in {source}")
    if args.clients < 2 or args.warmup_seconds < 0 or min(args.baseline_seconds, args.normal_seconds, args.stress_seconds) < 1:
        parser.error("clients >=2, warmup >=0, and all measurement windows >=1 are required")
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        parser.error("ffmpeg and ffprobe must be on PATH")
    output.mkdir(parents=True)
    encoded = output / "audio-20ms-mono"
    encoded.mkdir()
    binaries = output / "binaries"
    binaries.mkdir()
    executable = ".exe" if os.name == "nt" else ""
    for name, path in ((f"server{executable}", ROOT / f"BasisRustServer/target/release/basis-server-console{executable}"),
                       (f"client{executable}", ROOT / f"BasisRustClient/target/release/basis-rust-client{executable}")):
        shutil.copy2(path, binaries / name)

    def encode(item):
        index, path = item
        destination = encoded / f"{index:02d}.opus"
        command = [ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                   "-i", str(path), "-vn", "-ac", "1", "-ar", "48000", "-c:a", "libopus",
                   "-threads", "1", "-b:a", "32000", "-application", "audio", "-frame_duration", "20", str(destination)]
        started = time.monotonic()
        subprocess.run(command, check=True, capture_output=True)
        probe = json.loads(subprocess.check_output([ffprobe, "-v", "error", "-show_streams", "-show_format", "-of", "json", str(destination)], text=True))
        packets = ogg_packets(destination)
        result = {"source": str(path), "source_sha256": sha256(path), "encoded": str(destination),
                  "encoded_sha256": sha256(destination), "packets": len(packets),
                  "max_packet_bytes": max(map(len, packets)), "probe": probe,
                  "encoding_seconds": time.monotonic() - started, "command": command}
        print(f"Encoded {index + 1}/{len(files)}: {len(packets)} packets", flush=True)
        return result

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, os.cpu_count() or 1)) as pool:
        manifest = list(pool.map(encode, enumerate(files)))
    write_json(output / "audio-manifest.json", manifest)
    (output / "source-changes.patch").write_bytes(subprocess.check_output(
        ["git", "diff", "--", "BasisRustClient/crates/basis-client-core/src",
         "BasisRustServer/crates/basis-server-core/src", "BasisRustServer/crates/basis-transport/src",
         "scripts/perf"], cwd=ROOT))
    # Keep the analyzer runnable from the capture, including its package imports.
    for path in (ROOT / "BasisRustClient/crates/basis-client-core/src/voice_diagnostics.rs",
                 PERF / "run-windows-voice-workload.py", PERF / "analyze-windows-voice.py"):
        shutil.copy2(path, output / path.name)
    package = output / "harness"
    package.mkdir()
    for name in ("__init__", "io", "voice", "voice_analysis", "observer", "opus"):
        shutil.copy2(PERF / "harness" / f"{name}.py", package)
    (output / "source-revision.txt").write_text(subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True), encoding="utf-8")
    env = dict(os.environ)
    for key in list(env):
        if key.startswith(("BASIS_", "EnableBSR", "HealthIncludeBSR", "EnableCompute")) or key in ("RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
            env.pop(key)
    runs = [("preflight", min(4, args.clients), 100, 2, 5),
            ("baseline-1000", args.clients, 0, args.warmup_seconds, args.baseline_seconds),
            ("voice-10pct", args.clients, 10, args.warmup_seconds, args.normal_seconds),
            ("voice-100pct", args.clients, 100, args.warmup_seconds, args.stress_seconds)]
    results = []
    for name, clients, percent, warmup, window in runs:
        command = workload_command(binaries, output, encoded, name, clients, percent, warmup, window, os.name)
        print(f"Starting {name}: {clients} clients, {percent}% speaking, {window}s measurement", flush=True)
        with (output / f"{name}-harness.log").open("w", encoding="utf-8") as log:
            process = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        if process.returncode:
            raise RuntimeError(f"{name} failed ({process.returncode}); see {log.name}")
        analyze = [sys.executable, str(ROOT / "scripts/perf/analyze-windows-voice.py"), str(output / name), "--audio-folder", str(encoded)]
        subprocess.run(analyze, cwd=ROOT, check=True)
        result = json.loads((output / name / "validated-summary.json").read_text())
        results.append(result)
        write_json(output / "suite-summary.json", results)
        if not result["valid"]:
            failed = sorted(check for check, passed in result["checks"].items() if not passed)
            raise RuntimeError(f"{name} failed validation checks: {', '.join(failed)}")
    print(f"Suite complete: {output}", flush=True)
