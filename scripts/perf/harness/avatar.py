"""Measure avatar delivery and process CPU on a local Rust or C# server."""

import argparse
import csv
from dataclasses import dataclass
import json
import os
import pathlib
import shutil
import socket
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET

from .capture import summarize_capture
from .client import add_voice_metrics, avatar_client_command, avatar_motion_options, voice_options
from .io import FIXTURES, ROOT, sha256, write_json
from .process import ProcessTree, cpu_list, interruptible, native_sampler, require_running
from .server import (HEALTH_ERRORS, avatar_diagnostics, avatar_population, health, population_matches,
                     prepare_server, select_port, wait_for_avatars, wait_for_server)


@dataclass(frozen=True)
class Profile:
    movement_ms: int
    jitter: int
    batch_size: int
    fixture_name: str

    def motion(self):
        if self.fixture_name == "unity":
            return avatar_motion_options("fixed")
        options = ["--movement-interval-ms", str(self.movement_ms), "--movement-jitter-percent", str(self.jitter)]
        if self.fixture_name == "mixed":
            options.extend(["--no-spread", "--mixed-avatar-cadence"])
        return options


PROFILES = {"unity": Profile(20, 0, 25, "unity"),
            "rust-walk": Profile(90, 10, 10, "walk"),
            "mixed": Profile(90, 0, 10, "mixed")}


def server_fixture(profile, output, send_workers=None, send_budget_percent=None):
    """Patch only a new run-local copy of the selected benchmark policy."""
    fixture = FIXTURES / ("avatar-1500-server.xml" if profile == "unity" else "avatar-cpu-only-server.xml")
    changes = {}
    if profile != "unity":
        changes.update(BSRSMillisecondDefaultInterval=50, BSRSIncreaseRate="0.005")
    if send_workers is not None:
        changes["BSRMaxDegreeOfParallelism"] = send_workers
    if send_budget_percent is not None:
        changes["BSRSendPhaseBudgetPercent"] = send_budget_percent
    if not changes:
        return fixture
    tree = ET.parse(fixture)
    for name, value in changes.items():
        nodes = tree.findall(name)
        if len(nodes) != 1:
            raise ValueError(f"Expected exactly one {name} in {fixture}")
        nodes[0].text = str(value)
    local = output / f"{PROFILES[profile].fixture_name}-server.xml"
    tree.write(local, encoding="utf-8", xml_declaration=True)
    return local


def parse_options(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    suffix = ".exe" if os.name == "nt" else ""
    parser.add_argument("--server", type=pathlib.Path, default=ROOT / f"BasisRustServer/target/release/basis-server-console{suffix}")
    parser.add_argument("--server-kind", choices=("rust", "csharp"), default="rust")
    parser.add_argument("--profile", choices=PROFILES, default="unity",
                        help="Unity policy, 90 ms random walks, or colocated 20/50/90 ms senders")
    parser.add_argument("--ready-timeout", type=int, default=120)
    parser.add_argument("--client", type=pathlib.Path, default=ROOT / f"BasisRustClient/target/release/basis-rust-client{suffix}")
    parser.add_argument("--output", type=pathlib.Path, required=True, help="new directory for logs and CSV output")
    parser.add_argument("--clients", type=int, default=1500)
    parser.add_argument("--additional-avatar-bytes", type=int, default=0,
                        help="synthetic AdditionalAvatarData bytes per update (0..255)")
    parser.add_argument("--warmup-seconds", type=int, default=15)
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--min-applied-ratio", type=float,
                        help="minimum aggregate fraction of eligible poses applied (0..1)")
    parser.add_argument("--min-peer-ratio", type=float, help="minimum eligible fraction per peer (0..1)")
    parser.add_argument("--max-pending-replacements", type=int, help="Rust pending overwrite limit in the window")
    parser.add_argument("--send-workers", type=int, help="BSRMaxDegreeOfParallelism (0 = automatic)")
    parser.add_argument("--send-budget-percent", type=int, help="BSRSendPhaseBudgetPercent (0 = default)")
    parser.add_argument("--port", type=int, default=4296)
    parser.add_argument("--health-port", type=int, default=10666)
    parser.add_argument("--server-cpus", help="optional CPU list, for example 0-7")
    parser.add_argument("--client-cpus", help="optional CPU list, for example 8-15")
    parser.add_argument("--voice-speaker-percent", type=int,
                        help="concurrent speakers (1..100), or 0 for a matched silent control")
    parser.add_argument("--voice-audio-folder", type=pathlib.Path,
                        help="pre-encoded 20 ms Opus clips for the voice workload")
    args = parser.parse_args(argv)

    if args.voice_speaker_percent is not None and not 0 <= args.voice_speaker_percent <= 100:
        parser.error("voice-speaker-percent must be in 0..100")
    if args.voice_speaker_percent:
        if not args.voice_audio_folder or not any(args.voice_audio_folder.glob("*.opus")):
            parser.error("voice-speaker-percent requires --voice-audio-folder with .opus files")
    elif args.voice_audio_folder:
        parser.error("voice-audio-folder requires a positive --voice-speaker-percent")

    server_bin = args.server.resolve()
    client_bin = args.client.resolve()
    output = args.output.resolve()
    if args.min_applied_ratio is not None and not 0 <= args.min_applied_ratio <= 1:
        parser.error("min-applied-ratio must be in 0..1")
    if args.min_peer_ratio is not None and not 0 <= args.min_peer_ratio <= 1:
        parser.error("min-peer-ratio must be in 0..1")
    if args.max_pending_replacements is not None and (args.max_pending_replacements < 0 or args.server_kind != 'rust'):
        parser.error("max-pending-replacements requires Rust and a nonnegative limit")
    if args.send_workers is not None and not 0 <= args.send_workers <= 2**31 - 1:
        parser.error("send-workers must be a nonnegative 32-bit integer")
    if args.send_budget_percent and not 20 <= args.send_budget_percent <= 85:
        parser.error("send-budget-percent must be 0 or 20..85")
    if not 0 <= args.additional_avatar_bytes <= 255:
        parser.error("additional-avatar-bytes must be 0..255")
    if args.clients < 2 or args.warmup_seconds < 0 or args.window_seconds < 1 or args.ready_timeout < 1:
        parser.error("clients must be >=2, warmup >=0, window >=1, and ready-timeout >=1")
    if not server_bin.is_file() or not client_bin.is_file():
        parser.error("build the release server and client first or pass --server/--client")
    if output.exists():
        parser.error(f"output directory already exists: {output}")
    try:
        for cpus in (args.server_cpus, args.client_cpus):
            if cpus:
                cpu_list(cpus)
                if os.name != "nt" and not shutil.which("taskset"):
                    parser.error("taskset is required for CPU affinity on this platform")
        args.port = select_port(socket.SOCK_DGRAM, args.port)
        args.health_port = select_port(socket.SOCK_STREAM, args.health_port)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    args.server, args.client, args.output = server_bin, client_bin, output
    return args


def write_samples(output, samples):
    with (output / "samples.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(samples[0]))
        writer.writeheader()
        writer.writerows(samples)


def finish_samples(output, samples, health_port, health_path):
    # The optional voice boundary request may fail. Close the CPU capture
    # first so its last sample is durable even if the endpoint times out.
    write_samples(output, samples)
    if health_path is not None:
        try:
            health(health_port, health_path)
        except HEALTH_ERRORS as error:
            return f"{type(error).__name__}: {error}"
    return None


def process_sample(processes, sampler, baseline, started):
    row = {"elapsed_seconds": time.monotonic() - started}
    for label, process in processes.items():
        counters = sampler(process.pid)
        row[label + "_cpu_seconds"] = counters["cpu_seconds"] - baseline[label]["cpu_seconds"]
        row[label + "_rss_bytes"] = counters["rss_bytes"]
    return row


def measure(args, server, client, health_path):
    output = args.output
    workers = ("sendWorkers", "sendWorkerCap", "sendBudgetPercent", "sendDuty",
               "pairsPerWorkerMs", "processCpuFraction", "availableCores")
    processes = {"server": server, "client": client}
    sampler = native_sampler()
    require_running(server, client)
    baseline = {label: sampler(process.pid) for label, process in processes.items()}
    samples = []
    with (output / "readiness.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["unix_seconds", "players_online", "active_states", *workers])
        writer.writeheader()
        started = time.monotonic()
        (output / "observe-start.marker").write_text(f"{time.time():.6f}\n", encoding="utf-8")
        deadline = started + args.window_seconds
        try:
            while time.monotonic() < deadline:
                require_running(server, client)
                status = health(args.health_port, health_path)
                require_running(server, client)
                counts = avatar_population(status, args.server_kind, output)
                samples.append(process_sample(processes, sampler, baseline, started))
                timing = (status.get("extended") or {}).get("avatarTiming") or {}
                writer.writerow({"unix_seconds": time.time(), "players_online": counts["players_online"],
                                 "active_states": counts["active_states"] if args.server_kind == "rust" else -1,
                                 **{key: timing.get(key) for key in workers}})
                stream.flush()
                if not population_matches(counts, args.server_kind, args.clients):
                    raise RuntimeError(f"Peer readiness dropped during measurement: {counts}")
                time.sleep(min(1, max(0, deadline - time.monotonic())))
            require_running(server, client)
            samples.append(process_sample(processes, sampler, baseline, started))
        except BaseException:
            if samples:
                write_samples(output, samples)
            raise
    return samples


def warmup(args, server, client):
    deadline = time.monotonic() + args.warmup_seconds
    while time.monotonic() < deadline:
        require_running(server, client)
        counts = avatar_population(health(args.health_port), args.server_kind, args.output)
        if not population_matches(counts, args.server_kind, args.clients):
            raise RuntimeError(f"Peer readiness dropped during warmup: {counts}")
        time.sleep(min(1, max(0, deadline - time.monotonic())))


def workload_metadata(args, server_metadata, fixture, server_config, server_env, client, server):
    profile = PROFILES[args.profile]
    walking = args.profile == "rust-walk"
    mixed = args.profile == "mixed"
    workload = {
        "server_kind": args.server_kind, "server_metadata": server_metadata,
        "client_exit_code": client.returncode, "server_exit_code": server.returncode,
        "window_seconds": args.window_seconds,
        "min_applied_ratio": args.min_applied_ratio,
        "min_peer_ratio": args.min_peer_ratio, "max_pending_replacements": args.max_pending_replacements,
        "sendmmsg": server_env.get("BASIS_AVATAR_SENDMMSG"),
        "send_workers": args.send_workers,
        "send_budget_percent": args.send_budget_percent,
        "additional_avatar_bytes": args.additional_avatar_bytes,
        "profile": args.profile, "clients": args.clients, "connect_batch_size": profile.batch_size,
        "movement_interval_ms": profile.movement_ms, "jitter_percent": profile.jitter,
        "unity_frame_accumulator_fps": None if walking or mixed else 60,
        "layout": "random walk" if walking else "colocated, zero positional drift",
        "pose": "synthetic random walk" if walking or mixed else "synthetic deterministic root/body rotation channels",
        "voice": bool(args.voice_speaker_percent), "p2p": False, "server_profiling": False,
        "expected_observer_peers": args.clients - 1,
        "server_binary_sha256": server_metadata["binary_sha256"], "client_binary_sha256": sha256(args.client),
        "server_config_fixture_sha256": sha256(fixture),
        "client_config_fixture_sha256": sha256(FIXTURES / "avatar-1500-client.xml"),
        "server_config_local_copy_sha256": sha256(server_config),
        "cpu_affinity": {"server": args.server_cpus, "client": args.client_cpus},
    }
    if args.voice_speaker_percent is not None:
        workload.update(voice_speaker_percent=args.voice_speaker_percent,
                        client_shared_receive=False, load_sink_filter=False)
    if args.voice_speaker_percent:
        workload.update(voice_frame_duration_ms=20, audio_sha256={
            p.name: sha256(p) for p in sorted(args.voice_audio_folder.glob("*.opus"))})
    return workload


def run_capture(args, base, notes):
    output = args.output
    profile = PROFILES[args.profile]
    fixture = server_fixture(args.profile, output, args.send_workers, args.send_budget_percent)
    server_cmd, config, metadata = prepare_server(args.server_kind, args.server, base, fixture,
                                                   args.port, args.health_port)
    server_env, client_env = avatar_diagnostics(
        dict(os.environ, EnableBSRProfiling="false", EnableConsole="false", BASIS_STATUS_INTERVAL_SECS="5"),
        dict(os.environ, BASIS_CLIENT_TOKIO_WORKERS="4", BASIS_AVATAR_DIAGNOSTICS="true"),
        output, args.window_seconds, enabled=args.server_kind == "rust")
    client_cmd = avatar_client_command(
        args.client, FIXTURES / "avatar-1500-client.xml", args, output, profile.motion(),
        batch_size=profile.batch_size, extra=["--additional-avatar-bytes", str(args.additional_avatar_bytes)])
    client_cmd.extend(voice_options(args.voice_speaker_percent, args.voice_audio_folder, output, client_env))
    commands = [ProcessTree.command(server_cmd, args.server_cpus), ProcessTree.command(client_cmd, args.client_cpus)]
    (output / "commands.txt").write_text("".join(" ".join(cmd) + "\n" for cmd in commands), encoding="utf-8")
    health_path = output / "health.jsonl" if args.voice_speaker_percent is not None else None

    with (output / "server.log").open("w") as sl, (output / "client.log").open("w") as cl, ProcessTree() as owner:
        server = owner.start(server_cmd, args.server_cpus, cwd=ROOT, env=server_env, stdout=sl, stderr=subprocess.STDOUT)
        wait_for_server(server, args.server_kind, args.health_port, args.ready_timeout, require_empty=True)
        time.sleep(2)
        require_running(server)
        client = owner.start(client_cmd, args.client_cpus, cwd=ROOT, env=client_env, stdin=subprocess.PIPE,
                             stdout=cl, stderr=subprocess.STDOUT)
        status = wait_for_avatars(server, client, args.server_kind, args.health_port,
                                  args.clients, output, args.ready_timeout)
        write_json(output / "ready-health.json", status)
        warmup(args, server, client)
        samples = measure(args, server, client, health_path)
        error = finish_samples(output, samples, args.health_port, health_path)
        if error is not None:
            notes["final_health_error"] = error
        # The applied-gap observer starts with the first packet after the marker.
        time.sleep(2)
        require_running(server, client)
        client.stdin.write(b"quit 100 0\n")
        client.stdin.flush()
        client.wait(timeout=30)
        owner.stop(server, timeout=30)

    write_json(output / "workload.json",
               workload_metadata(args, metadata, fixture, config, server_env, client, server))
    summary = summarize_capture(output, args.clients, args.window_seconds, samples, client.returncode,
                                server.returncode, profile.movement_ms, args.min_applied_ratio,
                                args.min_peer_ratio, args.max_pending_replacements, args.profile == "mixed")
    if args.voice_speaker_percent:
        add_voice_metrics(summary, output, args.clients, args.window_seconds)
    return summary


def main(argv=None):
    args = parse_options(argv)
    args.output.mkdir(parents=True)
    notes = {}
    try:
        with interruptible(), tempfile.TemporaryDirectory(prefix="basis-avatar-server-") as base:
            summary = run_capture(args, pathlib.Path(base), notes)
    except Exception as error:
        summary = {"valid": False, "errors": [str(error)]}
    summary.update(notes)
    write_json(args.output / "summary.json", summary)
    print(json.dumps(summary, indent=2))
    return 0 if summary["valid"] else 1
