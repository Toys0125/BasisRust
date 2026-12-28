"""Windows-friendly Unity-policy avatar load test for a Rust or C# server."""

import argparse
import csv
import json
import os
import pathlib
import platform
import shutil
import socket
import subprocess
import tempfile
import time

from .client import avatar_client_command, avatar_motion_options, client_receive_overrides, voice_options
from .io import FIXTURES, ROOT, sha256, write_json
from .process import WINDOWS, ProcessTree, interruptible, require_running, sample_process
from .remote_client import RemoteClient
from .server import (avatar_diagnostics, avatar_population, health, population_matches, prepare_server,
                     select_port, wait_for_avatars, wait_for_server)


def git_revision():
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return "unavailable"


def parse_options(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=pathlib.Path, default=ROOT / ("BasisRustServer/target/release/basis-server-console.exe" if WINDOWS else "BasisRustServer/target/release/basis-server-console"))
    parser.add_argument("--client", type=pathlib.Path, default=ROOT / ("BasisRustClient/target/release/basis-rust-client.exe" if WINDOWS else "BasisRustClient/target/release/basis-rust-client"))
    parser.add_argument("--server-kind", choices=("rust", "csharp"), default="rust")
    parser.add_argument("--server-config", type=pathlib.Path, default=FIXTURES / "avatar-1500-server.xml")
    parser.add_argument("--no-server-avatar-diagnostics", action="store_true", help="disable Rust per-pair timing diagnostics for process-counter comparisons")
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--clients", type=int, default=1000)
    parser.add_argument("--warmup-seconds", type=int, default=15)
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--workers", type=int, default=4, help="Tokio worker count passed through BASIS_CLIENT_TOKIO_WORKERS")
    parser.add_argument("--rayon-threads", type=int, help="optional server RAYON_NUM_THREADS override; 0 selects automatic workers")
    parser.add_argument("--port", type=int, default=0, help="UDP port; 0 selects an available ephemeral port")
    parser.add_argument("--health-port", type=int, default=0, help="health port; 0 selects an available ephemeral port")
    parser.add_argument("--remote-ssh", help="SSH destination for a Linux load generator")
    parser.add_argument("--remote-root", help="isolated matching-revision worktree on the remote host")
    parser.add_argument("--remote-output", help="new remote artifact directory")
    parser.add_argument("--server-ip", default="127.0.0.1")
    parser.add_argument("--voice-audio-folder", type=pathlib.Path, help="enable measured voice traffic from this Ogg Opus folder (local clients only)")
    parser.add_argument("--voice-speaker-percent", type=int,
                        help="10 by default with audio, or 0 for a matched silent control")
    parser.add_argument("--no-voice-reencode", action="store_true", help="use pre-encoded Unity-compatible 20 ms Opus packets")
    parser.add_argument("--no-client-shared-receive", action="store_true",
                        help="force per-client receive tasks; on Linux the shared epoll receiver defaults on and "
                             "discards unreliable payloads for non-observer clients, which silently starves voice")
    parser.add_argument("--client-voice-all-clients", action="store_true",
                        help="disable the Linux bulk-unreliable receive filter for every client; automatic when "
                             "--voice-audio-folder is supplied, optional for the avatar baseline")
    parser.add_argument("--max-server-working-set-mib", type=int, help="stop measurement at this server working set; voice and matched silent control default=24576 MiB, otherwise unlimited; 0 disables")
    parser.add_argument("--post-client-seconds", type=int, default=0, help="observe server memory/health after clients exit before stopping the server")
    args = parser.parse_args(argv)
    if args.voice_speaker_percent is None and args.voice_audio_folder:
        args.voice_speaker_percent = 10
    if args.max_server_working_set_mib is None:
        args.max_server_working_set_mib = 24576 if args.voice_speaker_percent is not None else 0
    if args.max_server_working_set_mib < 0:
        parser.error("server working set limit must be >=0")
    if args.post_client_seconds < 0:
        parser.error("post-client seconds must be >=0")
    if args.server_kind == "csharp" and args.remote_ssh:
        parser.error("C# comparison currently supports local clients only")
    if args.voice_audio_folder and args.remote_ssh:
        parser.error("voice measurements currently support local clients only")
    if args.voice_speaker_percent is not None and not 0 <= args.voice_speaker_percent <= 100:
        parser.error("voice speaker percent must be between 0 and 100")
    if args.voice_speaker_percent and not args.voice_audio_folder:
        parser.error("a positive voice speaker percent requires --voice-audio-folder")
    if args.voice_speaker_percent == 0 and args.voice_audio_folder:
        parser.error("the silent control does not take --voice-audio-folder")
    if args.voice_audio_folder and not args.voice_audio_folder.is_dir():
        parser.error(f"voice audio folder missing: {args.voice_audio_folder}")
    if args.remote_ssh and not (args.remote_root and args.remote_output and args.server_ip != "127.0.0.1"):
        parser.error("remote mode requires --remote-root, --remote-output, and the server LAN IP")
    if args.remote_ssh and (args.remote_ssh.startswith("-") or not all(shutil.which(t) for t in ("ssh", "scp"))):
        parser.error("remote mode requires an SSH destination and ssh/scp on PATH")
    server_bin, client_bin = args.server.resolve(), args.client.resolve()
    output = args.output.resolve()
    if args.clients < 2 or args.warmup_seconds < 0 or args.window_seconds < 1 or args.workers < 1 or (args.rayon_threads is not None and args.rayon_threads < 0):
        parser.error("clients >=2, warmup >=0, window >=1, client workers >=1, and Rayon threads >=0 are required")
    if not server_bin.is_file() or (not args.remote_ssh and not client_bin.is_file()):
        parser.error("build the release server and client first or pass --server/--client")
    if not args.server_config.is_file():
        parser.error(f"server config fixture missing: {args.server_config}")
    if output.exists():
        parser.error(f"output directory already exists: {output}")

    try:
        args.port = select_port(socket.SOCK_DGRAM, args.port)
        args.health_port = select_port(socket.SOCK_STREAM, args.health_port)
    except (ValueError, OSError) as error:
        parser.error(str(error))
    args.server, args.client, args.output = server_bin, client_bin, output
    return args


def commands(args, base, remote):
    server_cmd, config, metadata = prepare_server(args.server_kind, args.server, base, args.server_config,
                                                   args.port, args.health_port)
    server_env, client_env = avatar_diagnostics(
        dict(os.environ, EnableBSRProfiling="false", HealthIncludeBSRProfiling="false",
             EnableConsole="false", BASIS_STATUS_INTERVAL_SECS="5"),
        dict(os.environ, BASIS_CLIENT_TOKIO_WORKERS=str(args.workers), BASIS_AVATAR_DIAGNOSTICS="true"),
        args.output, args.window_seconds,
        enabled=args.server_kind == "rust" and not args.no_server_avatar_diagnostics)
    if args.rayon_threads is not None:
        server_env["RAYON_NUM_THREADS"] = str(args.rayon_threads)
    client_env.update(client_receive_overrides(False, args.client_voice_all_clients,
                                               args.no_client_shared_receive, os.name))
    options = voice_options(args.voice_speaker_percent, args.voice_audio_folder, args.output, client_env,
                            reencode=not args.no_voice_reencode, platform_name=os.name)
    if remote:
        client_cmd = remote.command(args, client_env)
    else:
        client_cmd = avatar_client_command(args.client, FIXTURES / "avatar-1500-client.xml",
                                           args, args.output, avatar_motion_options("fixed"))
        client_cmd.extend(options)
    (args.output / "commands.txt").write_text(" ".join(server_cmd) + "\n" + " ".join(client_cmd) + "\n",
                                               encoding="utf-8")
    return server_cmd, client_cmd, server_env, client_env, config, metadata


def warmup(args, server, client):
    output = args.output
    warmup_started = time.monotonic()
    warmup_ended_early_reason = None
    with (output / "warmup-metrics.csv").open("w", newline="", encoding="utf-8") as stream:
        warmup_writer = csv.DictWriter(stream, fieldnames=["elapsed_seconds", "server_working_set_bytes", "server_commit_charge_bytes", "server_cpu_seconds"])
        warmup_writer.writeheader()
        while time.monotonic() - warmup_started < args.warmup_seconds:
            require_running(server, client)
            sm = sample_process(server.pid)
            if sm is None or server.poll() is not None or client.poll() is not None:
                raise RuntimeError("server/client exited during warmup")
            warmup_writer.writerow({"elapsed_seconds": time.monotonic() - warmup_started,
                                    "server_working_set_bytes": sm["working_set_bytes"],
                                    "server_commit_charge_bytes": sm["commit_charge_bytes"],
                                    "server_cpu_seconds": sm["cpu_seconds"]})
            stream.flush()
            if args.max_server_working_set_mib and sm["working_set_bytes"] >= args.max_server_working_set_mib * 2**19:
                warmup_ended_early_reason = "server working set reached half the memory limit; starting measurement early"
                print(warmup_ended_early_reason, flush=True)
                break
            time.sleep(min(1, max(0, args.warmup_seconds - (time.monotonic() - warmup_started))))
    actual_warmup_seconds = time.monotonic() - warmup_started
    return actual_warmup_seconds, warmup_ended_early_reason


def measure(args, server, client, remote):
    output = args.output
    require_running(server, client)
    if remote:
        remote.mark()
    (output / "observe-start.marker").write_text(f"{time.time():.6f}\n", encoding="utf-8")
    samples_path = output / "process-metrics.csv"
    fields = ["unix_seconds", "phase", "server_cpu_seconds", "server_kernel_cpu_seconds",
              "server_user_cpu_seconds", "server_cpu_percent_of_machine",
              "server_working_set_bytes", "server_commit_charge_bytes", "client_cpu_seconds",
              "client_kernel_cpu_seconds", "client_user_cpu_seconds",
              "client_cpu_percent_of_machine", "client_working_set_bytes", "client_commit_charge_bytes",
              "players_online", "active_states", "client_join_logs"]
    cpus = os.cpu_count() or 1
    with (samples_path.open("w", newline="", encoding="utf-8") as samples_file,
          (output / "health.jsonl").open("w", encoding="utf-8") as health_file,
          (output / "readiness.csv").open("w", newline="", encoding="utf-8") as readiness_file):
        writer = csv.DictWriter(samples_file, fieldnames=fields)
        writer.writeheader()
        readiness = csv.DictWriter(readiness_file, fieldnames=["unix_seconds", "players_online", "active_states", "client_join_logs"])
        readiness.writeheader()
        previous, previous_time = {}, time.monotonic()
        end = previous_time + args.window_seconds
        measurement_stop_reason = None
        while time.monotonic() < end:
            require_running(server, client)
            now = time.monotonic()
            sm = sample_process(server.pid)
            cm = None if args.remote_ssh else sample_process(client.pid)
            if sm is None or (not remote and cm is None):
                raise RuntimeError("Cannot sample server/client during measurement")
            status = health(args.health_port)
            health_file.write(json.dumps({"unix_seconds": time.time(), **status}, sort_keys=True) + "\n")
            health_file.flush()
            counts = avatar_population(status, args.server_kind, output)
            active_peers, active_count = counts["players_online"], counts["active_states"]
            joined_count = len(counts["authenticated_client_indices"]) if args.server_kind == "csharp" else None
            readiness.writerow({"unix_seconds": time.time(), "players_online": active_peers, "active_states": active_count, "client_join_logs": joined_count})
            readiness_file.flush()
            row = {"unix_seconds": time.time(), "phase": "measure",
                   "players_online": active_peers, "active_states": active_count, "client_join_logs": joined_count}
            for label, metrics in (("server", sm), ("client", cm)):
                cpu_seconds = metrics["cpu_seconds"] if metrics else ""
                old_cpu = previous.get(label)
                pct = ((cpu_seconds - old_cpu) / max(now - previous_time, 0.001) / cpus * 100) if metrics and old_cpu is not None else ""
                row.update({f"{label}_cpu_seconds": cpu_seconds,
                            f"{label}_kernel_cpu_seconds": metrics["kernel_cpu_seconds"] if metrics else "",
                            f"{label}_user_cpu_seconds": metrics["user_cpu_seconds"] if metrics else "",
                            f"{label}_cpu_percent_of_machine": pct,
                            f"{label}_working_set_bytes": metrics["working_set_bytes"] if metrics else "",
                            f"{label}_commit_charge_bytes": metrics["commit_charge_bytes"] if metrics else ""})
                if metrics:
                    previous[label] = metrics["cpu_seconds"]
            writer.writerow(row)
            samples_file.flush()
            if not population_matches(counts, args.server_kind, args.clients):
                raise RuntimeError(f"readiness dropped during measurement: peers={active_peers}, active_states={active_count}")
            require_running(server, client)
            if args.max_server_working_set_mib and sm and sm["working_set_bytes"] >= args.max_server_working_set_mib * 2**20:
                measurement_stop_reason = f"server working set reached {sm['working_set_bytes'] / 2**20:.1f} MiB (limit {args.max_server_working_set_mib} MiB)"
                print(f"Measurement stopped: {measurement_stop_reason}", flush=True)
                break
            previous_time = now
            time.sleep(min(2, max(0, end - time.monotonic())))
    return measurement_stop_reason


def stop_client(owner, client, measurement_stop_reason):
    if not measurement_stop_reason:
        time.sleep(2)
    if client.poll() is not None:
        raise RuntimeError(f"client exited unexpectedly: {client.returncode}")
    try:
        client.stdin.write(b"quit 100 0\n")
        client.stdin.flush()
        client.wait(timeout=45)
    except (BrokenPipeError, subprocess.TimeoutExpired):
        owner.stop(client, timeout=20)


def post_client(args, server):
    output = args.output
    post_started = time.monotonic()
    with (output / "post-client-metrics.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["unix_seconds", "elapsed_seconds", "players_online", "server_working_set_bytes", "server_commit_charge_bytes", "server_cpu_seconds"])
        writer.writeheader()
        while time.monotonic() - post_started < args.post_client_seconds:
            metrics = sample_process(server.pid)
            if metrics is None or server.poll() is not None:
                raise RuntimeError("server exited during post-client observation")
            status = health(args.health_port)
            writer.writerow({"unix_seconds": time.time(), "elapsed_seconds": time.monotonic() - post_started,
                             "players_online": status.get("visitors" if args.server_kind == "csharp" else "players_online"),
                             "server_working_set_bytes": metrics["working_set_bytes"],
                             "server_commit_charge_bytes": metrics["commit_charge_bytes"],
                             "server_cpu_seconds": metrics["cpu_seconds"]})
            stream.flush()
            time.sleep(min(1, max(0, args.post_client_seconds - (time.monotonic() - post_started))))


def run_capture(args, base_dir):
    output = args.output
    remote = RemoteClient(args) if args.remote_ssh else None
    server_cmd, client_cmd, server_env, client_env, config, metadata = commands(args, base_dir, remote)
    started = time.time()
    with ((output / "server.log").open("w") as sl, (output / "client.log").open("w") as cl,
          ProcessTree() as owner):
        server = owner.start(server_cmd, cwd=ROOT, env=server_env, stdout=sl, stderr=subprocess.STDOUT)
        wait_for_server(server, args.server_kind, args.health_port, 30, require_empty=True)
        time.sleep(2)
        require_running(server)
        client = owner.start(client_cmd, cwd=ROOT, env=client_env, stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE if remote and remote.relay else cl, stderr=cl)
        process_ids = {"server_pid": server.pid, "client_pid": None if remote else client.pid}
        if remote:
            remote.follow(client)
            process_ids["ssh_process_pid"] = client.pid
        write_json(output / "processes.json", process_ids)
        status = wait_for_avatars(server, client, args.server_kind, args.health_port, args.clients, output, 360)
        write_json(output / "ready-health.json", status)
        actual_warmup_seconds, warmup_ended_early_reason = warmup(args, server, client)
        measurement_stop_reason = measure(args, server, client, remote)
        stop_client(owner, client, measurement_stop_reason)
        if args.post_client_seconds:
            post_client(args, server)
        owner.stop(server, timeout=20)
    shutil.copytree(base_dir / "config", output / "effective-server-config")
    remote_metadata = remote.collect(client, process_ids) if remote else None
    workload = {
        "platform": platform.platform(), "os_name": os.name, "python": platform.python_version(),
        "git_revision": git_revision(), "logical_processors": os.cpu_count() or 1,
        "server_pid": server.pid, "client_pid": client.pid,
        "clients": args.clients, "tokio_workers": args.workers,
        "server_rayon_threads_override": args.rayon_threads,
        "server_kind": args.server_kind,
        "server_avatar_diagnostics": args.server_kind == "rust" and not args.no_server_avatar_diagnostics,
        "readiness_basis": "transport visitors plus client join logs; final observer validates avatar coverage" if args.server_kind == "csharp" else "authenticated players and active avatar states",
        "warmup_seconds": args.warmup_seconds, "measurement_window_seconds": args.window_seconds,
        "actual_warmup_seconds": actual_warmup_seconds,
        "warmup_ended_early_reason": warmup_ended_early_reason,
        "measurement_complete": measurement_stop_reason is None,
        "measurement_stop_reason": measurement_stop_reason,
        "max_server_working_set_mib": args.max_server_working_set_mib,
        "post_client_observation_seconds": args.post_client_seconds,
        "server_port": args.port, "health_port": args.health_port,
        "server_ip": args.server_ip,
        "movement_interval_ms": 20, "jitter_percent": 0, "unity_frame_accumulator_fps": 60,
        "layout": "remote Linux client, zero positional drift" if args.remote_ssh else "colocated, zero positional drift",
        "pose": "valid synthetic deterministic root/body rotation channels; not captured Unity pose",
        "voice": bool(args.voice_audio_folder), "p2p": False, "server_profiling": False,
        "client_shared_receive_disabled": client_env.get("BASIS_CLIENT_SHARED_RECEIVE") == "0",
        "voice_audio_folder": str(args.voice_audio_folder.resolve()) if args.voice_audio_folder else None,
        "voice_speaker_percent": args.voice_speaker_percent if args.voice_audio_folder else 0,
        "voice_frame_duration_ms": 20 if args.voice_audio_folder else None,
        "voice_reencode": not args.no_voice_reencode if args.voice_audio_folder else None,
        "expected_observer_peers": args.clients - 1,
        "server_binary_sha256": metadata["binary_sha256"], "client_binary_sha256": remote_metadata["client_binary_sha256"] if remote_metadata else sha256(args.client),
        "server_config_fixture_sha256": sha256(args.server_config),
        "client_config_fixture_sha256": remote_metadata["client_config_fixture_sha256"] if remote_metadata else sha256(FIXTURES / "avatar-1500-client.xml"),
        "server_config_local_copy_sha256": sha256(config),
        "server_config_files_sha256": {str(path.relative_to(base_dir / "config")): sha256(path) for path in sorted((base_dir / "config").rglob("*.xml"))},
        "server_runtime_files_sha256": {path.name: sha256(path) for path in sorted(args.server.parent.iterdir()) if path.suffix in (".exe", ".dll", ".json")} if args.server_kind == "csharp" else None,
        "relevant_environment": {key: {"server": server_env.get(key), "client": client_env.get(key)}
                                 for key in ("RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS",
                                             "BASIS_UDP_RECEIVE_WORKERS", "BASIS_CLIENT_TOKIO_WORKERS",
                                             "BASIS_VOICE_SEND_WORKERS", "BASIS_VOICE_SERVER_DIAGNOSTIC_CSV", "BASIS_EVENT_DIAGNOSTIC_CSV",
                                             "BASIS_AVATAR_MIN_RECEIVER_SLICES", "BASIS_AVATAR_MAX_RECEIVER_SLICES",
                                             "BASIS_AVATAR_TICK_BUDGET_MS", "BASIS_AVATAR_RECEIVER_CYCLE_BUDGET_MS",
                                             "BASIS_AVATAR_FLUSH_LANES", "BASIS_CLIENT_SHARED_RECEIVE", "BASIS_CLIENT_LOAD_SINK_FILTER",
                                             "EnableBSRProfiling", "HealthIncludeBSRProfiling", "EnableComputeOffload",
                                             "BASIS_AVATAR_DIAGNOSTICS")},
        "server_exit_code": server.returncode, "client_exit_code": client.returncode,
        "started_unix_seconds": started, "finished_unix_seconds": time.time(),
    }
    if remote_metadata:
        workload.update(remote_ssh=args.remote_ssh, remote_root=args.remote_root, remote_output=args.remote_output,
                        server_ip=args.server_ip, client_pid=remote_metadata["client_pid"],
                        client_exit_code=remote_metadata["exit_code"], ssh_process_pid=client.pid,
                        ssh_exit_code=client.returncode,
                        remote_client=remote_metadata)
    write_json(output / "workload.json", workload)
    print(f"Run complete: {output}")
    print("Check readiness.csv, process-metrics.csv, observer.csv, server-pairs.csv, and logs.")


def main(argv=None):
    args = parse_options(argv)
    args.output.mkdir(parents=True)
    with interruptible(), tempfile.TemporaryDirectory(prefix="basis-avatar-server-") as base:
        run_capture(args, pathlib.Path(base))
