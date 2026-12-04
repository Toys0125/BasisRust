#!/usr/bin/env python3
"""Run isolated 500-client prerecorded-clip and live-screen-share workloads."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import pathlib
import platform
import signal
import socket
import subprocess
import time
import urllib.request
import xml.etree.ElementTree as ET

from avatar_benchmark import ProcessTree, native_sampler, select_port, write_json
from script_server import ready as server_ready

ROOT = pathlib.Path(__file__).resolve().parents[2]
SERVER_FIXTURE = ROOT / "docs/performance/fixtures/avatar-cpu-only-server.xml"
DEFAULT_SERVER = ROOT / "BasisRustServer/target/release/basis-server-console"
DEFAULT_CLIENT = ROOT / "BasisRustClient/target/release/examples/media-load-client"
MEMORY_LIMIT_BYTES = 4 * 1024**3


def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_events(path: pathlib.Path) -> list[dict]:
    if not path.exists():
        return []
    result = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict):
            result.append(event)
    return result


def validate_matrix(clients: int, shares: list[int], modes: list[str]) -> None:
    if clients < 2 or clients > 500:
        raise ValueError("clients must be between 2 and 500")
    if not shares or any(count < 1 or count > clients for count in shares):
        raise ValueError("shares must be positive and no greater than clients")
    if len(set(shares)) != len(shares):
        raise ValueError("shares must not contain duplicates")
    if not modes or any(mode not in ("clip", "live") for mode in modes):
        raise ValueError("modes must contain clip and/or live")
    if len(set(modes)) != len(modes):
        raise ValueError("modes must not contain duplicates")


def expected_pairs(clients: int, shares: int) -> int:
    """Every client except a stream's own source receives that stream."""
    return shares * (clients - 1)


def config_overrides(port: int, health_port: int, shares: int) -> dict[str, str]:
    # These media-only cases disable generic pre-fanout upload and post-fanout
    # scene caps so the configured 2 Mbps source is not rejected by the
    # unrelated 128 KiB/s default or per-source scene relay governor.
    return {
        "SetPort": str(port),
        "OverrideAutoDiscoveryOfIpv": "true",
        "IPv4Address": "127.0.0.1",
        "HealthCheckHost": "127.0.0.1",
        "HealthCheckPort": str(health_port),
        "HealthIncludeExtendedMetrics": "true",
        "EnableConsole": "false",
        "EnableComputeOffload": "false",
        "MaxUploadBytesPerSecondPerPlayer": "0",
        "MaxSceneRelayMegabitsPerSecondPerPlayer": "0",
        "VideoClipsLocked": "false",
        "VideoClipCacheEnabled": "true",
        "VideoClipCacheMaxMegabytes": "1024",
        "VideoClipCacheServeMegabytesPerSecond": "0",
        "VideoClipMaxMegabytes": "96",
        "VideoClipMaxPerPlayer": "3",
        "ScreenShareLocked": "false",
        "ScreenShareMaxConcurrent": str(max(250, shares)),
        "ScreenShareMaxKilobitsPerSecond": "12000",
        "ScreenShareEgressMegabitsPerSecond": "0",
    }


def write_effective_config(fixture: pathlib.Path, destination: pathlib.Path,
                           overrides: dict[str, str]) -> None:
    tree = ET.parse(fixture)
    root = tree.getroot()
    for name, value in overrides.items():
        node = root.find(name)
        if node is None:
            node = ET.SubElement(root, name)
        node.text = value
    tree.write(destination, encoding="utf-8", xml_declaration=True)


def client_command(client: pathlib.Path, config: pathlib.Path, ip: str, port: int,
                   clients: int, shares: int, mode: str, fixture: pathlib.Path,
                   output: pathlib.Path, marker: pathlib.Path, window: int,
                   timeout: int, workers: int) -> list[str]:
    return [
        str(client), "--config", str(config), "--ip", ip, "--port", str(port),
        "--clients", str(clients), "--shares", str(shares), "--mode", mode,
        "--fixture", str(fixture), "--output", str(output), "--start-file", str(marker),
        "--window-seconds", str(window), "--timeout-seconds", str(timeout),
        "--workers", str(workers),
    ]


def run_deadline_seconds(mode: str, window_seconds: int, timeout_seconds: int) -> int:
    if mode == "clip":
        return timeout_seconds
    if mode == "live":
        return window_seconds + 10
    raise ValueError(f"unsupported mode: {mode}")


def classify_failure(ready_seen: bool, final: dict | None, error: str | None) -> str | None:
    if error:
        return "setup" if not ready_seen else "run"
    if not ready_seen:
        return "setup"
    if final is None:
        return "run"
    if final.get("valid") is not True:
        return "capacity" if final.get("measurement_start") or final.get("event") == "final" else "run"
    return None


def summarize_client(final: dict | None, mode: str, shares: int, clients: int,
                     client_exit: int | None, server_exit: int | None,
                     failure: str | None) -> dict:
    expected = expected_pairs(clients, shares)
    final = final or {}
    result = {
        "valid": False,
        "failure_class": failure,
        "mode": mode,
        "shares": shares,
        "clients": clients,
        "expected_pairs": expected,
        "client_exit": client_exit,
        "server_exit": server_exit,
        "client_final": final,
    }
    if failure is None:
        checks = {
            "client_valid": final.get("valid") is True,
            "mode_matches": final.get("mode") == mode,
            "connected_clients": final.get("connected") == clients,
            "fanout_matches": final.get("expected_pairs") == expected,
            "all_pairs_complete": final.get("completed_pairs") == expected,
            "source_frames_positive": final.get("source_frames", 0) > 0,
            "received_chunks_positive": final.get("received_chunks", 0) > 0,
            "zero_send_errors": final.get("send_errors", 0) == 0,
            "zero_integrity_errors": final.get("integrity_errors", 0) == 0,
            "zero_malformed": final.get("malformed", 0) == 0,
            "zero_refusals": final.get("refusals", 0) == 0,
            "client_shutdown": client_exit == 0,
            "server_shutdown": server_exit == 0,
        }
        result["checks"] = checks
        result["failed_checks"] = [name for name, passed in checks.items() if not passed]
        result["valid"] = all(checks.values())
        if not result["valid"]:
            result["failure_class"] = (
                "run" if client_exit != 0 or server_exit != 0 else "capacity"
            )
    return result


def health(port: int) -> dict:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(f"http://127.0.0.1:{port}/health", timeout=2) as response:
        value = json.loads(response.read())
    return value if isinstance(value, dict) else {}


def source_manifest() -> dict:
    def git(*args: str) -> bytes:
        return subprocess.check_output(["git", *args], cwd=ROOT)

    revision = git("rev-parse", "HEAD").decode().strip()
    status = git("status", "--porcelain=v1", "-z").decode(errors="replace")
    diff = git("diff", "--binary", "HEAD")
    changed = git("diff", "HEAD", "--name-only", "-z").split(b"\0")
    untracked = git("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")
    candidates = {item.decode(errors="replace") for item in changed + untracked if item}
    untracked_sources = {
        item.decode(errors="replace") for item in untracked if item
        and pathlib.Path(item.decode(errors="replace")).suffix in {".rs", ".py", ".toml", ".xml"}
    }
    source_hashes = {
        name: sha256(ROOT / name)
        for name in sorted(candidates)
        if (ROOT / name).is_file() and pathlib.Path(name).suffix in {".rs", ".py", ".toml", ".xml"}
    }
    diff_parts = [diff]
    for name in sorted(untracked_sources):
        result = subprocess.run(
            ["git", "diff", "--no-index", "--binary", "--", os.devnull, name],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        if result.returncode in (0, 1):
            diff_parts.append(result.stdout)
    complete_diff = b"\n".join(part.rstrip(b"\n") for part in diff_parts if part)
    return {
        "revision": revision,
        "status_porcelain": status,
        "dirty_diff_sha256": hashlib.sha256(complete_diff).hexdigest(),
        "source_sha256": source_hashes,
    }, complete_diff


def stop_processes(processes: list[subprocess.Popen], timeout: float = 45) -> None:
    deadline = time.monotonic() + timeout
    for process in reversed(processes):
        if process.poll() is not None:
            continue
        try:
            if os.name == "nt":
                process.send_signal(signal.CTRL_BREAK_EVENT)
            else:
                os.killpg(process.pid, signal.SIGINT)
        except OSError:
            pass
    for process in reversed(processes):
        if process.poll() is None:
            try:
                process.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
    alive = [process for process in processes if process.poll() is None]
    for process in alive:
        try:
            if os.name == "nt":
                process.kill()
            else:
                os.killpg(process.pid, signal.SIGKILL)
        except OSError:
            pass
    kill_deadline = time.monotonic() + 5
    for process in alive:
        try:
            process.wait(timeout=max(0, kill_deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            pass


def run_case(args, mode: str, shares: int, fixture: pathlib.Path,
             output: pathlib.Path, sampler) -> dict:
    output.mkdir(parents=True)
    ports = select_port(socket.SOCK_DGRAM, 0), select_port(socket.SOCK_STREAM, 0)
    port, health_port = ports
    base_dir = output / "server-base"
    config = base_dir / "config" / "config.xml"
    config.parent.mkdir(parents=True)
    overrides = config_overrides(port, health_port, shares)
    write_effective_config(args.server_fixture, config, overrides)
    marker = output / "start.marker"
    client_events = output / "client.jsonl"
    server_events = output / "health.jsonl"
    samples_path = output / "process-samples.csv"
    server_cmd = [str(args.server), "--base-dir", str(base_dir),
                  "--port", str(port), "--no-console", "--health-host", "127.0.0.1",
                  "--health-port", str(health_port)]
    client_cmd = client_command(args.client, args.client_config, "127.0.0.1", port, args.clients,
                                shares, mode, fixture, client_events, marker,
                                args.window_seconds, args.timeout_seconds, args.workers)
    commands = {"server": server_cmd, "client": client_cmd}
    write_json(output / "commands.json", commands)
    metadata = {
        "mode": mode, "shares": shares, "clients": args.clients,
        "window_seconds": args.window_seconds, "timeout_seconds": args.timeout_seconds,
        "setup_timeout_seconds": args.setup_timeout_seconds, "workers": args.workers,
        "expected_pairs": expected_pairs(args.clients, shares),
        "client_config": str(args.client_config), "client_config_sha256": sha256(args.client_config),
        "fixture": str(fixture), "fixture_bytes": fixture.stat().st_size,
        "fixture_sha256": sha256(fixture), "server_sha256": sha256(args.server),
        "client_sha256": sha256(args.client), "config_sha256": sha256(config),
        "effective_config": overrides, "server_command": server_cmd,
        "client_command": client_cmd, "source_rate_limitations": {
            "clip": "1-second 720p30 MP4, nominal ~2Mbps; bytes are transported, not decoded",
            "live": "3-second VP8 IVF cyclic source at 30fps, nominal ~2Mbps, measured for configured window; no playback/rendering",
        }[mode],
        "environment": {"BASIS_STATUS_INTERVAL_SECS": "1", "client_workers": args.workers},
        "server_memory_guard_bytes": MEMORY_LIMIT_BYTES,
        "client_memory_guard_bytes": MEMORY_LIMIT_BYTES,
    }
    write_json(output / "workload.json", metadata)

    owner = ProcessTree()
    processes: list[subprocess.Popen] = []
    samples = []
    ready_seen = False
    failure_error = None
    phase = "server_start"
    start = time.monotonic()
    server_log = (output / "server.log").open("w", encoding="utf-8")
    client_log = (output / "client.log").open("w", encoding="utf-8")
    server = client = None
    try:
        config_fields = {node.tag for node in ET.parse(config).getroot()}
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("BASIS_") and key not in config_fields}
        env.update({"EnableConsole": "false", "BASIS_STATUS_INTERVAL_SECS": "1"})
        server = owner.start(server_cmd, cwd=ROOT, env=env, stdout=server_log, stderr=subprocess.STDOUT)
        processes.append(server)
        deadline = time.monotonic() + min(args.setup_timeout_seconds, 30)
        while time.monotonic() < deadline:
            if server.poll() is not None:
                raise RuntimeError(f"server exited before health readiness: {server.returncode}")
            try:
                status = health(health_port)
                if server_ready(status, "rust"):
                    break
            except Exception:
                status = {}
            time.sleep(0.25)
        else:
            raise TimeoutError("server health endpoint did not become ready")

        phase = "client_setup"
        client = owner.start(client_cmd, cwd=ROOT, env=env, stdout=client_log, stderr=subprocess.STDOUT)
        processes.append(client)
        setup_deadline = time.monotonic() + args.setup_timeout_seconds
        while time.monotonic() < setup_deadline:
            events = read_events(client_events)
            ready_seen = any(event.get("event") == "ready" for event in events)
            status = health(health_port)
            sample = collect_sample(sampler, server, client, status, "setup", start)
            samples.append(sample)
            append_jsonl(server_events, {"elapsed_seconds": sample["elapsed_seconds"], "health": status})
            if sample["server_rss_bytes"] > MEMORY_LIMIT_BYTES or sample["client_rss_bytes"] > MEMORY_LIMIT_BYTES:
                raise RuntimeError("process memory exceeded the 4 GiB per-process guard")
            if status.get("players_online") == args.clients and ready_seen:
                break
            if client.poll() is not None:
                raise RuntimeError(f"client exited before ready: {client.returncode}")
            time.sleep(1)
        else:
            raise TimeoutError(f"client readiness exceeded {args.setup_timeout_seconds}s")

        phase = "measurement"
        marker.write_text(f"{time.time():.6f}\n", encoding="utf-8")
        deadline = time.monotonic() + run_deadline_seconds(mode, args.window_seconds, args.timeout_seconds) + 15
        with samples_path.open("w", newline="", encoding="utf-8") as csv_file:
            fieldnames = ["phase", "elapsed_seconds", "server_cpu_seconds", "server_rss_bytes",
                          "client_cpu_seconds", "client_rss_bytes", "players_online"]
            writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
            writer.writeheader()
            for row in samples:
                writer.writerow({key: row.get(key) for key in fieldnames})
            csv_file.flush()
            measurement_started = False
            while time.monotonic() < deadline:
                events = read_events(client_events)
                measurement_started |= any(event.get("event") == "measurement_start" for event in events)
                if client.poll() is not None:
                    break
                status = health(health_port)
                if status.get("players_online") != args.clients and any(event.get("event") == "final" for event in events):
                    # Normal disconnect after final counters; allow the client to finish shutdown.
                    time.sleep(0.1)
                    continue
                try:
                    sample = collect_sample(sampler, server, client, status, "measurement", start)
                except (FileNotFoundError, ProcessLookupError):
                    if client.poll() is not None:
                        break
                    raise
                samples.append(sample)
                append_jsonl(server_events, {"elapsed_seconds": sample["elapsed_seconds"], "health": status})
                writer.writerow({key: sample.get(key) for key in fieldnames})
                csv_file.flush()
                if sample["server_rss_bytes"] > MEMORY_LIMIT_BYTES or sample["client_rss_bytes"] > MEMORY_LIMIT_BYTES:
                    raise RuntimeError("process memory exceeded the 4 GiB per-process guard")
                if status.get("players_online") != args.clients:
                    raise RuntimeError(f"connected population changed: {status.get('players_online')}/{args.clients}")
                if client.poll() is not None:
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"{mode} workload did not finish before its deadline")
        if not measurement_started:
            raise RuntimeError("client never emitted measurement_start")
    except Exception as error:
        failure_error = f"{type(error).__name__}: {error}"
    finally:
        phase_before_cleanup = phase
        cleanup_errors = []
        try:
            stop_processes(processes, timeout=45)
        except Exception as error:
            cleanup_errors.append(f"graceful cleanup: {error}")
        try:
            owner.close()
        except Exception as error:
            cleanup_errors.append(f"owned process cleanup: {error}")
        server_log.close()
        client_log.close()
        if cleanup_errors and failure_error is None:
            failure_error = "; ".join(cleanup_errors)

    events = read_events(client_events)
    final = next((event for event in reversed(events) if event.get("event") == "final"), None)
    final_ready = any(event.get("event") == "ready" for event in events)
    failure = classify_failure(final_ready, final, failure_error)
    client_exit = client.returncode if client else None
    server_exit = server.returncode if server else None
    result = summarize_client(final, mode, shares, args.clients, client_exit, server_exit, failure)
    if failure_error:
        result["error"] = failure_error
        result["failure_phase"] = phase_before_cleanup
    result["samples"] = len(samples)
    result["server_peak_rss_bytes"] = max((sample["server_rss_bytes"] for sample in samples), default=0)
    result["client_peak_rss_bytes"] = max((sample["client_rss_bytes"] for sample in samples), default=0)
    measured = [sample for sample in samples if sample["phase"] == "measurement"]
    result["measurement_samples"] = len(measured)
    result["server_cpu_core_equivalents"] = cpu_rate(measured, "server")
    result["client_cpu_core_equivalents"] = cpu_rate(measured, "client")
    result["health_last"] = measured[-1]["health"] if measured else (samples[-1]["health"] if samples else None)
    result["client_last_event"] = events[-1] if events else None
    write_json(output / "summary.json", result)
    return result


def collect_sample(sampler, server, client, status: dict, phase: str, started: float) -> dict:
    server_stats = sampler(server.pid)
    client_stats = sampler(client.pid)
    return {
        "phase": phase, "elapsed_seconds": time.monotonic() - started,
        "server_cpu_seconds": server_stats["cpu_seconds"],
        "server_rss_bytes": server_stats["rss_bytes"],
        "client_cpu_seconds": client_stats["cpu_seconds"],
        "client_rss_bytes": client_stats["rss_bytes"],
        "players_online": status.get("players_online"), "health": status,
    }


def append_jsonl(path: pathlib.Path, value: dict) -> None:
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(value, allow_nan=False) + "\n")


def cpu_rate(samples: list[dict], label: str) -> float:
    if len(samples) < 2:
        return 0.0
    elapsed = samples[-1]["elapsed_seconds"] - samples[0]["elapsed_seconds"]
    cpu = samples[-1][label + "_cpu_seconds"] - samples[0][label + "_cpu_seconds"]
    return cpu / elapsed if elapsed > 0 else 0.0


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--output", type=pathlib.Path, required=True, help="new output directory")
    result.add_argument("--modes", nargs="+", choices=("clip", "live"), default=("clip", "live"))
    result.add_argument("--shares", nargs="+", type=int, default=(1, 5, 50, 250))
    result.add_argument("--clients", type=int, default=500)
    result.add_argument("--clip", type=pathlib.Path, required=True, help="one-second 720p30 MP4 fixture")
    result.add_argument("--live", type=pathlib.Path, required=True, help="three-second VP8 IVF fixture")
    result.add_argument("--server", type=pathlib.Path, default=DEFAULT_SERVER)
    result.add_argument("--client", type=pathlib.Path, default=DEFAULT_CLIENT)
    result.add_argument("--server-fixture", type=pathlib.Path, default=SERVER_FIXTURE)
    result.add_argument("--client-config", type=pathlib.Path,
                        default=ROOT / "docs/performance/fixtures/avatar-1500-client.xml")
    result.add_argument("--window-seconds", type=int, default=60)
    result.add_argument("--timeout-seconds", type=int, default=180)
    result.add_argument("--setup-timeout-seconds", type=int, default=180)
    result.add_argument("--workers", type=int, default=8)
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        validate_matrix(args.clients, args.shares, args.modes)
    except ValueError as error:
        parser().error(str(error))
    args.output = args.output.resolve()
    args.server = args.server.resolve()
    args.client = args.client.resolve()
    args.server_fixture = args.server_fixture.resolve()
    args.client_config = args.client_config.resolve()
    args.clip = args.clip.resolve()
    args.live = args.live.resolve()
    if not 1 <= args.window_seconds <= 60 or not 1 <= args.timeout_seconds <= 600 or args.setup_timeout_seconds < 1 or args.workers < 1:
        parser().error("window must be 1..60s, run timeout 1..600s; setup timeout and workers must be positive")
    if args.output.exists():
        parser().error(f"output directory already exists: {args.output}")
    for path in (args.server, args.client, args.server_fixture, args.client_config):
        if not path.is_file():
            parser().error(f"required input does not exist: {path}")
    fixtures = {"clip": args.clip, "live": args.live}
    for mode in args.modes:
        if not fixtures[mode].is_file():
            parser().error(f"fixture for {mode} mode does not exist: {fixtures[mode]}")
    args.output.mkdir(parents=True)
    manifest, diff = source_manifest()
    (args.output / "source-dirty.patch").write_bytes(diff)
    write_json(args.output / "source-manifest.json", manifest)
    write_json(args.output / "matrix.json", {
        "revision": manifest["revision"], "clients": args.clients,
        "modes": args.modes, "shares": args.shares,
        "expected_pairs": {str(n): expected_pairs(args.clients, n) for n in args.shares},
        "server": str(args.server), "server_sha256": sha256(args.server),
        "client": str(args.client), "client_sha256": sha256(args.client),
        "server_fixture": str(args.server_fixture), "server_fixture_sha256": sha256(args.server_fixture),
        "client_config": str(args.client_config), "client_config_sha256": sha256(args.client_config),
        "clip_fixture_sha256": sha256(args.clip) if args.clip.is_file() else None,
        "live_fixture_sha256": sha256(args.live) if args.live.is_file() else None,
        "host": platform.platform(), "logical_processors": os.cpu_count(),
        "source_rate_limitations": "Prerecorded clip bytes are uploaded/replayed without decode; live IVF bytes cycle at 30fps; neither workload measures playback/rendering.",
    })
    sampler = native_sampler()
    matrix = []
    for mode in args.modes:
        for shares in args.shares:
            case = args.output / f"{mode}-{shares:03d}"
            try:
                result = run_case(args, mode, shares, fixtures[mode], case, sampler)
            except Exception as error:
                case.mkdir(parents=True, exist_ok=True)
                result = {"valid": False, "failure_class": "setup", "error": f"{type(error).__name__}: {error}",
                          "mode": mode, "shares": shares, "clients": args.clients,
                          "expected_pairs": expected_pairs(args.clients, shares)}
                write_json(case / "summary.json", result)
            matrix.append({"case": case.name, **result})
            write_json(args.output / "matrix-summary.json", {"valid": all(item["valid"] for item in matrix), "runs": matrix})
    print(json.dumps({"valid": all(item["valid"] for item in matrix), "runs": matrix}, indent=2))
    return 0 if all(item["valid"] for item in matrix) else 1


if __name__ == "__main__":
    raise SystemExit(main())
