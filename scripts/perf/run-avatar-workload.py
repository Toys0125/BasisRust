#!/usr/bin/env python3
"""Measure avatar delivery and process CPU on a local Rust or C# server."""

import argparse
import csv
import hashlib
import http.client
import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import tempfile
import time
import urllib.request
import socket
import xml.etree.ElementTree as ET
from avatar_benchmark import native_sampler, select_port
from harness.server import prepare_server, ready, population


ROOT = pathlib.Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "docs/performance/fixtures"


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def stop_process(process):
    if process is None or process.poll() is not None:
        return
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.terminate()
        process.wait(timeout=5)


def health(port, capture=None):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
        status = json.loads(response.read())
    if capture is not None:
        with capture.open("a") as stream:
            print(json.dumps(dict(status, unix_seconds=time.time())), file=stream)
    return status


def finish_samples(output, samples, health_port, health_path):
    with (output / 'samples.csv').open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(samples[0]))
        writer.writeheader()
        writer.writerows(samples)
    # Readiness was checked throughout the window. This extra boundary
    # sample is only for the voice diagnostics.
    if health_path is not None:
        try:
            health(health_port, health_path)
        except (OSError, http.client.HTTPException, ValueError) as error:
            return f"{type(error).__name__}: {error}"
    return None


def voice_options(percent, folder, output, client_env):
    if percent is None:
        return []
    # The zero-speaker control must use the same receive path as active voice.
    client_env.update(BASIS_CLIENT_SHARED_RECEIVE="0", BASIS_CLIENT_LOAD_SINK_FILTER="0")
    if not percent:
        return []
    client_env["BASIS_VOICE_DIAGNOSTIC_CSV"] = str(output / "voice.csv")
    return ["--voice", "--voice-audio-folder", str(folder.resolve()),
            "--voice-speaker-percent", str(percent), "--voice-jitter-percent", "0",
            "--voice-frame-duration-ms", "20", "--no-voice-reencode"]


def add_voice_metrics(summary, output, clients, seconds):
    with (output / "voice.summary.csv").open(newline="") as stream:
        voice = {r["metric"]: int(r["value"]) for r in csv.DictReader(stream)}
    expected = voice["sent_packets"] * (clients - 1)
    summary["voice"] = voice
    # Spatial exclusions and frames crossing the window boundary affect this ratio.
    summary["voice_raw_fanout_ratio"] = voice["received_packets"] / expected if expected else None
    if (voice["clients"] != clients or abs(voice["window_ms"] - 1000 * seconds) > 100
            or not expected or not voice["received_packets"] or voice["send_errors"]
            or voice["malformed_packets"] or voice["self_received_packets"]):
        summary["failed_checks"].append("voice_traffic")
        summary["valid"] = False


def server_fixture(profile, output, send_workers=None, send_budget_percent=None):
    if profile == 'unity' and send_workers is None and send_budget_percent is None:
        return FIXTURES / 'avatar-1500-server.xml'
    # Keep the dedicated benchmark credentials and use the servers' normal
    # distance policy. The dense Unity fixture sets the increase rate to zero.
    if profile == 'unity':
        tree = ET.parse(FIXTURES / 'avatar-1500-server.xml')
    else:
        tree = ET.parse(FIXTURES / 'avatar-cpu-only-server.xml')
        tree.find('BSRSMillisecondDefaultInterval').text = '50'
        tree.find('BSRSIncreaseRate').text = '0.005'
    if send_workers is not None:
        tree.find('BSRMaxDegreeOfParallelism').text = str(send_workers)
    if send_budget_percent is not None:
        tree.find('BSRSendPhaseBudgetPercent').text = str(send_budget_percent)
    fixture = output / ('unity-server.xml' if profile == 'unity' else 'walk-server.xml')
    tree.write(fixture, encoding='utf-8', xml_declaration=True)
    return fixture


def observed_senders(senders, observed_ids, clients):
    # The observer can be any eligible client. Match the peer table to the
    # actual senders instead of assuming the first connection became observer.
    if len(observed_ids) != clients - 1 or len(senders) != clients:
        return None
    sent = {}
    for sender in senders:
        peer = sender.get('remote_peer_id_start')
        if not peer or peer != sender.get('remote_peer_id_end') or peer in sent:
            return None
        sent[peer] = int(sender['socket_sent_full']) + int(sender['socket_sent_delta'])
    if not observed_ids.issubset(sent):
        return None
    return sent


def sender_interval(sender, movement_ms, mixed):
    # Matches CadenceOptions::interval_for in the Rust load generator.
    if mixed:
        return {1: 20, 2: 50}.get(int(sender['logical_client_index']) % 20, movement_ms)
    return movement_ms


def summarize_capture(output, clients, window_seconds, samples, client_exit, server_exit,
                      movement_ms=20, min_applied_ratio=None, min_peer_ratio=None,
                      max_pending_replacements=None, mixed=False):
    observer = {}
    near_updates = {}
    all_updates = {}
    section = 'metrics'
    completed_segment = False
    with (output / 'observer.csv').open(newline='') as file:
        for row in csv.reader(file):
            if not row:
                continue
            if row[0] == 'completed_observer_segment':
                completed_segment = True
                break
            if row[:2] == ['all_peer_id', 'updates']:
                section = 'all_peers'
            elif row[:2] == ['peer_id', 'updates']:
                section = 'peers'
            elif row[0] == 'observed_channel':
                section = 'channels'
            elif section in ('peers', 'all_peers'):
                table = all_updates if section == 'all_peers' else near_updates
                if row[0] in table:
                    raise ValueError('duplicate observer peer')
                table[row[0]] = int(row[1])
            elif section == 'metrics' and row[0] != 'metric' and len(row) == 2:
                observer[row[0]] = row[1]
    with (output / 'observer.sender.csv').open(newline='') as file:
        senders = list(csv.DictReader(file))
    # Require 90% of the selected profile's nominal movement rate per sender.
    def sustained(s):
        minimum = max(1, window_seconds * 900 // sender_interval(s, movement_ms, mixed))
        return int(s['socket_sent_full']) + int(s['socket_sent_delta']) >= minimum
    stable = (not completed_segment and observer.get('near_segment') == '0'
              and int(observer.get('near_segment_ms', -1)) == window_seconds * 1000)
    # Walking senders can spend part or all of the window beyond the near
    # radius. Match the all-distance sender totals to all applied poses.
    moving = 'motion_observed_peers' in observer
    updates = all_updates if moving else near_updates
    coverage = 'motion_observed_peers' if moving else 'near_peers'
    missing = 'all_peer_missing_expected_peers' if moving else 'missing_expected_peers'
    stale = 'all_peer_stale_500ms' if moving else 'stale_peers_500ms'
    checks = {'client_shutdown': client_exit == 0, 'server_shutdown': server_exit == 0,
              'observer_started': observer.get('window_started') == 'true',
              'full_window': int(observer.get('window_ms', 0)) == window_seconds * 1000,
              'observer_coverage': int(observer.get(coverage, 0)) == clients - 1,
              'sender_records': len(senders) == clients,
              'stable_observer': stable,
              'sender_cadence': bool(senders) and all(map(sustained, senders)),
              'sender_errors': all(int(s['send_errors']) == 0 for s in senders),
              'senders_connected': all(s['connected_at_end'] == 'true' for s in senders)}
    for key in (missing, stale, 'decode_errors', 'unapplied_deltas',
                'malformed_items', 'non_newer_sequences', 'discontinuities', 'sequence_ambiguities',
                'sequence_resyncs', 'sequence_order_unknown_gaps'):
        checks['zero_' + key] = int(observer.get(key, -1)) == 0
    seconds = int(observer.get('window_ms', 0)) / 1000
    applied = int(observer.get('applied_full_items', 0)) + int(observer.get('applied_delta_items', 0))
    checks['positive_application'] = applied > 0
    # A handover splits the peer table into segments with different observers.
    # Only compare counts for a single, fully identified observation window.
    counts = observed_senders(senders, set(updates), clients) if stable else None
    if moving:
        checks['all_peer_updates'] = counts is not None and sum(updates.values()) == applied
    sent = sum(counts[p] for p in updates) if counts else None
    applied_ratio = applied / sent if sent else None
    ratios = {}
    by_interval = {}
    if counts:
        observer_id, = counts.keys() - updates.keys()
        for sender in senders:
            peer = sender['remote_peer_id_start']
            if peer == observer_id:
                continue
            interval = sender_interval(sender, movement_ms, mixed)
            # The colocated mixed profile has a 50 ms server floor. The 20 ms
            # sources cannot legitimately expect every input to be delivered.
            expected = min(counts[peer], window_seconds * 20) if mixed else counts[peer]
            ratios[peer] = updates[peer] / expected if expected else 0
            group = by_interval.setdefault(interval, {'peers': 0, 'applied': 0, 'expected': 0})
            group['peers'] += 1
            group['applied'] += updates[peer]
            group['expected'] += expected
    if (output / 'server-pairs.csv').exists():
        with (output / 'server-pairs.csv').open(newline='') as file:
            ids = {row['observer_id'] for row in csv.DictReader(file)}
        checks['diagnostic_observer'] = bool(counts) and ids == {observer_id}
    replacements = None
    buffered = None
    sendmmsg_datagrams = None
    global_path = output / 'server-pairs.global.csv'
    if global_path.exists():
        with global_path.open(newline='') as file:
            rows = list(csv.DictReader(file))
        if (len(rows) >= 2 and 'pending_replacements' in rows[0] and int(rows[0]['elapsed_ms']) == 0
                and int(rows[-1]['elapsed_ms']) >= window_seconds * 1000):
            replacements = int(rows[-1]['pending_replacements']) - int(rows[0]['pending_replacements'])
            if 'pending_buffered' in rows[0]:
                buffered = int(rows[-1]['pending_buffered']) - int(rows[0]['pending_buffered'])
            if 'sendmmsg_datagrams' in rows[0]:
                sendmmsg_datagrams = int(rows[-1]['sendmmsg_datagrams']) - int(rows[0]['sendmmsg_datagrams'])
    if max_pending_replacements is not None:
        checks['pending_replacements'] = replacements is not None and 0 <= replacements <= max_pending_replacements
    minimum_ratio = min(ratios.values(), default=None)
    if min_peer_ratio is not None:
        checks['per_peer_ratio'] = minimum_ratio is not None and minimum_ratio >= min_peer_ratio
    eligible = sum(group['expected'] for group in by_interval.values())
    eligible_ratio = applied / eligible if eligible else None
    if min_applied_ratio is not None:
        checks['applied_ratio'] = eligible_ratio is not None and eligible_ratio >= min_applied_ratio
    last = samples[-1]
    return {'valid': all(checks.values()), 'failed_checks': [k for k, v in checks.items() if not v],
            'observer': observer, 'observer_items_per_second': applied / seconds if seconds else 0,
            'observed_sender_items': sent, 'observer_applied_ratio': applied_ratio,
            'minimum_peer_ratio': minimum_ratio, 'eligible_ratio': eligible_ratio,
            'by_interval_ms': by_interval, 'pending_replacements': replacements,
            'pending_buffered': buffered, 'sendmmsg_datagrams': sendmmsg_datagrams,
            'minimum_sender_sends': min((int(s['socket_sent_full']) + int(s['socket_sent_delta']) for s in senders), default=0),
            'processes': {label: {'cpu_core_equivalents': last[label + '_cpu_seconds'] / last['elapsed_seconds'],
                'peak_rss_bytes': max(row[label + '_rss_bytes'] for row in samples)} for label in ('server', 'client')}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=pathlib.Path, default=ROOT / "BasisRustServer/target/release/basis-server-console")
    parser.add_argument("--server-kind", choices=("rust", "csharp"), default="rust")
    parser.add_argument("--profile", choices=("unity", "rust-walk", "mixed"), default="unity",
                        help="Unity policy, 90 ms random walks, or colocated 20/50/90 ms senders")
    parser.add_argument("--ready-timeout", type=int, default=120)
    parser.add_argument("--client", type=pathlib.Path, default=ROOT / "BasisRustClient/target/release/basis-rust-client")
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
    parser.add_argument("--server-cpus", help="optional taskset CPU list, for example 0-7")
    parser.add_argument("--client-cpus", help="optional taskset CPU list, for example 8-15")
    parser.add_argument("--voice-speaker-percent", type=int,
                        help="concurrent speakers (1..100), or 0 for a matched silent control")
    parser.add_argument("--voice-audio-folder", type=pathlib.Path,
                        help="pre-encoded 20 ms Opus clips for the voice workload")
    args = parser.parse_args()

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
    if (args.server_cpus or args.client_cpus) and not shutil.which("taskset"):
        parser.error("taskset is required when CPU affinity options are supplied")

    args.port = select_port(socket.SOCK_DGRAM, args.port)
    args.health_port = select_port(socket.SOCK_STREAM, args.health_port)
    output.mkdir(parents=True)
    walking = args.profile == 'rust-walk'
    mixed = args.profile == 'mixed'
    movement_ms, jitter, batch_size = (90, 10 if walking else 0, 10) if walking or mixed else (20, 0, 25)
    fixture = server_fixture(args.profile, output, args.send_workers, args.send_budget_percent)
    base_dir = pathlib.Path(tempfile.mkdtemp(prefix="basis-avatar-server-"))
    raw_server_cmd, server_config, server_metadata = prepare_server(args.server_kind, server_bin, base_dir,
        fixture, args.port, args.health_port)
    sampler = native_sampler()
    marker = output / "observe-start.marker"
    server_log = (output / "server.log").open("w")
    client_log = None
    server = client = None

    def affinity(cpus, command):
        return ["taskset", "-c", cpus, *command] if cpus else command

    try:
        server_env = dict(os.environ)
        server_env.update({
            "EnableBSRProfiling": "false",
            "EnableConsole": "false",
            "BASIS_STATUS_INTERVAL_SECS": "5",
            "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE": str(output / "observer.id"),
            "BASIS_AVATAR_DIAGNOSTIC_START_FILE": str(marker),
            "BASIS_AVATAR_DIAGNOSTIC_CSV": str(output / "server-pairs.csv"),
            "BASIS_AVATAR_DIAGNOSTIC_WINDOW_SECS": str(args.window_seconds),
        })
        if args.server_kind == "csharp":
            server_env = {k: v for k, v in server_env.items() if not k.startswith("BASIS_AVATAR_DIAGNOSTIC_")}
        server_cmd = affinity(args.server_cpus, raw_server_cmd)
        (output / "commands.txt").write_text(" ".join(server_cmd) + "\n")
        server = subprocess.Popen(server_cmd, cwd=ROOT, env=server_env, stdout=server_log, stderr=subprocess.STDOUT)

        deadline = time.monotonic() + args.ready_timeout
        while time.monotonic() < deadline:
            if server.poll() is not None:
                raise RuntimeError(f"server exited early with status {server.returncode}")
            try:
                if ready(health(args.health_port), args.server_kind):
                    break
            except Exception:
                pass
            time.sleep(0.25)
        else:
            raise RuntimeError("server health endpoint did not become ready")

        time.sleep(2)
        client_env = dict(os.environ)
        client_env.update({"BASIS_CLIENT_TOKIO_WORKERS": "4", "BASIS_AVATAR_DIAGNOSTICS": "true"})
        if args.server_kind == 'rust':
            client_env["BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE"] = str(output / "observer.id")
        client_cmd = affinity(args.client_cpus, [
            str(client_bin), "--config", str(FIXTURES / "avatar-1500-client.xml"),
            "--ip", "127.0.0.1", "--port", str(args.port), "--clients", str(args.clients),
            "--no-reconnect", "--connect-timeout-ms", "60000", "--connect-batch-size", str(batch_size),
            "--connect-batch-delay-ms", "250", "--movement-interval-ms", str(movement_ms),
            "--movement-jitter-percent", str(jitter),
            *([] if walking else ["--no-spread", "--mixed-avatar-cadence"] if mixed else ["--no-spread", "--unity-avatar-policy",
                                  "--unity-frame-rate", "60", "--unity-pose-amplitude-degrees", "20"]),
            "--additional-avatar-bytes", str(args.additional_avatar_bytes),
            "--observe-avatar-csv", str(output / "observer.csv"), "--avatar-observe-radius", "40",
            "--avatar-observe-expected-peers", str(args.clients - 1),
            "--observe-avatar-start-file", str(marker), "--observe-avatar-window-secs", str(args.window_seconds),
            *voice_options(args.voice_speaker_percent, args.voice_audio_folder, output, client_env),
        ])
        with (output / "commands.txt").open("a") as command_file:
            command_file.write(" ".join(client_cmd) + "\n")
        client_log = (output / "client.log").open("w")
        client = subprocess.Popen(client_cmd, cwd=ROOT, env=client_env, stdout=client_log, stderr=subprocess.STDOUT)

        ready_deadline = time.monotonic() + args.ready_timeout
        active = False
        while time.monotonic() < ready_deadline:
            if client.poll() is not None:
                raise RuntimeError(f"client exited before readiness with status {client.returncode}")
            with (output / "server.log").open(errors="replace") as log_file:
                text = log_file.read()
            active_counts = re.findall(r"active_states=(\d+)", text)
            try:
                status = health(args.health_port)
            except Exception:
                status = {}
            player_count = population(status, args.server_kind, (output / 'client.log').read_text(errors='replace'))
            avatar_ready = args.server_kind == 'csharp' or (active_counts and int(active_counts[-1]) == args.clients)
            if player_count == args.clients and avatar_ready:
                active = True
                break
            time.sleep(1)
        if not active:
            raise RuntimeError(f"{args.clients} authenticated active avatar states did not become ready")

        (output / "ready-health.json").write_text(json.dumps(status, indent=2) + "\n")
        time.sleep(args.warmup_seconds)
        process_baseline = {'server': sampler(server.pid), 'client': sampler(client.pid)}
        measurement_start = time.monotonic()
        process_samples = []
        marker.write_text(f"{time.time():.6f}\n")
        readiness_path = output / "readiness.csv"
        health_path = output / "health.jsonl" if args.voice_speaker_percent is not None else None
        with readiness_path.open("w", newline="") as readiness_file:
            worker_fields = ["sendWorkers", "sendWorkerCap", "sendBudgetPercent", "sendDuty",
                             "pairsPerWorkerMs", "processCpuFraction", "availableCores"]
            writer = csv.DictWriter(readiness_file, fieldnames=["unix_seconds", "players_online", "active_states",
                                                               *worker_fields])
            writer.writeheader()
            deadline = time.monotonic() + args.window_seconds
            while time.monotonic() < deadline:
                status = health(args.health_port, health_path)
                with (output / "server.log").open(errors="replace") as log_file:
                    text = log_file.read()
                active_counts = re.findall(r"active_states=(\d+)", text)
                active_count = int(active_counts[-1]) if active_counts else -1
                player_count = population(status, args.server_kind, (output / 'client.log').read_text(errors='replace'))
                sample = {'elapsed_seconds': time.monotonic() - measurement_start}
                for label, process in [('server', server), ('client', client)]:
                    counters = sampler(process.pid)
                    sample[label + '_cpu_seconds'] = counters['cpu_seconds'] - process_baseline[label]['cpu_seconds']
                    sample[label + '_rss_bytes'] = counters['rss_bytes']
                process_samples.append(sample)
                timing = (status.get('extended') or {}).get('avatarTiming') or {}
                writer.writerow({"unix_seconds": time.time(), "players_online": player_count,
                                 "active_states": active_count, **{k: timing.get(k) for k in worker_fields}})
                readiness_file.flush()
                if player_count != args.clients or (args.server_kind == 'rust' and active_count != args.clients):
                    raise RuntimeError(f"peer readiness dropped during measurement: {status}, active_states={active_count}")
                if client.poll() is not None:
                    raise RuntimeError(f"client exited during measurement with status {client.returncode}")
                time.sleep(min(1, max(0, deadline - time.monotonic())))

        sample = {'elapsed_seconds': time.monotonic() - measurement_start}
        for label, process in [('server', server), ('client', client)]:
            counters = sampler(process.pid)
            sample[label + '_cpu_seconds'] = counters['cpu_seconds'] - process_baseline[label]['cpu_seconds']
            sample[label + '_rss_bytes'] = counters['rss_bytes']
        process_samples.append(sample)
        final_health_error = finish_samples(output, process_samples, args.health_port, health_path)
        # Let the client's applied-gap observer finish its full interval before shutdown.
        time.sleep(2)
        client.send_signal(signal.SIGINT)
        client.wait(timeout=30)
        server.send_signal(signal.SIGINT)
        server.wait(timeout=30)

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
            "profile": args.profile, "clients": args.clients, "connect_batch_size": batch_size,
            "movement_interval_ms": movement_ms, "jitter_percent": jitter,
            "unity_frame_accumulator_fps": None if walking or mixed else 60,
            "layout": "random walk" if walking else "colocated, zero positional drift",
            "pose": "synthetic random walk" if walking or mixed else "synthetic deterministic root/body rotation channels",
            "voice": bool(args.voice_speaker_percent), "p2p": False, "server_profiling": False,
            "expected_observer_peers": args.clients - 1,
            "server_binary_sha256": sha256(server_bin), "client_binary_sha256": sha256(client_bin),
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
        (output / "workload.json").write_text(json.dumps(workload, indent=2) + "\n")
        summary = summarize_capture(output, args.clients, args.window_seconds, process_samples,
                                    client.returncode, server.returncode, movement_ms, args.min_applied_ratio,
                                    args.min_peer_ratio, args.max_pending_replacements, mixed)
        if args.voice_speaker_percent:
            add_voice_metrics(summary, output, args.clients, args.window_seconds)
        if final_health_error is not None:
            summary['final_health_error'] = final_health_error
        (output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        print(json.dumps(summary, indent=2))
        return 0 if summary['valid'] else 1
    except Exception as error:
        summary = {'valid': False, 'errors': [str(error)]}
        (output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        print(json.dumps(summary, indent=2))
        return 1
    finally:
        stop_process(client)
        stop_process(server)
        if client_log:
            client_log.close()
        server_log.close()
        shutil.rmtree(base_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
