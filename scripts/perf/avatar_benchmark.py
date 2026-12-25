"""Counterbalanced experiments with a fixed, frozen avatar workload."""

import json
import os
import pathlib
import socket
import subprocess
import time

from harness.io import ROOT, write_json
from harness.process import ProcessTree, cpu_list, native_sampler, require_running
from harness.server import (avatar_diagnostics, avatar_population, health, population_matches,
                            prepare_server, select_port, wait_for_avatars, wait_for_server)

MIXED_DEFAULTS = {'additional_avatar_bytes': 0, 'scene_data_bytes': 0,
                  'scene_data_interval_ms': 50, 'scene_data_reliable': False}
WORKLOAD_FIELDS = ('clients', 'network_capacity_mbps', 'warmup_seconds', 'window_seconds',
                   'rayon_threads', 'tokio_workers', 'client_workers', 'port', 'health_port',
                   'server_cpus', 'client_cpus', 'startup_timeout', 'ready_timeout')


def add_mixed_options(parser):
    parser.add_argument('--additional-avatar-bytes', type=int, default=0)
    parser.add_argument('--scene-data-bytes', type=int, default=0, help='0 disables scene; otherwise 24..1024 bytes')
    parser.add_argument('--scene-data-interval-ms', type=int, default=50)
    parser.add_argument('--scene-data-reliable', action='store_true')


def validate_mixed_options(args):
    if not 0 <= args.additional_avatar_bytes <= 255:
        raise ValueError('Additional avatar bytes must be 0..255')
    if args.scene_data_bytes != 0 and not 24 <= args.scene_data_bytes <= 1024:
        raise ValueError('Scene data bytes must be 0 or 24..1024')
    if args.scene_data_interval_ms <= 0:
        raise ValueError('Scene data interval must be positive')
    if args.scene_data_reliable and not args.scene_data_bytes:
        raise ValueError('Reliable scene delivery requires enabled scene data')


def mixed_cli(args):
    flags = []
    for name, default in MIXED_DEFAULTS.items():
        value = getattr(args, name, default)
        if name == 'scene_data_reliable':
            if value:
                flags.append('--scene-data-reliable')
        else:
            flags.extend(['--' + name.replace('_', '-'), str(value)])
    return flags


def avatar_motion_options(mode):
    if mode == 'fixed':
        return ['--movement-interval-ms', '20', '--movement-jitter-percent', '0', '--no-spread',
                '--unity-avatar-policy', '--unity-frame-rate', '60', '--unity-pose-amplitude-degrees', '20']
    if mode == 'random-walk':
        return ['--movement-interval-ms', '20', '--movement-jitter-percent', '10']
    raise ValueError(f'Unknown avatar motion policy: {mode}')


def workload_metadata(args):
    return {**({'avatar_motion': args.avatar_motion} if hasattr(args, 'avatar_motion') else {}),
            **{k: getattr(args, k) for k in WORKLOAD_FIELDS},
            **{k: getattr(args, k, default) for k, default in MIXED_DEFAULTS.items()}}


def mixed_client_options(args, output, marker):
    flags = []
    if getattr(args, 'additional_avatar_bytes', 0):
        flags.extend(['--additional-avatar-bytes', str(args.additional_avatar_bytes)])
    if getattr(args, 'scene_data_bytes', 0):
        flags.extend(['--scene-data-bytes', str(args.scene_data_bytes),
                      '--scene-data-interval-ms', str(args.scene_data_interval_ms),
                      '--observe-scene-csv', str(output / 'scene.csv'),
                      '--scene-start-file', str(marker)])
        if args.scene_data_reliable:
            flags.append('--scene-data-reliable')
    return flags


def run_workload(args, output, server_env, client_env):
    """Use the existing portable workload policy, with fresh owned processes."""
    output.mkdir()
    base = output / 'server-base'
    kind = getattr(args, 'server_kind', 'rust')
    if kind not in ('rust', 'csharp'):
        raise ValueError('server_kind must be rust or csharp')
    marker = output / 'observe-start.marker'
    server_cmd, config, server_metadata = prepare_server(
        kind, args.server, base, args.server_config, args.port, args.health_port)
    client_cmd = [str(args.client), '--config', str(args.client_config), '--ip', '127.0.0.1',
                  '--port', str(args.port), '--clients', str(args.clients), '--no-reconnect',
                  '--connect-timeout-ms', '60000', '--connect-batch-size', '25', '--connect-batch-delay-ms', '250',
                  *avatar_motion_options(getattr(args, 'avatar_motion', 'fixed')),
                  '--observe-avatar-csv', str(output / 'observer.csv'), '--avatar-observe-radius', '40',
                  '--avatar-observe-expected-peers', str(args.clients - 1),
                  '--observe-avatar-start-file', str(marker), '--observe-avatar-window-secs', str(args.window_seconds)]
    client_cmd.extend(mixed_client_options(args, output, marker))
    server_env, client_env = avatar_diagnostics(server_env, client_env, output, args.window_seconds,
                                                enabled=kind == 'rust')
    if kind == 'rust':
        server_env['BASIS_STATUS_INTERVAL_SECS'] = '1'
    commands = {'server': server_cmd, 'client': client_cmd, 'cwd': str(ROOT),
                'executed_server': ProcessTree.command(server_cmd, args.server_cpus),
                'executed_client': ProcessTree.command(client_cmd, args.client_cpus),
                'server_affinity': args.server_cpus, 'client_affinity': args.client_cpus,
                'server_environment': relevant_env(server_env), 'client_environment': relevant_env(client_env)}
    if kind == 'csharp':
        commands['server_metadata'] = server_metadata
        commands['csharp_environment'] = {k: server_env[k] for k in ('EnableConsole', 'EnableBSRProfiling') if k in server_env}
        (output / 'prepared-config.xml').write_bytes(config.read_bytes())
        (output / 'prepared-litenetlib.xml').write_bytes(pathlib.Path(server_metadata['transport_config']).read_bytes())
    write_json(output / 'commands.json', commands)
    sampler = native_sampler()
    owner = ProcessTree()
    server = client = None
    meta = {'started_unix_seconds': time.time(), 'error': None, 'completed': False,
            'workload': workload_metadata(args)}
    if kind == 'csharp':
        meta['server_kind'] = kind
    if getattr(args, 'scene_data_bytes', 0):
        meta['scene_measurement'] = {'start': 'first scene tick after shared avatar marker',
                                    'end': 'client shutdown, including observer grace',
                                    'duration_source': 'scene.csv window_seconds',
                                    'cpu_duration_source': 'fixed run.json monotonic window'}
    try:
        # Re-probe before EVERY fresh run; never accept a prior server's health.
        select_port(socket.SOCK_DGRAM, args.port)
        select_port(socket.SOCK_STREAM, args.health_port)
        with (output / 'server.log').open('w', encoding='utf-8') as sl, (output / 'client.log').open('w', encoding='utf-8') as cl:
            server = owner.start(server_cmd, args.server_cpus, cwd=ROOT, env=server_env, stdout=sl, stderr=subprocess.STDOUT)
            write_json(output / 'processes.json', {'server': server.pid})

            wait_for_server(server, kind, args.health_port, args.startup_timeout, require_empty=True)
            client = owner.start(client_cmd, args.client_cpus, cwd=ROOT, env=client_env, stdin=subprocess.PIPE, stdout=cl, stderr=subprocess.STDOUT)
            write_json(output / 'processes.json', {'server': server.pid, 'client': client.pid})

            def population():
                require_running(server, client)
                status = health(args.health_port)
                return status, avatar_population(status, kind, output)

            status = wait_for_avatars(server, client, kind, args.health_port, args.clients, output, args.ready_timeout)
            write_json(output / 'ready-health.json', status)
            # Readiness must hold during warmup too, with early exit detection.
            warm_end = time.monotonic() + args.warmup_seconds
            while time.monotonic() < warm_end:
                _, counts = population()
                if not population_matches(counts, kind, args.clients):
                    raise RuntimeError('Population dropped during warmup')
                time.sleep(min(.5, max(0, warm_end - time.monotonic())))

            with (output / 'samples.jsonl').open('w', encoding='utf-8') as stream:
                def sample():
                    status, counts = population()
                    row = {'monotonic_seconds': time.monotonic(), 'unix_seconds': time.time(),
                           'server': sampler(server.pid), 'client': sampler(client.pid),
                           **counts, 'health': status}
                    stream.write(json.dumps(row) + '\n')
                    stream.flush()
                    if not population_matches(counts, kind, args.clients):
                        raise RuntimeError('Population dropped during measurement')
                    return row['monotonic_seconds']
                last_sample = sample()
                start = time.monotonic()
                meta['window_start_monotonic'] = start
                meta['window_end_monotonic'] = start + args.window_seconds
                marker.write_text(f'{time.time():.6f}\n', encoding='utf-8')
                end = start + args.window_seconds
                # Native process sampling can finish after the window ends even
                # when the timestamp written to the row still precedes it.
                while last_sample < end:
                    time.sleep(min(.5, max(0, end - time.monotonic())))
                    last_sample = sample()
                # Wait for all independent diagnostic windows to finish, bounded.
                deadline = time.monotonic() + 10
                while not (output / 'observer.sender.csv').exists():
                    require_running(server, client)
                    if time.monotonic() >= deadline:
                        raise RuntimeError('Sender diagnostic window did not finish')
                    time.sleep(.1)
            # Observer timing starts with its first inbound avatar after the
            # marker, whereas sender timing starts from the marker itself.
            # Keep receiving after the fixed CPU/counter window so shutdown
            # does not truncate a late-starting observer under heavy load.
            meta['observer_shutdown_grace_seconds'] = 2
            grace_end = time.monotonic() + meta['observer_shutdown_grace_seconds']
            while time.monotonic() < grace_end:
                _, counts = population()
                if not population_matches(counts, kind, args.clients):
                    raise RuntimeError('Population dropped during observer shutdown grace')
                time.sleep(min(.2, max(0, grace_end - time.monotonic())))
            # The client supports a clean console stop on Windows and Linux.
            client.stdin.write(b'quit 100 0\n')
            client.stdin.flush()
            client.wait(timeout=30)
            owner.stop(server)
            meta['completed'] = True
    except BaseException as exc:
        meta['error'] = f'{type(exc).__name__}: {exc}'
        raise
    finally:
        try:
            owner.close()
        except BaseException as exc:
            meta['completed'] = False
            meta['error'] = f'Cleanup {type(exc).__name__}: {exc}'
            raise
        finally:
            meta.update(server_exit_code=server.poll() if server else None,
                        client_exit_code=client.poll() if client else None, finished_unix_seconds=time.time())
            write_json(output / 'run.json', meta)
    return meta


def relevant_env(env):
    return {key: value for key, value in sorted(env.items()) if key.startswith('BASIS_') or key in ('RAYON_NUM_THREADS', 'TOKIO_WORKER_THREADS', 'MaxUploadBytesPerSecondPerPlayer')}
