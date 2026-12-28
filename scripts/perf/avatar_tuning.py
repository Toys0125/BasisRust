"""Strict capture parsing and conservative, repeat-level settings comparisons."""
import csv
import hashlib
import json
import math
import os
import pathlib
import statistics
import xml.etree.ElementTree as ET

from avatar_benchmark import MIXED_DEFAULTS, avatar_motion_options


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def xml_values(path):
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as exc:
        raise ValueError('Malformed configuration XML') from exc
    if root.tag != 'Configuration' or len({n.tag for n in root}) != len(root):
        raise ValueError('Expected Configuration XML with unique field names')
    return {node.tag: (node.text or '').strip() for node in root}


def observer_metrics(path):
    values = {}
    with path.open(newline='', encoding='utf-8-sig') as stream:
        for row in csv.reader(stream):
            if row and row[0] == 'observed_channel':
                break
            if len(row) != 2:
                raise ValueError('Malformed observer metric section')
            if row[0] == 'metric':
                continue
            if row[0] in values:
                raise ValueError('Duplicate observer metric: ' + row[0])
            values[row[0]] = row[1]
    return values


def csv_rows(path):
    with path.open(newline='', encoding='utf-8-sig') as stream:
        return list(csv.DictReader(stream))


def delta(first, last, key):
    value = float(last[key]) - float(first[key])
    if not math.isfinite(value) or value < 0:
        raise ValueError('Invalid/reset cumulative counter: ' + key)
    return value


def interpolate(samples, boundary, role):
    for a, b in zip(samples, samples[1:]):
        ta, tb = a['monotonic_seconds'], b['monotonic_seconds']
        if ta <= boundary <= tb:
            return a[role]['cpu_seconds'] + (b[role]['cpu_seconds'] - a[role]['cpu_seconds']) * (boundary - ta) / (tb - ta)
    raise ValueError('CPU samples do not bracket the fixed measurement window')


def interpolate_health_counter(samples, boundary, group, key):
    """Interpolate a cumulative server health counter at a monotonic boundary."""
    section = 'transport' if group == 'transport' else 'extended'

    def value(sample):
        data = sample['health'][section]
        if section == 'extended':
            data = data[group]
        result = float(data[key])
        if not math.isfinite(result):
            raise ValueError(f'Invalid health counter: {group}.{key}')
        return result

    for first, last in zip(samples, samples[1:]):
        start, end = float(first['monotonic_seconds']), float(last['monotonic_seconds'])
        if not math.isfinite(start) or not math.isfinite(end) or end <= start:
            raise ValueError('Health samples have a nonpositive monotonic interval')
        if start <= boundary <= end:
            first_value, last_value = value(first), value(last)
            if last_value < first_value:
                raise ValueError(f'{group}.{key} counter reset between health samples')
            return first_value + (last_value - first_value) * (boundary - start) / (end - start)
    raise ValueError('Health samples do not bracket the fixed measurement window')


def udp_byte_delta(samples, start, end, counter):
    """Reject interior resets even when the final counter has recovered."""
    for first, last in zip(samples, samples[1:]):
        t0, t1 = float(first['monotonic_seconds']), float(last['monotonic_seconds'])
        if not math.isfinite(t0) or not math.isfinite(t1) or t1 <= t0:
            raise ValueError('Health samples have a nonpositive monotonic interval')
        if t1 < start or t0 > end:
            continue
        before = float(first['health']['extended']['rawUdp'][counter])
        after = float(last['health']['extended']['rawUdp'][counter])
        if not math.isfinite(before) or not math.isfinite(after) or min(before, after) < 0:
            raise ValueError(f'Invalid health counter: rawUdp.{counter}')
        if after < before:
            raise ValueError(f'rawUdp.{counter} counter reset during measurement window')
    begin = interpolate_health_counter(samples, start, 'rawUdp', counter)
    finish = interpolate_health_counter(samples, end, 'rawUdp', counter)
    return finish - begin


def measurement_window_errors(samples, start, end):
    """Charge a whole event if its sampling interval overlaps either boundary."""
    times = [float(sample['monotonic_seconds']) for sample in samples]
    if not times or not times[0] <= start < end <= times[-1]:
        raise ValueError('Health samples do not bracket the measurement window')
    if not all(map(math.isfinite, times)) or any(a >= b for a, b in zip(times, times[1:])):
        raise ValueError('Health samples have a nonpositive monotonic interval')
    first = max(i for i, t in enumerate(times) if t <= start)
    last = next(i for i, t in enumerate(times) if t >= end)
    errors = {}
    for group, key in (('appMessages', 'protocolErrors'), ('rawUdp', 'wouldBlock'),
                       ('reliable', 'retransmits'), ('transport', 'nonReliableDroppedDatagrams')):
        values = []
        for sample in samples[first:last + 1]:
            health = sample['health']
            value = (health if group == 'transport' else health['extended'])[group][key]
            if type(value) is not int or value < 0:
                raise ValueError(f'Invalid health counter: {group}.{key}')
            if values and value < values[-1]:
                raise ValueError(f'{group}.{key} counter reset during measurement window')
            values.append(value)
        errors[key] = values[-1] - values[0]
    return errors


def server_udp_metrics(samples, window_start, window_end, window_seconds, network_capacity_mbps):
    """Measure raw UDP byte rates over the fixed window from cumulative counters."""
    if not math.isfinite(window_seconds) or window_seconds <= 0:
        raise ValueError('Measurement window must be finite and positive')
    if (not math.isfinite(window_start) or not math.isfinite(window_end)
            or window_end <= window_start):
        raise ValueError('Measurement boundaries must be finite and increasing')
    if not math.isfinite(network_capacity_mbps) or network_capacity_mbps <= 0:
        raise ValueError('Network capacity must be finite and positive')
    metrics = {}
    for direction, counter in (('receive', 'bytesIn'), ('transmit', 'bytesOut')):
        delta_bytes = udp_byte_delta(samples, window_start, window_end, counter)
        metrics[f'server_{direction}_mbps'] = delta_bytes * 8 / window_seconds / 1_000_000
    metrics['server_total_mbps'] = metrics['server_receive_mbps'] + metrics['server_transmit_mbps']
    metrics['server_transmit_capacity_percent'] = metrics['server_transmit_mbps'] / network_capacity_mbps * 100
    return metrics


def scene_summary(metrics, clients, minimum_delivery, interval_ms=None):
    expected = int(metrics['expected_observer_messages'])
    received = int(metrics['received_messages'])
    seconds = float(metrics['window_seconds'])
    if not math.isfinite(seconds):
        raise ValueError('Nonfinite scene measurement window')
    errors = []
    for key in ('send_errors', 'backpressure_skips', 'malformed_messages'):
        if int(metrics[key]):
            errors.append(f'{key}={metrics[key]}')
    if int(metrics['observed_senders']) != clients - 1:
        errors.append('observer did not receive every sender')
    ratio = received / expected if expected else 0
    if ratio > 1:
        errors.append('observer received more unique messages than successful sends')
    if not expected or ratio < minimum_delivery:
        errors.append(f'delivery ratio {ratio:.4f} below {minimum_delivery}')
    if expected > int(metrics['sent_messages']):
        errors.append('expected observer deliveries exceed total successful sends')
    if not math.isfinite(seconds) or seconds <= 0:
        errors.append('empty measurement window')
    if any(int(metrics[key]) < 0 for key in ('expected_observer_messages', 'received_messages',
                                            'received_bytes', 'observed_senders', 'sent_messages')):
        errors.append('negative scene counter')
    cadence = {}
    if interval_ms is not None:
        sent = int(metrics['sent_messages'])
        nominal = seconds * clients * 1000 / interval_ms
        cadence = {'sent_messages_per_second': sent / seconds if seconds > 0 else 0,
                   'requested_messages_per_second': clients * 1000 / interval_ms,
                   'send_cadence_ratio': sent / nominal if nominal > 0 else 0}
        # Allow one partial tick at shutdown; skipped workload still invalidates a run.
        if sent < max(0, nominal - clients) * minimum_delivery:
            errors.append('sender did not sustain requested cadence')
    return {**cadence, 'valid': not errors, 'errors': errors, 'observer_delivery_ratio': ratio,
            'observer_messages_per_second': received / seconds if seconds > 0 else 0,
            'observer_payload_bytes_per_second': int(metrics['received_bytes']) / seconds if seconds > 0 else 0,
            'metrics': metrics}


def mixed_command_provenance(command, workload, path):
    """Attest mixed flags and both observers' shared start marker."""
    def option(flag, default=None):
        count = command.count(flag)
        if count > 1:
            raise ValueError('Duplicate workload option: ' + flag)
        if not count:
            return default
        index = command.index(flag)
        return command[index + 1] if index + 1 < len(command) else None
    if 'avatar_motion' in workload:
        # Legacy captures predate this field. New captures attest the complete motion
        # policy, including the absence of switches which would silently disable drift.
        motion = avatar_motion_options(workload['avatar_motion'])
        valued = ('--movement-interval-ms', '--movement-jitter-percent', '--unity-frame-rate',
                  '--unity-pose-amplitude-degrees', '--spawn-group-size', '--spawn-group-spacing')
        switches = ('--unity-avatar-policy', '--no-spread', '--fixed-spawn-positions',
                    '--sync-batching', '--no-movement')
        if any(option(flag) != (motion[motion.index(flag) + 1] if flag in motion else None)
               for flag in valued) or any(command.count(flag) != motion.count(flag) for flag in switches):
            return False
    expected = {k: workload.get(k, v) for k, v in MIXED_DEFAULTS.items()}
    if option('--additional-avatar-bytes', '0') != str(expected['additional_avatar_bytes']):
        return False
    if option('--scene-data-bytes', '0') != str(expected['scene_data_bytes']):
        return False
    if command.count('--scene-data-reliable') > 1 or ('--scene-data-reliable' in command) != expected['scene_data_reliable']:
        return False
    if expected['scene_data_bytes']:
        return (option('--scene-data-interval-ms') == str(expected['scene_data_interval_ms'])
                and option('--observe-scene-csv') == str(path / 'scene.csv')
                and option('--scene-start-file') == option('--observe-avatar-start-file') == str(path / 'observe-start.marker'))
    return not any(flag in command for flag in ('--observe-scene-csv', '--scene-start-file'))


def stale_peer_qualification(obs, moving_mode):
    """Use all-frame staleness for moving runs; keep the near-radius gate for fixed runs."""
    if moving_mode:
        return {}
    return {'zero_stale_peers_500ms': int(obs['stale_peers_500ms']) == 0}


def moving_avatar_metrics(obs, expected_peers, window_seconds):
    """Use all applied frames as the moving workload headline; retain radius-limited metrics."""
    metrics = {f'near_{name}': float(obs[name]) for name in ('gap_p50_ms', 'gap_p95_ms')}
    # The old stale count is intentionally retained as a near-radius diagnostic. The moving
    # qualification uses all applied frames, which can remain healthy after leaving the radius.
    metrics['near_stale_peers_500ms'] = int(
        obs.get('near_stale_peers_500ms', obs.get('stale_peers_500ms', '0')))
    for name in ('motion_observed_peers', 'peers_moved_at_least_one_meter', 'all_peer_applied_gaps',
                 'all_peer_missing_expected_peers', 'all_peer_stale_500ms'):
        metrics[name] = int(obs[name])
    for name in ('gap_p50_ms', 'gap_p95_ms'):
        metrics[name] = metrics['all_peer_' + name] = float(obs['all_peer_' + name])
    seen = metrics['motion_observed_peers']
    if seen:
        for name in ('all_peer_max_end_age_ms', 'all_peer_min_observed_span_ms'):
            metrics[name] = float(obs[name])
    total = 0
    for band in ('0_5', '5_10', '10_20', '20_40', 'over_40'):
        prefix = f'distance_{band}_'
        peers = metrics[prefix + 'peers'] = int(obs[prefix + 'peers'])
        gaps = metrics[prefix + 'gaps'] = int(obs[prefix + 'gaps'])
        if not 0 <= peers <= seen or gaps < 0 or (not peers and gaps):
            raise ValueError('Invalid motion band counts: ' + band)
        if gaps:
            metrics[prefix + 'p95_ms'] = float(obs[prefix + 'p95_ms'])
        elif prefix + 'p95_ms' in obs:
            raise ValueError('Unexpected percentile for empty motion band: ' + band)
        total += gaps
    if any(not math.isfinite(value) or value < 0 for value in metrics.values()):
        raise ValueError('Invalid motion metric')
    if (total != metrics['all_peer_applied_gaps'] or metrics['all_peer_stale_500ms'] > seen
            or metrics['peers_moved_at_least_one_meter'] > seen
            or metrics['all_peer_missing_expected_peers'] != max(0, expected_peers - seen)):
        raise ValueError('Inconsistent motion samples or population')
    checks = {
        'all_peer_coverage': seen == expected_peers and metrics['all_peer_missing_expected_peers'] == 0,
        'zero_all_peer_stale_500ms': metrics['all_peer_stale_500ms'] == 0,
        'all_peers_observed_moving': seen == metrics['peers_moved_at_least_one_meter'] == expected_peers,
        'measured_motion_gaps': (total > 0 and 0 < metrics['gap_p50_ms'] <= metrics['gap_p95_ms']
                                 and 0 < metrics.get('all_peer_min_observed_span_ms', 0) <= window_seconds * 1000),
    }
    return metrics, checks


def mixed_scene_result(path, workload):
    """Scene counters span marker through clean quit, beyond the fixed CPU window."""
    scene = scene_summary(observer_metrics(path / 'scene.csv'), workload['clients'], .95,
                          workload['scene_data_interval_ms'])
    raw = scene['metrics']
    checks = {'scene_delivery': scene['observer_delivery_ratio'] >= .95 and scene['observer_delivery_ratio'] <= 1,
              'scene_quality': scene['valid'],
              'scene_payload_bytes': int(raw['received_bytes']) == int(raw['received_messages']) * workload['scene_data_bytes'],
              'scene_duration': math.isfinite(float(raw['window_seconds'])) and float(raw['window_seconds']) >= workload['window_seconds'] - .1}
    metrics = {f'scene_{key}': scene[key] for key in ('sent_messages_per_second', 'requested_messages_per_second',
                'send_cadence_ratio', 'observer_delivery_ratio', 'observer_messages_per_second', 'observer_payload_bytes_per_second')}
    metrics['scene_window_seconds'] = float(raw['window_seconds'])
    for key in ('send_errors', 'backpressure_skips', 'malformed_messages', 'duplicate_messages', 'out_of_order_messages'):
        metrics['scene_' + key] = int(raw[key])
    for key in ('p50', 'p95', 'p99'):
        metrics[f'scene_latency_{key}_upper_ms'] = float(raw[f'latency_{key}_upper_us']) / 1000
    checks['scene_finite_metrics'] = all(math.isfinite(v) and v >= 0 for v in metrics.values())
    return scene, checks, metrics


def summarize(path, experiment, entry):
    """Retain every gate and metric, including invalid/outlier runs."""
    meta = json.loads((path / 'run.json').read_text())
    if not meta['completed'] or meta['error']:
        raise ValueError('Run did not complete: ' + str(meta['error']))
    obs = observer_metrics(path / 'observer.csv')
    senders = csv_rows(path / 'observer.sender.csv')
    samples = [json.loads(line) for line in (path / 'samples.jsonl').read_text().splitlines()]
    counters = csv_rows(path / 'server-pairs.global.csv')
    clients, window = experiment['workload']['clients'], experiment['workload']['window_seconds']
    if len(samples) < 2 or len(counters) < 2 or not senders:
        raise ValueError('Incomplete process/counter/sender samples')
    a, b = counters[0], counters[-1]
    seconds = delta(a, b, 'elapsed_ms') / 1000
    if seconds <= 0:
        raise ValueError('Empty cumulative counter window')
    start, end = meta['window_start_monotonic'], meta['window_end_monotonic']
    moving_mode = experiment['workload'].get('avatar_motion') == 'random-walk'
    gap_prefix = 'all_peer_' if moving_mode else ''
    metrics = {'gap_p50_ms': float(obs[gap_prefix + 'gap_p50_ms']),
               'gap_p95_ms': float(obs[gap_prefix + 'gap_p95_ms']),
               'observer_applied_items_per_second': (int(obs['applied_full_items']) + int(obs['applied_delta_items'])) / (int(obs['window_ms']) / 1000),
               'built_logical_avatar_work_per_second': delta(a, b, 'outbound_logical_avatar_sends') / seconds,
               'inbound_updates_per_second': delta(a, b, 'inbound_updates') / seconds,
               'diagnostic_counter_seconds': seconds}
    ticks = delta(a, b, 'tick_count')
    if ticks <= 0:
        raise ValueError('No measured ticks')
    for key in ('tick', 'build', 'flush'):
        metrics[key + '_ms_per_tick'] = delta(a, b, key + '_micros') / ticks / 1000
    for role in ('server', 'client'):
        metrics[role + '_cpu_cores'] = (interpolate(samples, end, role) - interpolate(samples, start, role)) / window
        rss = [s[role]['rss_bytes'] / 2**20 for s in samples if start <= s['monotonic_seconds'] <= end]
        if not rss:
            raise ValueError('No RSS samples in window')
        metrics[role + '_rss_mean_mib'] = statistics.mean(rss)
        metrics[role + '_rss_peak_mib'] = max(rss)
    metrics['combined_cpu_cores'] = metrics['server_cpu_cores'] + metrics['client_cpu_cores']
    metrics['sender_socket_items_per_second'] = sum(int(r['socket_sent_full']) + int(r['socket_sent_delta']) for r in senders) / window
    metrics['sender_generated_items_per_second'] = sum(int(r['generated_full']) + int(r['generated_delta']) for r in senders) / window
    metrics.update(server_udp_metrics(samples, start, end, window, experiment['workload'].get('network_capacity_mbps', 1000)))
    minimum = min(int(r['socket_sent_full']) + int(r['socket_sent_delta']) for r in senders)
    coverage = (int(obs['motion_observed_peers']) == clients - 1 if moving_mode else
                int(obs['near_peers']) == int(obs['expected_near_peers']) == clients - 1)
    checks = {
        'completed': meta['completed'] and meta['error'] is None,
        'fixed_workload_provenance': meta['workload'] == experiment['workload'],
        'client_exit': meta['client_exit_code'] == 0,
        'server_exit': meta['server_exit_code'] in ((0, 3221225786) if experiment['os_name'] == 'nt' else (0, -2)),
        'observer_window': obs['window_started'] == 'true' and abs(int(obs['window_ms']) - window * 1000) <= 100,
        'coverage': coverage,
        'uninterrupted_observer': int(obs['near_segment']) == 0 and abs(int(obs['near_segment_ms']) - window * 1000) <= 100,
        'continuous_readiness': all(s['players_online'] == s['active_states'] == clients for s in samples),
        'counter_window': abs(seconds - window) <= max(.5, window * .05),
        'sender_records': len(senders) == clients and {int(s['logical_client_index']) for s in senders} == set(range(clients)),
        'sender_connections': all(s['connected_at_end'] == 'true' and s['remote_peer_id_start'] == s['remote_peer_id_end'] and s['remote_peer_id_start'] != '' for s in senders),
        # 50 offered items/s from the fixed 20ms policy. Fail visibly on an
        # overloaded generator; do not reward configurations that drop input.
        'sender_progress': minimum >= window * 50 * .9,
        'sender_errors': all(int(s['send_errors']) == 0 for s in senders),
        'positive_metrics': all(math.isfinite(v) and v > 0 for k, v in metrics.items() if 'rss' not in k),
        'matching_config_copy': sha256(path / 'server-base/config/config.xml') == experiment['frozen']['server_config']['sha256'],
        'zero_tick_errors': 'avatar sync tick failed:' not in (path / 'server.log').read_text(errors='replace'),
    }
    missing_key = 'all_peer_missing_expected_peers' if moving_mode else 'missing_expected_peers'
    checks['zero_missing_expected_peers'] = int(obs[missing_key]) == 0
    for key in ('decode_errors', 'unapplied_deltas', 'malformed_items',
                'non_newer_sequences', 'discontinuities', 'sequence_ambiguities',
                'sequence_resyncs', 'sequence_order_unknown_gaps'):
        checks['zero_' + key] = int(obs[key]) == 0
    checks.update(stale_peer_qualification(obs, moving_mode))
    window_errors = measurement_window_errors(samples, start, end)
    if experiment.get('comparison_kind', 'settings') == 'settings':
        for key in ('protocolErrors', 'wouldBlock', 'retransmits'):
            checks['zero_' + key] = window_errors[key] == 0
        checks['zero_transport_drops'] = window_errors['nonReliableDroppedDatagrams'] == 0
    else:
        # Revision comparisons (including PGO qualification) still require a clean startup.
        for group, key in [('appMessages', 'protocolErrors'), ('rawUdp', 'wouldBlock'), ('reliable', 'retransmits')]:
            checks['zero_' + key] = all(s['health']['extended'][group][key] == 0 for s in samples)
        checks['zero_transport_drops'] = all(s['health']['transport']['nonReliableDroppedDatagrams'] == 0 for s in samples)
    # Validate fixed controls separately from the optional settings dimension.
    commands = json.loads((path / 'commands.json').read_text())
    dynamic = {'BASIS_STATUS_INTERVAL_SECS', 'BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID', 'BASIS_AVATAR_DIAGNOSTIC_START_FILE',
               'BASIS_AVATAR_DIAGNOSTIC_CSV', 'BASIS_AVATAR_DIAGNOSTIC_WINDOW_SECS'}
    controls_match = (
        {k: v for k, v in commands['server_environment'].items() if k not in dynamic} == entry['server_settings']
        and commands['client_environment'] == entry['client_settings'])
    if experiment.get('comparison_kind', 'settings') == 'revisions':
        checks['control_provenance'] = controls_match
        identity = {'variant': entry['variant']}
    else:
        checks['setting_provenance'] = controls_match and entry['server_settings'].get('BASIS_AVATAR_FLUSH_LANES') == str(entry['lanes'])
        identity = {'lanes': entry['lanes']}
    checks['client_config_provenance'] = sha256(pathlib.Path(commands['client'][2])) == experiment['frozen']['client_config']['sha256']
    for role in ('server', 'client'):
        checks['frozen_' + role] = sha256(pathlib.Path(commands[role][0])) == experiment['frozen'][role]['sha256']
    scene = None
    if any(key in experiment['workload'] for key in MIXED_DEFAULTS):
        checks['mixed_command_provenance'] = mixed_command_provenance(commands['client'], experiment['workload'], path)
    if moving_mode:
        motion_metrics, motion_checks = moving_avatar_metrics(obs, clients - 1, window)
        metrics.update(motion_metrics)
        checks.update(motion_checks)
    if experiment['workload'].get('scene_data_bytes', 0):
        scene, scene_checks, scene_metrics = mixed_scene_result(path, experiment['workload'])
        checks.update(scene_checks)
        # positive_metrics above applies to the existing avatar/CPU metrics.
        # Zero scene error counters and zero-microsecond latency are legitimate.
        metrics.update(scene_metrics)
    return {'name': entry['name'], **identity, 'round': entry['round'], 'valid': all(checks.values()),
            'checks': checks, 'metrics': metrics, 'observer': obs, 'minimum_sender_socket_items': minimum,
            'measurement_window_errors': window_errors,
            **({'scene': scene} if scene is not None else {}),
            'started_unix_seconds': meta['started_unix_seconds'], 'finished_unix_seconds': meta['finished_unix_seconds'],
            'sender_errors': sum(int(r['send_errors']) for r in senders), 'exits': {k: meta[k] for k in ('client_exit_code', 'server_exit_code')}}


def run_order(lanes, repeats):
    """Forward/reverse pairs; rotate each pair for multi-setting screens."""
    order = []
    for round_index in range(repeats):
        shift = (round_index // 2) % len(lanes)
        rotated = lanes[shift:] + lanes[:shift]
        if round_index % 2:
            rotated = list(reversed(rotated))
        order.extend((round_index, lane) for lane in rotated)
    return order


def validate_series(experiment):
    """Validate the distinct-settings path and frozen common controls."""
    lanes, repeats = experiment['lanes'], experiment['repeats']
    if (experiment['comparison_kind'] != 'settings' or len(lanes) < 2 or len(set(lanes)) != len(lanes)
            or any(type(lane) is not int or not 0 <= lane <= 8 for lane in lanes)
            or type(repeats) is not int or repeats < 2 or repeats % 2):
        raise ValueError('Invalid distinct settings comparison')
    expected = run_order(lanes, repeats)
    entries = experiment['runs']
    if len(entries) > len(expected) or len({e['name'] for e in entries}) != len(entries):
        raise ValueError('Duplicate/extra run entries')
    baseline = None
    for entry, (round_index, lane) in zip(entries, expected):
        if (entry['round'], entry['lanes']) != (round_index, lane):
            raise ValueError('Run order does not match the counterbalanced settings design')
        server = dict(entry['server_settings'])
        if server.pop('BASIS_AVATAR_FLUSH_LANES', None) != str(lane):
            raise ValueError('Invalid run setting provenance')
        controls = (server, entry['client_settings'])
        if baseline is not None and controls != baseline:
            raise ValueError('Unexpected worker/client setting difference within sweep')
        baseline = controls


def rank(runs, lanes, repeats):
    """Descriptive repeat-level dominance, never pooled-update significance."""
    if (len(runs) != len(lanes) * repeats or any(not r.get('valid') for r in runs)
            or any(a.get('finished_unix_seconds', 0) > b.get('started_unix_seconds', float('inf')) for a, b in zip(runs, runs[1:]))):
        return {'status': 'inconclusive', 'reason': 'Incomplete series or failed delivery/provenance gates; all evidence retained.', 'recommended_lanes': None}
    grouped = {lane: sorted((r for r in runs if r['lanes'] == lane), key=lambda r: r['round']) for lane in lanes}
    if any([r['round'] for r in rs] != list(range(repeats)) for rs in grouped.values()):
        raise ValueError('Missing/duplicate repeat identities')
    keys = list(runs[0]['metrics'])
    stats = {str(lane): {k: {'median': statistics.median(r['metrics'][k] for r in rs),
                            'min': min(r['metrics'][k] for r in rs), 'max': max(r['metrics'][k] for r in rs)} for k in keys}
             for lane, rs in grouped.items()}
    comparisons = []
    winners = []
    for candidate in lanes:
        dominated = []
        for control in lanes:
            if candidate == control:
                continue
            changes = [{k: (100 * (a['metrics'][k] / b['metrics'][k] - 1) if b['metrics'][k] else None) for k in keys}
                       for a, b in zip(grouped[candidate], grouped[control])]
            matched_input = all(abs(c['inbound_updates_per_second']) <= 5 and abs(c['sender_socket_items_per_second']) <= 5 for c in changes)
            no_dropped_work = all(c['built_logical_avatar_work_per_second'] >= 0 and c['observer_applied_items_per_second'] >= 0 for c in changes)
            cadence = all(c['gap_p50_ms'] <= -3 and c['gap_p95_ms'] <= -3 for c in changes)
            efficiency = all(abs(c['gap_p50_ms']) <= 3 and abs(c['gap_p95_ms']) <= 3 and c['server_cpu_cores'] <= -5 for c in changes)
            win = matched_input and no_dropped_work and (cadence or efficiency)
            comparisons.append({'candidate': candidate, 'control': control, 'matched_input': matched_input,
                                'no_dropped_work': no_dropped_work, 'tradeoff': 'cadence' if cadence else 'CPU' if efficiency else 'inconclusive',
                                'dominates': win, 'paired_change_percent': changes})
            dominated.append(win)
        if all(dominated):
            winners.append(candidate)
    winner = winners[0] if len(winners) == 1 and repeats >= 2 else None
    return {'status': 'measured preference' if winner is not None else 'inconclusive', 'recommended_lanes': winner,
            'reason': 'Consistent repeat-level cadence/CPU preference with matched input and retained work.' if winner is not None else 'No unique setting clears every paired delivery/cadence/CPU comparison; ties and variable runs are inconclusive.',
            'statistics': stats, 'comparisons': comparisons,
            'limits': 'Descriptive min/median/max across process runs; not a confidence interval. One synthetic loopback workload and one observer do not establish a universal best setting.'}


def report(experiment, runs, ranking):
    selection = experiment.get('client_selection', {})
    automatic = selection.get('mode') == 'auto_server_tx'
    capacity = experiment['workload'].get('network_capacity_mbps', 1000)
    population = 'auto-calibrated' if automatic else 'fixed'
    if automatic and selection.get('selected_clients') is None:
        population = 'calibration failed'
    lines = ['# Local avatar settings tuning', '',
             f"Mode {experiment['mode']} with {experiment['repeats']} repeats per setting, "
             f"{experiment['workload']['clients']} clients ({population}), "
             f"{experiment['workload']['warmup_seconds']}s warmup and {experiment['workload']['window_seconds']}s measurement. "
             f"Platform default flush lanes are {experiment['platform_default_flush_lanes']}.", '',
             f"Server RX/TX measures loopback UDP traffic. TX percentage uses a nominal {capacity:g} Mbps capacity.", '',
             '| Run | lanes | valid | applied p50/p95 ms | server RX/TX Mbps | TX capacity | built work/s | applied items/s | input/s | server/client CPU cores | server RSS peak MiB |',
             '|---|---:|---|---|---:|---:|---:|---:|---:|---|---:|']
    failures = []
    for r in runs:
        m = r.get('metrics', {})
        def value(k, fmt='.2f'):
            return format(m[k], fmt) if k in m else '—'
        tx = value('server_transmit_capacity_percent') + '%' if 'server_transmit_capacity_percent' in m else '—'
        lines.append(f"| {r['name']} | {r['lanes']} | {r.get('valid', False)} | {value('gap_p50_ms')}/{value('gap_p95_ms')} "
                     f"| {value('server_receive_mbps')}/{value('server_transmit_mbps')} | {tx} "
                     f"| {value('built_logical_avatar_work_per_second', '.0f')} | {value('observer_applied_items_per_second', '.0f')} "
                     f"| {value('inbound_updates_per_second', '.0f')} | {value('server_cpu_cores')}/{value('client_cpu_cores')} | {value('server_rss_peak_mib')} |")
        failed = [k for k, v in r.get('checks', {}).items() if not v]
        if r.get('error') or failed:
            failures.append(f"- {r['name']} — {r.get('error') or ', '.join(failed)}")
    if failures:
        lines.extend(['', *failures])
    if automatic and selection.get('attempts'):
        lines.extend(['', '| Calibration clients | Measured server TX Mbps |', '|---:|---:|'])
        lines.extend(f"| {a['clients']} | {a['server_tx_mbps']:.1f} |" for a in selection['attempts'])
    lines.extend(['', f"Result: **{ranking['status']}**. {ranking['reason']}", '',
                  'Applied gaps are intervals between applied updates at one observer, not end-to-end latency. Built logical work counts recipient avatar items before transport, not delivered items. CPU cores = process CPU seconds / wall seconds (1 core = 100%). RSS is sampled working set, not allocator usage.', '',
                  'All raw runs, errors, exit codes, readiness, sender progress, commands and provenance are retained. No outliers are removed. Min/median/max and per-round changes are in summary.json; repeats are process runs, not independent receiver updates.', '',
                  'A screen suggests settings to confirm; confirmation only strengthens evidence for this host/workload. Dense synthetic poses, no voice/P2P, shared loopback generator CPU, one observer, and platform defaults limit generalization.'])
    winner = ranking['recommended_lanes']
    if winner is not None:
        settings = {'BASIS_AVATAR_FLUSH_LANES': winner}
        for option, variable in [('rayon_threads', 'RAYON_NUM_THREADS'), ('tokio_workers', 'TOKIO_WORKER_THREADS')]:
            if experiment['workload'][option] is not None:
                settings[variable] = experiment['workload'][option]
        lines.extend(['', f'Measured preference: flush lanes {winner}. Apply manually only after considering the per-round CPU/cadence changes in summary.json; retain the tested affinity:', '', '```sh',
                      *[f'export {k}={v}' for k, v in settings.items()], '```', '', '```powershell',
                      *[f'$env:{k}="{v}"' for k, v in settings.items()], '```'])
        for c in ranking['comparisons']:
            if c['candidate'] == winner:
                means = {k: statistics.mean(p[k] for p in c['paired_change_percent']) for k in ('gap_p50_ms', 'gap_p95_ms', 'server_cpu_cores', 'built_logical_avatar_work_per_second')}
                lines.append(f"\nVersus lanes {c['control']}: mean paired p50 {means['gap_p50_ms']:+.1f}%, p95 {means['gap_p95_ms']:+.1f}%, server CPU {means['server_cpu_cores']:+.1f}%, built work {means['built_logical_avatar_work_per_second']:+.1f}% ({c['tradeoff']} preference).")
    lines.extend(['', 'Exact invocation (argument array; paths may contain spaces):', '', '```json', json.dumps(experiment['invocation']), '```', ''])
    return '\n'.join(lines)
