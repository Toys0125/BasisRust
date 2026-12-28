"""Read whole-process perf counters and live fixed-window measurements."""

import collections
import csv
import json
import math
import re
from statistics import median as med

from ..io import read_jsonl


def counter_metrics(path):
    result = {}
    for row in csv.reader(path.read_text().splitlines(), delimiter=';'):
        if len(row) > 2 and not row[0].startswith('#'):
            try:
                result[row[2]] = float(row[0])
            except ValueError:
                continue
    return result


def micro_counters(path):
    return {file.stem.removesuffix('.perf'): counter_metrics(file) for file in sorted(path.glob('*.perf.csv'))}


def read_micro(path, command_counters=None):
    results = {}
    statuses = sorted(path.glob('*.status.json'))
    for status in statuses:
        name = status.name.removesuffix('.status.json')
        status_record = json.loads(status.read_text())
        code = status_record['exit_code']
        if type(code) is not int or code != 0 or status_record.get('timed_out', False):
            raise ValueError(
                f'{path.name}/{name} failed: exit_code={code}, '
                f'timed_out={status_record.get("timed_out", False)}'
            )
        text = (path / f'{name}.log').read_text(encoding='utf-8')
        counters = (command_counters[name] if command_counters is not None else
                    counter_metrics(path / f'{name}.perf.csv'))
        if name.startswith(('registry-', 'reliable-')):
            rows = [json.loads(s.removeprefix('RESULT ')) for s in text.splitlines()
                    if s.startswith(('{', 'RESULT {'))]
            if not rows:
                raise ValueError(f'{path.name}/{name}: benchmark result is missing')
            record = rows[-1]
            if name.startswith('registry-'):
                if (record['processed_operations'] != 32768 or record['client_pending_at_end'] != 0
                        or record['protocol_errors_delta'] != 0 or record['client_ack_errors'] != 0):
                    raise ValueError(f'{path.name}/{name}: incomplete or failed registry workload')
                metrics = {'rate': record['operations_per_second'],
                           'p95_ms': record['batch_completion_p95_ms']}
            else:
                if (record['delivered'] != record['messages'] or record['unique_received'] != record['messages']
                        or record['ordering_or_payload_errors'] != 0 or record['duplicates'] != 0):
                    raise ValueError(f'{path.name}/{name}: reliable delivery failed')
                metrics = {'completion_ms': record['receiver_completion_ms'],
                           'p95_ms': record['first_transmission_to_delivery_p95_ms']}
            results[name] = {'metrics': metrics, 'counters': counters, 'details': record}
        elif name == 'ordered_admission_microbench':
            samples = collections.defaultdict(list)
            seen_samples = collections.defaultdict(set)
            for label, sample, value in re.findall(r'case=(\w+) sample=(\d+) ns_per_reservation=([\d.]+)', text):
                samples[label].append(float(value))
                seen_samples[label].add(int(sample))
            if set(samples) != {'one_peer', 'sixty_four_peers'}:
                raise ValueError(f'{path.name}/{name}: expected admission cases '
                                 f'one_peer/sixty_four_peers, got {sorted(samples)}')
            for label, values in samples.items():
                if len(values) != 5 or sorted(seen_samples[label]) != [0, 1, 2, 3, 4]:
                    raise ValueError(f'{path.name}/{name}: admission case {label} has '
                                     f'samples {sorted(seen_samples[label])} (count={len(values)}), expected 0-4 '
                                     f'(truncated log cannot aggregate)')
                results[f'admission/{label}'] = {'metrics': {'ns': med(values)}, 'samples': values}
        elif name == 'peer_snapshot_microbench':
            for line in text.splitlines():
                if line.startswith('{"active_peers"'):
                    record = json.loads(line)
                    for strategy in record['strategies']:
                        if len(strategy['elapsed_ns']) != 6:
                            raise ValueError(f'{path.name}/{name}: snapshot '
                                             f'{record["active_peers"]}/{strategy["name"]} has '
                                             f'{len(strategy["elapsed_ns"])} samples, expected 6 '
                                             f'(truncated log cannot aggregate)')
                        values = [x / strategy['passes_per_sample'] for x in strategy['elapsed_ns']]
                        results[f'snapshot/{record["active_peers"]}/{strategy["name"]}'] = {
                            'metrics': {'ns': med(values)}, 'samples': values}
        elif name == 'bench_word_channel_read_against_bit_loop_reference':
            for label, value, unit in re.findall(r'(word|bit_loop)=([\d.]+)(ms|µs|ns|s)', text):
                milliseconds = float(value) * {'ms': 1, 'µs': .001, 'ns': .000001, 's': 1000}[unit]
                results[f'channel/{label}'] = {'metrics': {'completion_ms': milliseconds}}
        elif name == 'profile_receive_framing':
            scenario = None
            for line in text.splitlines():
                match = re.search(r'scenario=(\w+)', line)
                if match:
                    scenario = match[1]
                match = re.search(r'(merged|compact)\s*:\s*([\d.]+) ns/tick', line)
                if match:
                    results[f'framing/{scenario}/{match[1]}'] = {'metrics': {'ns': float(match[2])}}
        elif name == 'profile_750_clients_framing_cpu':
            for label, value in re.findall(r'(merged|compact)\s*:\s*([\d.]+) ms total', text):
                results[f'framing750/{label}'] = {'metrics': {'completion_ms': float(value)}}
        elif name == 'profile_gpu_distance_consumption':
            samples = collections.defaultdict(list)
            seen_rounds = collections.defaultdict(set)
            for phase, round_index, mode, value in re.findall(r'phase=([\d.]+) round=(\d+) mode=(\d+) pairs=3998000 elapsed_us=(\d+)', text):
                samples[f'gpu/{phase}/{mode}'].append(float(value) / 1000)
                seen_rounds[f'gpu/{phase}/{mode}'].add(int(round_index))
            for label, values in samples.items():
                if len(values) != 8 or sorted(seen_rounds[label]) != list(range(8)):
                    raise ValueError(f'{path.name}/{label}: profile_gpu_distance_consumption has '
                                     f'rounds {sorted(seen_rounds[label])}, expected 0-7 '
                                     f'(truncated log cannot aggregate)')
                results[label] = {'metrics': {'completion_ms': med(values)}, 'samples': values}
    if len(statuses) != 12:
        raise ValueError(f'{path} does not contain all 12 micro cases')
    if len(results) != 37:
        raise ValueError(f'{path}: expected 37 parsed micro subcases, got {len(results)}')
    return results


def read_live(path):
    results = {}
    for summary in sorted(path.glob('*.summary.json')):
        record = json.loads(summary.read_text())
        case = summary.name.removesuffix('.summary.json')
        commands = [case] + ([case + '-voice-validation'] if case.startswith('voice-') else [])
        for command in commands:
            status_path = path / f'{command}.status.json'
            if not status_path.is_file():
                raise ValueError(f'{status_path}: command status is missing')
            status = json.loads(status_path.read_text())
            if type(status.get('exit_code')) is not int or status['exit_code'] != 0 or status.get('timed_out', False):
                raise ValueError(f'{status_path}: command did not complete successfully')
        health = read_jsonl(path / case / 'health.jsonl')
        retries = [row['extended']['reliable']['retransmits'] for row in health]
        if (len(retries) < 2 or any(type(value) is not int or value < 0 for value in retries)
                or any(b < a for a, b in zip(retries, retries[1:]))):
            raise ValueError(f'{path.name}/{case}: missing or reset retransmission counters')
        retrans = retries[-1] - retries[0]
        failed = [k for k, v in record['checks'].items() if not v]
        eligible = not [k for k in failed if k != 'zero_retransmits'] and retrans == 0
        result = {'metrics': record['metrics'], 'strict_valid': record['valid'],
                  'failed_checks': failed, 'measured_retransmits': retrans,
                  'setup_retransmits': retries[0],
                  'eligible': eligible, 'minimum_sender_sends': record['minimum_sender_sends']}
        fields = ('clients', 'tokio_workers', 'server_rayon_threads_override', 'server_kind',
                  'server_avatar_diagnostics', 'warmup_seconds', 'measurement_window_seconds',
                  'server_port', 'health_port', 'server_ip', 'movement_interval_ms', 'jitter_percent',
                  'unity_frame_accumulator_fps', 'layout', 'pose', 'voice', 'p2p', 'server_profiling',
                  'client_shared_receive_disabled', 'voice_audio_folder', 'voice_speaker_percent',
                  'voice_frame_duration_ms', 'voice_reencode', 'expected_observer_peers',
                  'client_binary_sha256', 'server_config_fixture_sha256', 'client_config_fixture_sha256',
                  'server_config_local_copy_sha256')
        result['inputs'] = {key: record['metadata'][key] for key in fields}
        result['server_sha256'] = record['metadata']['server_binary_sha256']
        voice = path / case / 'validated-summary.json'
        if voice.exists():
            validated = json.loads(voice.read_text())
            result['voice'] = {key: validated[key] for key in
                               ('valid', 'capacity_pass', 'checks', 'capacity_checks', 'metrics')}
            result['eligible'] &= validated['valid'] and validated['capacity_pass']
        if case.startswith('voice-') and not voice.exists():
            raise ValueError(f'{voice} missing: run analyze-windows-voice.py')
        results[case] = result
    if len(results) != 4:
        raise ValueError(f'{path}: expected all four live cases, got {len(results)}')
    return results


def aggregate(records, control, candidate):
    result = {}
    cases = set(records[control][0])
    if not cases or not all(set(run) == cases for runs in records.values() for run in runs):
        raise ValueError('Every trial must include the same nonempty case set')
    for runs in records.values():
        for run in runs:
            for case, record in run.items():
                if 'eligible' in record and record['eligible'] is not True:
                    raise ValueError(f'{case}: ineligible trial cannot be aggregated; '
                                     f'raw captures are preserved, never filtered')
    for case in sorted(cases):
        metrics = set(records[control][0][case]['metrics'])
        result[case] = {}
        for key in sorted(metrics):
            values = {variant: [run[case]['metrics'][key] for run in runs]
                      for variant, runs in records.items()}
            if not all(isinstance(x, (int, float)) for group in values.values() for x in group):
                continue
            if not all(math.isfinite(x) for group in values.values() for x in group):
                raise ValueError(f'{case}/{key}: nonfinite trial metric')
            a, b = med(values[control]), med(values[candidate])
            result[case][key] = {'control': a, 'candidate': b,
                                'change_percent': (b / a - 1) * 100 if a else None,
                                'samples': values}
    return result
