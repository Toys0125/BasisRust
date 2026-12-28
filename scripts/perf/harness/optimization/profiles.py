"""Validate paired Linux perf captures and aggregate exported leaf samples."""

import collections
import json
import re
import subprocess


def validate_profile_manifest(path, variant, frozen_manifest, live_runs):
    if not path.is_file():
        raise ValueError(f'{path}: profile manifest is missing')
    manifest = json.loads(path.read_text())
    binaries = manifest.get('binaries', {})
    frozen_binaries = frozen_manifest.get('binaries', {})
    expected_server = frozen_binaries.get('server')
    expected_client = frozen_manifest.get('client_sha256') or frozen_binaries.get('client')
    live_servers = {run[case]['server_sha256'] for run in live_runs for case in run}
    live_clients = {run[case]['inputs']['client_binary_sha256'] for run in live_runs for case in run}
    if len(live_servers) != 1 or len(live_clients) != 1:
        raise ValueError(f'{variant}: live runs do not have single server/client identities')
    live_server = next(iter(live_servers))
    live_client = next(iter(live_clients))
    if expected_server is None:
        expected_server = live_server
    if expected_client is None:
        expected_client = live_client
    if expected_server != live_server or expected_client != live_client:
        raise ValueError(f'{variant}: frozen and live binary identities differ')
    if binaries.get('server') != live_server:
        raise ValueError(f'{path}: server hash differs from live/frozen {variant} identity')
    profile_client = manifest.get('client_sha256') or binaries.get('client')
    if profile_client != live_client:
        raise ValueError(f'{path}: client hash differs from live/frozen {variant} identity')


def require_zero_lost(report):
    """Use the same loss gate for both targets, including historical reports."""
    if not report.is_file():
        raise ValueError(f'{report}: perf report is missing; cannot verify lost samples')
    lost_matches = re.findall(r'^\s*#?\s*Total Lost Samples:\s*(\d+)\s*$',
                              report.read_text(), re.MULTILINE)
    if len(lost_matches) != 1:
        raise ValueError(f'{report}: expected one parseable Total Lost Samples line')
    lost_samples = int(lost_matches[0])
    if lost_samples != 0:
        raise ValueError(f'{report}: profile lost {lost_samples} samples')

    return lost_samples


def _require_zero_lost_reports(profile_dir):
    for label in ('server', 'client'):
        require_zero_lost(profile_dir / f'{label}.report.txt')


def validate_profile_drivers(captures, control, candidate, profile_tags,
                             profile_target, manifests, live_runs,
                             live_audio_reference):
    """Verify paired profile inputs, status and lost samples without backfilling history."""
    dirs = {variant: captures / f'{variant}-profile-{tag}'
            for variant, tag in zip((control, candidate), profile_tags)}
    if not any(path.exists() for path in dirs.values()):
        return None
    for variant, path in dirs.items():
        if not path.exists():
            raise ValueError(f'{path}: paired profile capture is missing; '
                             f'both {control} and {candidate} profile dirs must exist')
        manifest_path = path / 'manifest.json'
        if not manifest_path.is_file():
            raise ValueError(f'{manifest_path}: profile manifest is missing')
        for label in ('server', 'client'):
            data_path = path / f'{label}.data'
            if not data_path.is_file() or data_path.stat().st_size == 0:
                raise ValueError(f'Incomplete profile capture: {data_path} is missing')
    loaded = {variant: json.loads((dirs[variant] / 'manifest.json').read_text())
              for variant in dirs}
    has_inputs = {variant: 'profile_inputs' in loaded[variant] for variant in dirs}
    if not any(has_inputs.values()):
        if any(m.get('audio_sha256') for m in loaded.values()):
            raise ValueError('voice profiles require profile_inputs; legacy support is avatar-only')
        for variant, path in dirs.items():
            status_path = path / 'suite-status.json'
            if not status_path.is_file():
                raise ValueError(f'{status_path}: legacy profile suite-status is missing; '
                                 f'historical default drivers must record failed_commands')
            try:
                status = json.loads(status_path.read_text())
            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                raise ValueError(f'{status_path}: legacy profile suite-status is unreadable: {error}')
            if status.get('failed_commands') != []:
                raise ValueError(f'{status_path}: legacy profile capture failed: '
                                 f'{status.get("failed_commands")}')
        for path in dirs.values():
            _require_zero_lost_reports(path)
        return None
    if not all(has_inputs.values()):
        missing = sorted(variant for variant, present in has_inputs.items() if not present)
        raise ValueError('profile workload inputs differ across variants: '
                         f'missing profile_inputs on {", ".join(missing)}')
    required_inputs = {'clients', 'speakers', 'voice_speaker_percent', 'workers',
                       'rayon_threads', 'server_tokio_workers', 'movement_interval_ms', 'unity_frame_accumulator_fps',
                       'voice_frame_duration_ms', 'voice_reencode', 'server_config_fixture_sha256',
                       'server_port', 'health_port', 'warmup_seconds', 'measurement_window_seconds',
                       'no_server_avatar_diagnostics', 'no_client_shared_receive',
                       'client_voice_all_clients', 'server_voice_diagnostics'}
    for variant in dirs:
        inputs = loaded[variant].get('profile_inputs')
        if not isinstance(inputs, dict) or not inputs:
            raise ValueError(f'{dirs[variant] / "manifest.json"}: '
                             f'profile_inputs map is missing or empty')
        if not required_inputs.issubset(inputs):
            raise ValueError(f'{dirs[variant]}: required profile_inputs fields are missing')
    environments = {}
    for variant, manifest in loaded.items():
        environment = manifest.get('relevant_environment')
        if not isinstance(environment, dict):
            raise ValueError(f'{dirs[variant]}: profile worker environment is missing')
        if environment.get('TOKIO_WORKER_THREADS') != str(manifest['profile_inputs']['server_tokio_workers']):
            raise ValueError(f'{dirs[variant]}: profile Tokio worker environment differs from declared inputs')
        if environment.get('RAYON_NUM_THREADS') != str(manifest['profile_inputs']['rayon_threads']):
            raise ValueError(f'{dirs[variant]}: profile Rayon worker environment differs from declared inputs')
        environments[variant] = environment
    if environments[control] != environments[candidate]:
        raise ValueError('profile worker environments differ across variants')
    if loaded[control]['profile_inputs'] != loaded[candidate]['profile_inputs']:
        raise ValueError('profile workload inputs differ across variants')
    live_fixtures = {run[case]['inputs'].get('server_config_fixture_sha256')
                     for runs in live_runs.values() for run in runs for case in run}
    if len(live_fixtures) != 1 or next(iter(live_fixtures)) is None:
        raise ValueError('live runs do not have a single fixture identity')
    live_fixture = next(iter(live_fixtures))
    for variant in dirs:
        manifest = loaded[variant]
        inputs = manifest['profile_inputs']
        if manifest.get('fixture_sha256') != live_fixture:
            raise ValueError(f'{dirs[variant] / "manifest.json"}: '
                             f'fixture hash does not match live fixture')
        if inputs.get('server_config_fixture_sha256') != live_fixture:
            raise ValueError(f'{dirs[variant] / "manifest.json"}: '
                             f'profile_inputs fixture hash does not match live fixture')
        frozen_fixture = manifests[variant].get('fixture_sha256')
        if frozen_fixture is not None and frozen_fixture != live_fixture:
            raise ValueError(f'{variant}: frozen manifest fixture hash differs from live captures')
        audio = manifest.get('audio_sha256')
        if not isinstance(audio, dict) or not audio:
            raise ValueError(f'{dirs[variant] / "manifest.json"}: '
                             f'profile voice corpus audio_sha256 map is missing or empty')
    if loaded[control].get('audio_sha256') != loaded[candidate].get('audio_sha256'):
        raise ValueError('profile voice corpus audio hashes differ across variants')
    if loaded[control].get('audio_sha256') != live_audio_reference:
        raise ValueError('profile voice corpus audio hashes differ from live captures')
    for variant, path in dirs.items():
        status_path = path / 'driver-status.json'
        if not status_path.is_file():
            raise ValueError(f'{status_path}: profile driver-status is missing')
        try:
            status = json.loads(status_path.read_text())
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise ValueError(f'{status_path}: profile driver-status is unreadable: {error}')
        if status.get('capture_ok') is not True:
            raise ValueError(f'{status_path}: profile capture_ok is not True')
        harness = status.get('harness') or {}
        if harness.get('exit_code') != 0 or harness.get('timed_out') is not False:
            raise ValueError(f'{status_path}: profile harness did not complete successfully')
        for section in ('profilers', 'reports'):
            entries = status.get(section) or {}
            for label in ('server', 'client'):
                entry = entries.get(label) or {}
                if entry.get('ok') is not True or entry.get('exit_code') != 0:
                    raise ValueError(f'{status_path}: profile {section}[{label}] is not ok')
                if section == 'reports' and 'Total Lost Samples: 0' not in str(
                        entry.get('lost_samples_header')):
                    raise ValueError(f'{status_path}: profile reports[{label}] lost-sample header '
                                     f'is not zero')
        validation = status.get('validation') or {}
        if len(validation) != 2:
            raise ValueError(f'{status_path}: profile validation must cover avatar and voice')
        for label in ('avatar', 'voice'):
            entry = validation.get(label) or {}
            if entry.get('ok') is not True or entry.get('exit_code') != 0:
                raise ValueError(f'{status_path}: profile validation[{label}] is not ok')
        voice = validation.get('voice') or {}
        if voice.get('valid') is not True or voice.get('capacity_pass') is not True:
            raise ValueError(f'{status_path}: profile voice validation gates are not True')
        voice_csv = status.get('server_voice_csv') or {}
        if voice_csv.get('ok') is not True:
            raise ValueError(f'{status_path}: profile server voice csv is not ok')
    for path in dirs.values():
        _require_zero_lost_reports(path)
    return loaded[control]['profile_inputs']


def profile_samples(path):
    lost_samples = require_zero_lost(path.with_suffix('.report.txt'))
    export = path.with_suffix('.leaf-samples.txt')
    if not export.exists() or not export.stat().st_size:
        temporary = export.with_suffix('.tmp')
        try:
            with temporary.open('w') as stream:
                subprocess.run(['perf', 'script', '--ns', '--hide-call-graph', '-F', 'time,period,ip,sym',
                                '-i', str(path)], stdout=stream, check=True)
            temporary.replace(export)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
    samples = []
    for line in export.read_text().splitlines():
        match = re.match(r'\s*([\d.]+):\s+(\d+)\s+[0-9a-f]+\s+(.+)', line)
        if match:
            samples.append((float(match[1]), int(match[2]), match[3]))
    if not samples:
        raise ValueError(f'No perf samples parsed from {export}')
    if any(period <= 0 for _, period, _ in samples):
        raise ValueError(f'Invalid perf sample period in {export}')
    first = min(t for t, _, _ in samples)
    totals = collections.Counter()
    bins = collections.defaultdict(collections.Counter)
    for t, period, symbol in samples:
        totals[symbol] += period
        bins[int(t - first)][symbol] += period
    total = sum(totals.values())
    return {'sample_count': len(samples), 'lost_samples': lost_samples, 'period_sum': total,
            'complete_seconds': int(max(t for t, _, _ in samples) - first),
            'shares': {s: v / total * 100 for s, v in totals.items()},
            'bins': {str(t): {s: n / sum(v.values()) * 100 for s, n in v.items()}
                     for t, v in bins.items()}}
