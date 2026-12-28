"""Validate input identities, recorded controls and cohort eligibility."""

import json


def validate_trial_inputs(live, manifests, control, candidate, client_change_reason=None):
    """Allow only a declared client identity change; preserve every workload gate."""
    client_hashes = {}
    for variant, runs in live.items():
        manifest = manifests[variant]
        client_hash = manifest.get('client_sha256') or manifest['binaries'].get('client')
        if not client_hash:
            raise ValueError(f'{variant}: frozen client identity is missing')
        client_hashes[variant] = client_hash
        for run in runs:
            for case, record in run.items():
                if record['server_sha256'] != manifest['binaries']['server']:
                    raise ValueError(f'{variant}/{case}: server binary does not match frozen manifest')
                if record['inputs']['client_binary_sha256'] != client_hash:
                    raise ValueError(f'{variant}/{case}: client binary does not match frozen manifest')
    if client_change_reason and client_hashes[control] == client_hashes[candidate]:
        raise ValueError('Declared client change requires different frozen client identities')
    for case in live[control][0]:
        inputs = live[control][0][case]['inputs']
        expected = {k: v for k, v in inputs.items()
                    if not client_change_reason or k != 'client_binary_sha256'}
        for runs in live.values():
            for run in runs:
                actual = {k: v for k, v in run[case]['inputs'].items()
                          if not client_change_reason or k != 'client_binary_sha256'}
                if actual != expected:
                    raise ValueError(f'{case}: workload inputs differ across trials')


def validate_live_eligibility(live):
    """Reject any cohort containing a live trial that failed a workload gate."""
    failures = []
    for variant, runs in live.items():
        for trial_index, run in enumerate(runs):
            for case, record in run.items():
                if record.get('eligible') is not True:
                    failures.append(f'{variant}/trial[{trial_index}]/{case}')
    if failures:
        raise ValueError('ineligible live trials cannot be aggregated: ' + ', '.join(failures))


def validate_micro_manifests(captures, variant, tags, frozen_manifest):
    frozen_binaries = frozen_manifest.get('binaries', {})
    frozen_client = frozen_manifest.get('client_sha256') or frozen_binaries.get('client')
    signature = None
    for tag in tags:
        path = captures / f'{variant}-micro-{tag}' / 'manifest.json'
        if not path.is_file():
            raise ValueError(f'{path}: micro manifest is missing')
        manifest = json.loads(path.read_text())
        binaries = manifest.get('binaries')
        client = manifest.get('client_sha256')
        if not isinstance(binaries, dict) or not client:
            raise ValueError(f'{path}: binary map or client_sha256 is missing')
        current = (binaries, client)
        if signature is not None and current != signature:
            raise ValueError(f'{path}: micro binary identities differ across {variant} tags')
        signature = current
        for name, digest in binaries.items():
            expected = frozen_binaries.get(name)
            if expected is not None and digest != expected:
                raise ValueError(f'{path}: {name} hash differs from frozen {variant} manifest')
        if frozen_client is not None and client != frozen_client:
            raise ValueError(f'{path}: client hash differs from frozen {variant} manifest')


def validate_live_audio(captures, control, candidate, tags, manifests):
    """Require one identical voice corpus across every live tag and variant.

    Workload inputs carry only the audio folder path, so a content swap at
    the same path would otherwise compare different corpora. Every live
    capture manifest records audio_sha256 per clip; every manifest is
    required and every map must be nonempty and agree. Every supported
    complete optimization suite includes two voice cases, so all absent,
    partly absent, or empty audio maps raise. There is intentionally no
    audio-change exception for optimizations.
    """
    paths = {f'{variant}-live-{tag}': captures / f'{variant}-live-{tag}' / 'manifest.json'
             for variant in (control, candidate) for tag in tags}
    missing = sorted(key for key, path in paths.items() if not path.is_file())
    if missing:
        raise ValueError('live manifests are missing, cannot verify voice corpus identity: '
                         + ', '.join(missing))
    audio_maps = {}
    for key, path in paths.items():
        audio = json.loads(path.read_text()).get('audio_sha256')
        if not isinstance(audio, dict) or not audio:
            raise ValueError(f'{path}: audio_sha256 map is missing or empty')
        audio_maps[key] = audio
    reference = sorted(audio_maps)[0]
    for key in sorted(audio_maps)[1:]:
        if audio_maps[key] != audio_maps[reference]:
            raise ValueError(f'{key}: voice corpus audio hashes differ from {reference}')
    for variant in (control, candidate):
        frozen_audio = manifests[variant].get('audio_sha256')
        if frozen_audio and frozen_audio != audio_maps[reference]:
            raise ValueError(f'{variant}: frozen manifest audio hashes differ from live captures')
    return audio_maps[reference]
