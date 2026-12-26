"""Compare frozen server revisions using one fixed Rust-client avatar workload."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import statistics
import sys

from . import settings
from .cohort import prepare_cohort, run_experiment_cohort, tool_hashes
from .io import PERF, sha256, write_json
from .process import cpu_list, interruptible
from .ranking import run_order
from .workload import MIXED_DEFAULTS, add_mixed_options, workload_metadata


@contextmanager
def coordinator_affinity(args):
    original = os.sched_getaffinity(0)
    unused = original - set(cpu_list(args.server_cpus)) - set(cpu_list(args.client_cpus))
    if unused:
        os.sched_setaffinity(0, unused)
    try:
        yield
    finally:
        if unused:
            os.sched_setaffinity(0, original)


def aggregate(runs, repeats):
    expected = run_order(['baseline', 'candidate'], repeats)
    complete = (len(runs) == repeats * 2 and all(r.get('valid') for r in runs)
                and [(r.get('round'), r.get('variant')) for r in runs] == expected
                and all(a['finished_unix_seconds'] <= b['started_unix_seconds'] for a, b in zip(runs, runs[1:])))
    grouped = {v: [r for r in runs if r.get('variant') == v and r.get('metrics')] for v in ('baseline', 'candidate')}
    stats = {v: {k: {'median': statistics.median(r['metrics'][k] for r in rs),
                     'min': min(r['metrics'][k] for r in rs), 'max': max(r['metrics'][k] for r in rs)}
                 for k in rs[0]['metrics']} for v, rs in grouped.items() if rs}
    paired = []
    for round_index in range(repeats):
        pair = {r['variant']: r for r in runs if r.get('round') == round_index and r.get('metrics')}
        if set(pair) == {'baseline', 'candidate'}:
            paired.append({'round': round_index, 'candidate_change_percent': {
                k: (100 * (pair['candidate']['metrics'][k] / pair['baseline']['metrics'][k] - 1)
                    if pair['baseline']['metrics'][k] else None)
                for k in pair['baseline']['metrics']}})
    return {'complete_and_valid': complete, 'statistics': stats, 'paired_comparisons': paired,
            'interpretation': 'Descriptive process-level comparisons; no significance or speedup claim. Check input, retained work, applied cadence and errors together.'}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ('baseline', 'candidate', 'client', 'build-manifest', 'output'):
        parser.add_argument('--' + flag, type=Path, required=True)
    parser.add_argument('--blocks', type=int, default=2)
    parser.add_argument('--clients', type=int, default=250)
    parser.add_argument('--warmup-seconds', type=int, default=45)
    parser.add_argument('--window-seconds', type=int, default=60)
    parser.add_argument('--server-cpus', default='2-9')
    parser.add_argument('--client-cpus', default='10-15')
    add_mixed_options(parser)
    supplied = parser.parse_args(argv)
    if platform.system() != 'Linux' or supplied.blocks < 1:
        parser.error('This coordinator requires Linux and at least one balanced block')
    # Reuse existing bounds, CPU-only fixture and worker validation. No settings
    # are swept: the same explicit Linux flush-lane value is used for both revisions.
    args = settings.ExperimentOptions(
        server=supplied.baseline, client=supplied.client, output=supplied.output,
        clients=supplied.clients, warmup_seconds=supplied.warmup_seconds,
        window_seconds=supplied.window_seconds, repeats=supplied.blocks * 2,
        server_cpus=supplied.server_cpus, client_cpus=supplied.client_cpus,
        rayon_threads=4, tokio_workers=4, client_workers=4,
        **{name: getattr(supplied, name) for name in MIXED_DEFAULTS})
    settings.validate(args)
    if set(cpu_list(args.server_cpus)) & set(cpu_list(args.client_cpus)):
        parser.error('Server and client CPU sets must be disjoint')
    candidate = supplied.candidate.resolve()
    if not candidate.is_file() or sha256(candidate) == sha256(args.server):
        parser.error('Candidate must be an existing binary distinct from baseline')
    build = json.loads(supplied.build_manifest.read_text())
    if build['binary_sha256'] != {'baseline': sha256(args.server), 'candidate': sha256(candidate), 'client': sha256(args.client)}:
        parser.error('Build-manifest binary hashes do not match selected binaries')
    with interruptible(), settings.experiment_lock(), coordinator_affinity(args):
        env, cleared = settings.clean_environment(args.server_config, args.client_config)
        artifacts, server_env, client_env = prepare_cohort(args, env, {'baseline': args.server, 'candidate': candidate})
        server_env['BASIS_AVATAR_FLUSH_LANES'] = '0'
        tools = tool_hashes('compare-avatar-revisions.py', 'tune-avatar-settings.py')
        experiment = {'comparison_kind': 'revisions', 'os_name': os.name, 'repeats': args.repeats,
                      'coordinator_affinity': sorted(os.sched_getaffinity(0)),
                      'platform': platform.platform(), 'build': build, 'frozen': artifacts,
                      'cleared_environment_keys': cleared, 'tool_sha256': tools, 'runs': [],
                      'invocation': [sys.executable, str(PERF / 'compare-avatar-revisions.py'), *(argv if argv is not None else sys.argv[1:])],
                      'workload': workload_metadata(args)}

        def save(runs):
            write_json(args.output / 'summary.json', {
                'experiment': experiment, 'runs': runs, 'comparison': aggregate(runs, args.repeats)})

        status = run_experiment_cohort(args, experiment, server_env, client_env, save)
        if not status:
            print('Completed; all runs retained in ' + str(args.output / 'summary.json'))
        return status
