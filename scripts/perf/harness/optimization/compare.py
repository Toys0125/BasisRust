"""Compare frozen ABBA suite captures and plot benchmark/perf heatmaps.

Input directories use <variant>-micro-<tag>, <variant>-live-<tag> and
<variant>-profile-<tag>. Logs and *.perf.csv come from perf stat; live captures
are produced by run-windows-avatar-workload.py (also supports Linux).
Plotting requires matplotlib; JSON analysis uses only the standard library.
"""

import argparse
import json
import pathlib

from ..io import write_json
from .charts import plots
from .profiles import profile_samples, validate_profile_drivers, validate_profile_manifest
from .trials import aggregate, micro_counters, read_live, read_micro
from .validation import (validate_live_audio, validate_live_eligibility, validate_micro_manifests,
                         validate_trial_inputs)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('captures', type=pathlib.Path)
    parser.add_argument('--control', default='baseline')
    parser.add_argument('--candidate', default='candidate')
    parser.add_argument('--tags', nargs='+', default=['abba1', 'abba2'])
    parser.add_argument('--micro-tags', nargs='+', help='separate adjacent confirmation tags for low-level trials')
    parser.add_argument('--output', type=pathlib.Path, required=True, help='output filename prefix')
    parser.add_argument('--no-plots', action='store_true')
    parser.add_argument('--profile-tags', nargs=2, default=['initial', 'final'])
    parser.add_argument('--profile-target', choices=['server', 'client'], default='server')
    parser.add_argument('--client-change-reason', help='explicitly declare a changed workload client; all other inputs must match')
    args = parser.parse_args(argv)
    if args.control == args.candidate:
        parser.error('Control and candidate must be different variants')
    micro_tags = args.micro_tags or args.tags
    micro, live, profiles, manifests, counters = {}, {}, {}, {}, {}
    for variant in (args.control, args.candidate):
        manifest = args.captures / variant / 'manifest.json'
        if not manifest.exists():
            manifest = args.captures / f'{variant}-live-{args.tags[0]}' / 'manifest.json'
        manifests[variant] = json.loads(manifest.read_text())
        validate_micro_manifests(args.captures, variant, micro_tags, manifests[variant])
        paths = [args.captures / f'{variant}-micro-{tag}' for tag in micro_tags]
        counters[variant] = [micro_counters(path) for path in paths]
        micro[variant] = [read_micro(path, counts) for path, counts in zip(paths, counters[variant])]
        live[variant] = [read_live(args.captures / f'{variant}-live-{tag}') for tag in args.tags]
    validate_trial_inputs(live, manifests, args.control, args.candidate, args.client_change_reason)
    validate_live_eligibility(live)
    live_audio_reference = validate_live_audio(args.captures, args.control, args.candidate, args.tags, manifests)
    profile_pair_inputs = validate_profile_drivers(args.captures, args.control, args.candidate,
                                                   args.profile_tags, args.profile_target,
                                                   manifests, live, live_audio_reference)
    for variant, profile_tag in zip([args.control, args.candidate], args.profile_tags):
        data = args.captures / f'{variant}-profile-{profile_tag}' / f'{args.profile_target}.data'
        if data.exists():
            validate_profile_manifest(data.parent / 'manifest.json', variant,
                                      manifests[variant], live[variant])
            profiles[variant] = profile_samples(data)
        elif data.parent.exists():
            raise ValueError(f'Incomplete profile capture: {data} is missing')
    # Published summaries keep input identities without machine-local paths.
    for runs in micro.values():
        for run in runs:
            for record in run.values():
                if 'config' in record.get('details', {}):
                    record['details']['config'] = pathlib.Path(record['details']['config']).name
    for runs in live.values():
        for run in runs:
            for record in run.values():
                folder = record['inputs']['voice_audio_folder']
                if folder:
                    record['inputs']['voice_audio_folder'] = pathlib.Path(folder).name
    summary = {'micro_runs': micro, 'live_runs': live,
               'variant_order': [args.control, args.candidate],
               'trial_tags': {'live': args.tags, 'micro': micro_tags},
               'micro_command_counters': counters,
               'micro_aggregate': aggregate(micro, args.control, args.candidate),
               'live_aggregate': aggregate(live, args.control, args.candidate),
               'profiles': profiles, 'profile_target': args.profile_target,
               'profile_inputs': profile_pair_inputs,
               'client_change_reason': args.client_change_reason, 'manifests': manifests,
               'live_all_eligible': all(record['eligible'] for runs in live.values()
                                        for run in runs for record in run.values())}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    write_json(args.output.with_suffix('.json'), summary)
    if not args.no_plots:
        plots(summary, args.output)
    print(json.dumps({'live_all_eligible': summary['live_all_eligible'],
                      'micro_cases': len(summary['micro_aggregate']),
                      'live_cases': len(summary['live_aggregate'])}))
