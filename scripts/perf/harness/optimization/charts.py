"""Optional matplotlib heatmaps. JSON-only comparisons have no plotting dependencies."""

import collections
from statistics import median as med


def plots(summary, prefix):
    import numpy as np
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.colors import TwoSlopeNorm

    live = summary['live_aggregate']
    cpu_target = summary.get('profile_target', 'server')
    keys = ['gap_p95_ms', 'observer_items_per_second', f'{cpu_target}_cpu_cores', 'combined_cpu_cores']
    labels = ['Avatar p95\ngap', 'Applied\nitems/s', f'{cpu_target.title()}\nCPU', 'Combined\nCPU']
    cases = list(live)
    def percentage(value):
        return float('nan') if value is None else value
    matrix = [[percentage(live[case][key]['change_percent']) for key in keys] for case in cases]
    fig, ax = plt.subplots(figsize=(8, 3.7), constrained_layout=True)
    signed = [[v * (-1 if key == 'observer_items_per_second' else 1)
               for key, v in zip(keys, row)] for row in matrix]
    scale = max([5] + [abs(x) for row in signed for x in row if np.isfinite(x)])
    image = ax.imshow(signed, aspect='auto', cmap='RdYlGn_r', norm=TwoSlopeNorm(vcenter=0, vmin=-scale, vmax=scale))
    ax.set_xticks(range(len(keys)), labels)
    ax.set_yticks(range(len(cases)), cases)
    live_count = len(summary['trial_tags']['live'])
    ax.set_title(f'Live workload changes · {live_count} trial{"s" if live_count != 1 else ""} per variant')
    for i, row in enumerate(matrix):
        for j, value in enumerate(row):
            label = f'{value:+.1f}%' if np.isfinite(value) else 'n/a'
            ax.text(j, i, label, ha='center', va='center')
    fig.colorbar(image, ax=ax, label='Normalized change (%)')
    ax.set_xlabel('Green indicates improvement and red indicates regression. Each value is a median across trials.', fontsize=9)
    for extension in ('png', 'svg'):
        fig.savefig(str(prefix) + '-benchmarks.' + extension, dpi=160)
    plt.close(fig)

    micro = summary['micro_aggregate']
    cases = list(micro)
    matrix = []
    for case in cases:
        record = micro[case]
        key = next(key for key in ('ns', 'completion_ms', 'p95_ms') if key in record)
        row = [percentage(record[key]['change_percent']),
               percentage(record.get('rate', {}).get('change_percent')),
               float('nan')]
        if case.startswith(('registry-', 'reliable-')):
            values = {variant: [run[case]['counters'].get('task-clock') for run in runs]
                      for variant, runs in summary['micro_runs'].items()}
            control, candidate = summary['variant_order']
            # Unsupported perf counters leave an empty cell. Never filter one
            # trial out of the comparison just because it lacks task-clock.
            if all(value is not None for group in values.values() for value in group):
                baseline = med(values[control])
                if baseline:
                    row[2] = (med(values[candidate]) / baseline - 1) * 100
        matrix.append(row)
    signed = np.array(matrix) * [1, -1, 1]
    fig, ax = plt.subplots(figsize=(9, 12), constrained_layout=True)
    image = ax.imshow(np.ma.masked_invalid(signed), aspect='auto', cmap='RdYlGn_r',
                      norm=TwoSlopeNorm(vcenter=0, vmin=-20, vmax=20))
    labels = [case.replace('dc122ac_fresh_all_snapshot', 'fresh-all')
              .replace('filtered_reused_snapshot', 'active-reused')
              .replace('main_guard_scan', 'guard') for case in cases]
    ax.set_yticks(range(len(cases)), labels)
    ax.set_xticks(range(3), ['Time / p95', 'Requests/s', 'Process CPU'])
    micro_count = len(summary['trial_tags']['micro'])
    ax.set_title(f'All {len(cases)} low-level subcases · {micro_count} trial{"s" if micro_count != 1 else ""} per variant')
    for i, row in enumerate(matrix):
        for j, value in enumerate(row):
            if np.isfinite(value):
                ax.text(j, i, f'{value:+.1f}%', ha='center', va='center', fontsize=9)
    fig.colorbar(image, ax=ax, label='Normalized change (%) · color saturates at ±20%')
    ax.set_xlabel('Process CPU includes setup and driver. Blank = unavailable.\nGreen indicates improvement and red indicates regression. Compare unchanged controls for drift.', fontsize=9, labelpad=12)
    for extension in ('png', 'svg'):
        fig.savefig(str(prefix) + '-micro.' + extension, dpi=160)
    plt.close(fig)

    profiles = summary['profiles']
    if profiles:
        totals = collections.Counter()
        for record in profiles.values():
            totals.update(record['shares'])
        symbols = [s for s, _ in totals.most_common(14)]
        def label(symbol):
            if 'core::iter::adapters::map::Map' in symbol:
                return 'Iterator fold'
            if 'dashmap::DashMap' in symbol:
                return 'Peer map lookup'
            if 'alloc::vec::spec_from_iter' in symbol:
                return 'Vector collection'
            if 'ZSTD_compressBlock_fast_extDict' in symbol:
                return 'Zstd dictionary block'
            if 'ZSTD_compressBlock_fast_dictMatch' in symbol:
                return 'Zstd dictionary match'
            name = symbol.replace('basis_server_core::avatar_sync::AvatarSyncSystem::', '')
            name = name.replace('basis_server_core::avatar_sync::', '')
            name = name.replace('basis_client_core::avatar::PoseState::', '')
            name = name.replace('basis_client_core::avatar::', '').replace('basis_client_core::', '')
            name = name.replace('basis_protocol::avatar_delta::', '').replace('bytes::bytes::', '')
            return name if len(name) <= 28 else name[:25] + '…'
        names = [label(symbol) for symbol in symbols]
        fig, axes = plt.subplots(1, len(profiles), figsize=(8.5, 6), constrained_layout=True, sharey=True, squeeze=False)
        fig.suptitle(f'Native {summary.get("profile_target", "server")} user-cycle heatmap')
        axes = list(axes[0])
        for ax, (variant, record) in zip(axes, profiles.items()):
            # The last time bin may contain only a few milliseconds of samples.
            # Keep complete seconds so a partial-bin spike is not drawn as 1 s.
            duration = record['complete_seconds']
            matrix = [[record['bins'].get(str(t), {}).get(symbol, 0) for t in range(duration)] for symbol in symbols]
            image = ax.imshow(matrix, aspect='auto', cmap='inferno', vmin=0, vmax=35,
                              extent=(0, duration, len(symbols)-.5, -.5))
            ax.set_title(f'{variant} · {record["sample_count"]:,} samples')
            ax.set_xlabel('Seconds within 30-second recording')
            ax.set_yticks(range(len(symbols)), names)
        fig.colorbar(image, ax=list(axes), extend='max',
                     label='Estimated user-cycle share per second (%) · color saturates at 35%')
        for extension in ('png', 'svg'):
            fig.savefig(str(prefix) + '-profile.' + extension, dpi=160)
        plt.close(fig)
