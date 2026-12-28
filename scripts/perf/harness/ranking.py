"""Counterbalanced trial order, conservative comparisons and Markdown reports."""

import json
import statistics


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
    lines = ['# Local avatar settings tuning', '', f"Mode: {experiment['mode']}; {experiment['repeats']} repeats/setting; {experiment['workload']['clients']} clients; warmup/window {experiment['workload']['warmup_seconds']}/{experiment['workload']['window_seconds']}s; platform default flush lanes: {experiment['platform_default_flush_lanes']}.", '',
             '| Run | lanes | valid | applied p50/p95 ms | built work/s | applied items/s | input/s | server/client CPU cores | server RSS peak MiB |',
             '|---|---:|---|---|---:|---:|---:|---|---:|']
    for r in runs:
        m = r.get('metrics', {})
        def value(k, fmt='.2f'):
            return format(m[k], fmt) if k in m else '—'
        lines.append(f"| {r['name']} | {r['lanes']} | {r.get('valid', False)} | {value('gap_p50_ms')}/{value('gap_p95_ms')} | {value('built_logical_avatar_work_per_second', '.0f')} | {value('observer_applied_items_per_second', '.0f')} | {value('inbound_updates_per_second', '.0f')} | {value('server_cpu_cores')}/{value('client_cpu_cores')} | {value('server_rss_peak_mib')} |")
        failed = [k for k, v in r.get('checks', {}).items() if not v]
        if r.get('error') or failed:
            lines.extend(['', f"{r['name']}: {r.get('error') or ', '.join(failed)}", ''])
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
