"""Delivery, cadence and shutdown gates for the portable avatar benchmark."""

import csv
import math

from .io import csv_rows
from .observer import read_observer, sender_interval, sender_sends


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
        sent[peer] = sender_sends(sender)
    if not observed_ids.issubset(sent):
        return None
    return sent


def _delivery(senders, intervals, updates, counts, applied, *, max_per_peer):
    sent = sum(counts[p] for p in updates) if counts else None
    applied_ratio = applied / sent if sent else None
    ratios = {}
    by_interval = {}
    if counts:
        for sender, interval in zip(senders, intervals):
            peer = sender['remote_peer_id_start']
            if peer not in updates:
                continue
            # The colocated mixed profile has a 50 ms server floor. The 20 ms
            # sources cannot legitimately expect every input to be delivered.
            expected = min(counts[peer], max_per_peer) if max_per_peer else counts[peer]
            ratios[peer] = updates[peer] / expected if expected else 0
            group = by_interval.setdefault(interval, {'peers': 0, 'applied': 0, 'expected': 0})
            group['peers'] += 1
            group['applied'] += updates[peer]
            group['expected'] += expected
    minimum_ratio = min(ratios.values(), default=None)
    eligible = sum(group['expected'] for group in by_interval.values())
    eligible_ratio = applied / eligible if eligible else None
    return {'observed_sender_items': sent, 'observer_applied_ratio': applied_ratio,
            'minimum_peer_ratio': minimum_ratio, 'eligible_ratio': eligible_ratio,
            'by_interval_ms': by_interval}


def _server_counters(output, checks, window_seconds, max_pending_replacements):
    replacements = None
    buffered = None
    sendmmsg_datagrams = None
    global_path = output / 'server-pairs.global.csv'
    if global_path.exists():
        rows = csv_rows(global_path)
        if (len(rows) >= 2 and 'pending_replacements' in rows[0] and int(rows[0]['elapsed_ms']) == 0
                and int(rows[-1]['elapsed_ms']) >= window_seconds * 1000):
            replacements = int(rows[-1]['pending_replacements']) - int(rows[0]['pending_replacements'])
            if 'pending_buffered' in rows[0]:
                buffered = int(rows[-1]['pending_buffered']) - int(rows[0]['pending_buffered'])
            if 'sendmmsg_datagrams' in rows[0]:
                sendmmsg_datagrams = int(rows[-1]['sendmmsg_datagrams']) - int(rows[0]['sendmmsg_datagrams'])
    if max_pending_replacements is not None:
        checks['pending_replacements'] = replacements is not None and 0 <= replacements <= max_pending_replacements
    return {'pending_replacements': replacements, 'pending_buffered': buffered,
            'sendmmsg_datagrams': sendmmsg_datagrams}


def _process_metrics(samples):
    if not samples:
        raise ValueError("No process samples")
    last = samples[-1]
    elapsed = last.get("elapsed_seconds")
    if type(elapsed) not in (float, int) or not math.isfinite(elapsed) or elapsed <= 0:
        raise ValueError("Process elapsed_seconds must be finite and positive")
    return {label: {"cpu_core_equivalents": last[label + "_cpu_seconds"] / elapsed,
                    "peak_rss_bytes": max(row[label + "_rss_bytes"] for row in samples)}
            for label in ("server", "client")}


def summarize_capture(output, clients, window_seconds, samples, client_exit, server_exit,
                      movement_ms=20, min_applied_ratio=None, min_peer_ratio=None,
                      max_pending_replacements=None, mixed=False):
    processes = _process_metrics(samples)
    # The portable capture format historically allowed later metrics to
    # supersede earlier values. Strict tuning/PGO captures reject duplicates.
    observation = read_observer(output / 'observer.csv', strict_metrics=False)
    observer = observation.metrics
    senders = csv_rows(output / 'observer.sender.csv')
    intervals = [sender_interval(sender, movement_ms, mixed) for sender in senders]
    stable = (not observation.completed_segment and observer.get('near_segment') == '0'
              and int(observer.get('near_segment_ms', -1)) == window_seconds * 1000)
    # Walking senders can spend part or all of the window beyond the near
    # radius. Match the all-distance sender totals to all applied poses.
    moving = 'motion_observed_peers' in observer
    updates = observation.all_updates if moving else observation.near_updates
    coverage = 'motion_observed_peers' if moving else 'near_peers'
    missing = 'all_peer_missing_expected_peers' if moving else 'missing_expected_peers'
    stale = 'all_peer_stale_500ms' if moving else 'stale_peers_500ms'
    checks = {'client_shutdown': client_exit == 0, 'server_shutdown': server_exit == 0,
              'observer_started': observer.get('window_started') == 'true',
              'full_window': int(observer.get('window_ms', 0)) == window_seconds * 1000,
              'observer_coverage': int(observer.get(coverage, 0)) == clients - 1,
              'sender_records': len(senders) == clients,
              'stable_observer': stable,
              'sender_cadence': bool(senders) and all(sender_sends(s) >= max(1, window_seconds * 900 // interval)
                                                     for s, interval in zip(senders, intervals)),
              'sender_errors': all(int(s['send_errors']) == 0 for s in senders),
              'senders_connected': all(s['connected_at_end'] == 'true' for s in senders)}
    for key in (missing, stale, 'decode_errors', 'unapplied_deltas',
                'malformed_items', 'non_newer_sequences', 'discontinuities', 'sequence_ambiguities',
                'sequence_resyncs', 'sequence_order_unknown_gaps'):
        checks['zero_' + key] = int(observer.get(key, -1)) == 0
    seconds = int(observer.get('window_ms', 0)) / 1000
    applied = int(observer.get('applied_full_items', 0)) + int(observer.get('applied_delta_items', 0))
    checks['positive_application'] = applied > 0
    # Handovers split the tables between different observers. Match only a
    # full, stable window and exclude the actual observer from offered work.
    counts = observed_senders(senders, set(updates), clients) if stable else None
    if moving:
        checks['all_peer_updates'] = counts is not None and sum(updates.values()) == applied
    if (output / 'server-pairs.csv').exists():
        with (output / 'server-pairs.csv').open(newline='', encoding='utf-8-sig') as stream:
            ids = {row['observer_id'] for row in csv.DictReader(stream)}
        checks['diagnostic_observer'] = bool(counts) and ids == counts.keys() - updates.keys()
    delivery = _delivery(senders, intervals, updates, counts, applied,
                         max_per_peer=window_seconds * 20 if mixed else None)
    for gate, key, limit in (('per_peer_ratio', 'minimum_peer_ratio', min_peer_ratio),
                             ('applied_ratio', 'eligible_ratio', min_applied_ratio)):
        if limit is not None:
            checks[gate] = delivery[key] is not None and delivery[key] >= limit
    counters = _server_counters(output, checks, window_seconds, max_pending_replacements)
    return {'valid': all(checks.values()), 'failed_checks': [k for k, v in checks.items() if not v],
            'observer': observer, 'observer_items_per_second': applied / seconds if seconds else 0,
            'minimum_sender_sends': min(map(sender_sends, senders), default=0),
            'processes': processes, **delivery, **counters}
