import csv
import json
import pathlib
import tempfile
import unittest
from unittest.mock import patch

from harness.analysis import interpolate_health_counter, server_udp_metrics, summarize
from harness.server import OBSERVER_FILE, OBSERVER_ID


def sample(time, bytes_in, bytes_out):
    return {
        'monotonic_seconds': time,
        'health': {'extended': {'rawUdp': {'bytesIn': bytes_in, 'bytesOut': bytes_out}}},
    }


class ServerTransmitMetricsTests(unittest.TestCase):
    def test_rates_interpolate_at_fixed_window_boundaries(self):
        samples = [sample(0, 100, 200), sample(10, 1_100_100, 2_000_200)]
        metrics = server_udp_metrics(samples, 2, 8, 6, 1000)
        self.assertAlmostEqual(metrics['server_receive_mbps'], 0.88)
        self.assertAlmostEqual(metrics['server_transmit_mbps'], 1.6)
        self.assertAlmostEqual(metrics['server_transmit_capacity_percent'], 0.16)

    def test_counter_interpolation_rejects_invalid_time_and_nonfinite_counter(self):
        with self.assertRaisesRegex(ValueError, 'nonpositive'):
            interpolate_health_counter([sample(1, 1, 1), sample(1, 2, 2)], 1, 'rawUdp', 'bytesOut')
        with self.assertRaisesRegex(ValueError, 'Invalid health counter'):
            interpolate_health_counter([sample(0, 1, float('nan')), sample(2, 2, 3)], 1, 'rawUdp', 'bytesOut')

    def test_window_rejects_interior_counter_reset_even_when_endpoints_recover(self):
        samples = [sample(0, 0, 0), sample(5, 100, 100), sample(10, 0, 0), sample(15, 200, 200)]
        with self.assertRaisesRegex(ValueError, 'counter reset'):
            server_udp_metrics(samples, 2, 13, 11, 1000)

    def test_invalid_window_or_capacity_is_rejected(self):
        samples = [sample(0, 0, 0), sample(2, 10, 10)]
        with self.assertRaisesRegex(ValueError, 'window'):
            server_udp_metrics(samples, 0, 2, 0, 1000)
        with self.assertRaisesRegex(ValueError, 'capacity'):
            server_udp_metrics(samples, 0, 2, 2, 0)

    def test_summarize_reports_rates_and_accepts_matching_capacity_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = pathlib.Path(temporary)
            workload = {'clients': 2, 'window_seconds': 6, 'network_capacity_mbps': 1000,
                        'rayon_threads': None, 'tokio_workers': None}
            meta = {'completed': True, 'error': None, 'window_start_monotonic': 2,
                    'window_end_monotonic': 8, 'workload': dict(workload), 'client_exit_code': 0,
                    'server_exit_code': 0, 'started_unix_seconds': 1, 'finished_unix_seconds': 2}
            (capture / 'run.json').write_text(json.dumps(meta))
            (capture / 'server.log').write_text('')
            obs = {'gap_p50_ms': '10', 'gap_p95_ms': '20', 'applied_full_items': '300',
                   'applied_delta_items': '300', 'window_ms': '6000', 'near_peers': '1',
                   'expected_near_peers': '1', 'window_started': 'true', 'near_segment': '0',
                   'near_segment_ms': '6000'}
            zero_keys = ('missing_expected_peers', 'stale_peers_500ms', 'decode_errors',
                         'unapplied_deltas', 'malformed_items', 'non_newer_sequences',
                         'discontinuities', 'sequence_ambiguities', 'sequence_resyncs',
                         'sequence_order_unknown_gaps')
            obs.update({key: '0' for key in zero_keys})
            with (capture / 'observer.csv').open('w', newline='') as stream:
                csv.writer(stream).writerows([['metric', 'value'], *obs.items(), ['observed_channel', 'x']])
            with (capture / 'observer.sender.csv').open('w', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(['logical_client_index', 'socket_sent_full', 'socket_sent_delta',
                                 'generated_full', 'generated_delta', 'connected_at_end',
                                 'remote_peer_id_start', 'remote_peer_id_end', 'send_errors'])
                writer.writerow([0, 300, 0, 300, 0, 'true', '1', '1', 0])
                writer.writerow([1, 300, 0, 300, 0, 'true', '2', '2', 0])
            with (capture / 'server-pairs.global.csv').open('w', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(['elapsed_ms', 'tick_count', 'tick_micros', 'build_micros',
                                 'flush_micros', 'outbound_logical_avatar_sends', 'inbound_updates'])
                writer.writerow([0, 0, 0, 0, 0, 0, 0])
                writer.writerow([6000, 60, 60000, 30000, 15000, 600, 900])
            samples = [
                {'monotonic_seconds': time, 'server': {'cpu_seconds': time, 'rss_bytes': 1_000_000},
                 'client': {'cpu_seconds': time, 'rss_bytes': 1_000_000},
                 'players_online': 2, 'active_states': 2,
                 'health': {'extended': {
                     'rawUdp': {'bytesIn': byte_in, 'bytesOut': byte_out, 'wouldBlock': 0},
                     'appMessages': {'protocolErrors': 0}, 'reliable': {'retransmits': 0}},
                     'transport': {'nonReliableDroppedDatagrams': 0}}}
                for time, byte_in, byte_out in ((0, 100, 200), (5, 550_100, 1_000_200),
                                                (10, 1_100_100, 2_000_200))]
            (capture / 'samples.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in samples))
            frozen = {'server': {'sha256': 'same'}, 'client': {'sha256': 'same'},
                      'server_config': {'sha256': 'same'}, 'client_config': {'sha256': 'same'}}
            experiment = {'workload': workload, 'frozen': frozen, 'os_name': 'posix'}
            entry = {'name': 'case', 'lanes': 0, 'round': 0,
                     'server_settings': {'BASIS_AVATAR_FLUSH_LANES': '0'}, 'client_settings': {}}
            commands = {'server': ['/server'], 'client': ['/client', '--x', '/client-config'],
                        'server_environment': entry['server_settings'], 'client_environment': {}}
            (capture / 'commands.json').write_text(json.dumps(commands))
            with patch('harness.analysis.sha256', return_value='same'):
                with patch.object(pathlib.Path, 'open', autospec=True, side_effect=pathlib.Path.open) as opened:
                    result = summarize(capture, experiment, entry)
                    inputs = [call.args[0].name for call in opened.call_args_list]
                    for name in ('run.json', 'samples.jsonl', 'observer.csv', 'observer.sender.csv',
                                 'server-pairs.global.csv', 'commands.json'):
                        self.assertEqual(inputs.count(name), 1, name)
                # Historical fixed-ID manifests still load. Current captures must
                # wire both processes to the same election file for this run.
                self.assertNotIn('observer_file_provenance', result['checks'])
                observer = str(capture / 'observer.id')
                for client, server, valid in ((observer, observer, True), ('other', observer, False),
                                              (observer, 'other', False), (observer, None, False)):
                    current = dict(commands, client_environment={OBSERVER_FILE: client},
                                   server_environment=dict(entry['server_settings']))
                    if server:
                        current['server_environment'][OBSERVER_FILE] = server
                    (capture / 'commands.json').write_text(json.dumps(current))
                    checks = summarize(capture, experiment, entry)['checks']
                    self.assertEqual(checks['observer_file_provenance'], valid)
                    self.assertTrue(checks['setting_provenance'])
                for kind, fallback, valid in (('revisions', '0', True), ('revisions', '9', False),
                                              ('settings', '0', False)):
                    current = dict(commands, client_environment={OBSERVER_FILE: observer},
                                   server_environment={**entry['server_settings'], OBSERVER_FILE: observer,
                                                       OBSERVER_ID: fallback})
                    (capture / 'commands.json').write_text(json.dumps(current))
                    checked = summarize(capture, dict(experiment, comparison_kind=kind),
                                        dict(entry, variant='baseline'))
                    self.assertEqual(checked['checks']['observer_file_provenance'], valid)
                (capture / 'commands.json').write_text(json.dumps(commands))

            # One moving peer stays outside the observation radius for the whole window.
            far = dict(obs, near_peers='0', missing_expected_peers='1', gap_p50_ms='0',
                       gap_p95_ms='0', motion_observed_peers='1', peers_moved_at_least_one_meter='1',
                       all_peer_missing_expected_peers='0', all_peer_stale_500ms='0',
                       all_peer_gap_p50_ms='60', all_peer_gap_p95_ms='90', all_peer_applied_gaps='90',
                       all_peer_max_end_age_ms='20', all_peer_min_observed_span_ms='5900')
            for band in ('0_5', '5_10', '10_20', '20_40', 'over_40'):
                far[f'distance_{band}_peers'] = int(band == 'over_40')
                far[f'distance_{band}_gaps'] = 90 if band == 'over_40' else 0
            far['distance_over_40_p95_ms'] = '90'
            with patch('harness.analysis.sha256', return_value='same'), patch('harness.analysis.observer_metrics', return_value=far):
                for mode in ('fixed', 'random-walk'):
                    scoped = dict(experiment, workload=dict(workload, avatar_motion=mode))
                    checks = summarize(capture, scoped, entry)['checks']
                    for check in ('coverage', 'zero_missing_expected_peers', 'positive_metrics'):
                        self.assertEqual(checks[check], mode == 'random-walk', check)

            # Both observers share one marker; scene remains active through the
            # two-second receive grace while CPU/avatar counters stay at 6s.
            workload.update(additional_avatar_bytes=128, scene_data_bytes=128,
                            scene_data_interval_ms=50, scene_data_reliable=False)
            meta['workload'] = dict(workload)
            (capture / 'run.json').write_text(json.dumps(meta))
            commands['client'].extend(['--additional-avatar-bytes', '128', '--scene-data-bytes', '128',
                                      '--scene-data-interval-ms', '50', '--observe-scene-csv', str(capture / 'scene.csv'),
                                      '--scene-start-file', str(capture / 'observe-start.marker'),
                                      '--observe-avatar-start-file', str(capture / 'observe-start.marker')])
            (capture / 'commands.json').write_text(json.dumps(commands))
            scene = {'window_seconds': '8', 'sent_messages': '320', 'expected_observer_messages': '160',
                     'received_messages': '160', 'received_bytes': '20480', 'observed_senders': '1',
                     'send_errors': '0', 'backpressure_skips': '0', 'malformed_messages': '0',
                     'duplicate_messages': '0', 'out_of_order_messages': '0', 'latency_p50_upper_us': '0',
                     'latency_p95_upper_us': '255', 'latency_p99_upper_us': '511'}
            for key, value in [(None, None), ('received_messages', '150'), ('sent_messages', '280'),
                               ('malformed_messages', '1'), ('send_errors', '1'), ('backpressure_skips', '1'),
                               ('observed_senders', '0'), ('received_bytes', '0'), ('window_seconds', '5')]:
                changed = dict(scene)
                if key:
                    changed[key] = value
                with (capture / 'scene.csv').open('w', newline='') as stream:
                    csv.writer(stream).writerows([['metric', 'value'], *changed.items()])
                with self.subTest(scene_metric=key), patch('harness.analysis.sha256', return_value='same'):
                    mixed = summarize(capture, experiment, entry)
                    self.assertEqual(mixed['valid'], key is None, mixed['checks'])
                    self.assertTrue(mixed['checks']['positive_metrics'])
                    self.assertEqual(mixed['scene']['metrics'], changed)
                    self.assertEqual(mixed['metrics']['scene_send_errors'], int(changed['send_errors']))
                    self.assertAlmostEqual(mixed['metrics']['server_receive_mbps'], .88)
                    self.assertEqual(mixed['metrics']['scene_latency_p95_upper_ms'], .255)

        self.assertTrue(result['checks']['fixed_workload_provenance'])
        self.assertTrue(result['checks']['setting_provenance'])
        self.assertAlmostEqual(result['metrics']['server_receive_mbps'], 0.88)
        self.assertAlmostEqual(result['metrics']['server_transmit_mbps'], 1.6)
        self.assertAlmostEqual(result['metrics']['server_transmit_capacity_percent'], 0.16)


if __name__ == '__main__':
    unittest.main()
