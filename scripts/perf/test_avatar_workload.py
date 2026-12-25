"""Avatar benchmark gates require actual application and sustained senders."""
import csv
import importlib.util
import io
import pathlib
import tempfile
import unittest
import xml.etree.ElementTree as ET
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('avatar_workload', pathlib.Path(__file__).with_name('run-avatar-workload.py'))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class AvatarCaptureTests(unittest.TestCase):
    def test_optional_final_health_timeout_preserves_completed_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            samples = self.capture(path)
            health_path = path / 'health.jsonl'
            health_path.write_text('{"players": 2}\n')

            def timeout(port, capture):
                with (path / 'samples.csv').open(newline='') as file:
                    self.assertEqual(list(csv.DictReader(file)), [
                        {key: str(value) for key, value in samples[0].items()}])
                raise TimeoutError('health endpoint timed out')

            with patch.object(runner, 'health', side_effect=timeout):
                error = runner.finish_samples(path, samples, 10666, health_path)
            self.assertIn('TimeoutError', error)
            self.assertEqual(health_path.read_text(), '{"players": 2}\n')
            result = runner.summarize_capture(path, 2, 10, samples, 0, 0)
            self.assertTrue(result['valid'])
            self.assertEqual(result['processes']['server']['cpu_core_equivalents'], .5)

    def test_voice_and_silent_control_use_same_receive_settings(self):
        output = pathlib.Path("capture")
        env = {}
        self.assertEqual(runner.voice_options(None, None, output, env), [])
        self.assertEqual(env, {})
        self.assertEqual(runner.voice_options(0, None, output, env), [])
        self.assertEqual(env, {"BASIS_CLIENT_SHARED_RECEIVE": "0", "BASIS_CLIENT_LOAD_SINK_FILTER": "0"})
        voice_env = {}
        options = runner.voice_options(10, pathlib.Path("clips"), output, voice_env)
        self.assertEqual(voice_env.pop("BASIS_VOICE_DIAGNOSTIC_CSV"), str(output / "voice.csv"))
        self.assertEqual(voice_env, env)
        self.assertIn("--no-voice-reencode", options)
        self.assertEqual(options[options.index("--voice-speaker-percent") + 1], "10")

    def test_voice_metrics_require_traffic_and_exclude_the_sender(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory)
            for received in (0, 19):
                (output / "voice.summary.csv").write_text(
                    "metric,value\nclients,3\nwindow_ms,10000\nsent_packets,10\n"
                    f"received_packets,{received}\nsend_errors,0\nmalformed_packets,0\nself_received_packets,0\n")
                summary = {"valid": True, "failed_checks": []}
                runner.add_voice_metrics(summary, output, 3, 10)
                self.assertEqual(summary["voice_raw_fanout_ratio"], received / 20)
                self.assertEqual(summary["valid"], bool(received))
                self.assertEqual(summary["failed_checks"], [] if received else ["voice_traffic"])

    def capture(self, path, corrupt=False, stalled=False, sent=500):
        observer = {'window_started': 'true', 'window_ms': '10000', 'near_peers': '1',
                    'near_segment': '0', 'near_segment_ms': '10000', 'non_newer_sequences': '0',
                    'discontinuities': '0', 'sequence_ambiguities': '0', 'sequence_resyncs': '0',
                    'sequence_order_unknown_gaps': '0',
                    'missing_expected_peers': '0', 'stale_peers_500ms': '0',
                    'decode_errors': '1' if corrupt else '0', 'unapplied_deltas': '0',
                    'malformed_items': '0', 'applied_full_items': '100', 'applied_delta_items': '0'}
        with (path / 'observer.csv').open('w', newline='') as file:
            writer = csv.writer(file); writer.writerow(['metric', 'value']); writer.writerows(observer.items())
        with (path / 'observer.sender.csv').open('w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=['socket_sent_full', 'socket_sent_delta', 'send_errors', 'connected_at_end'])
            writer.writeheader()
            writer.writerows([{'socket_sent_full': 0 if stalled else sent, 'socket_sent_delta': 0,
                               'send_errors': 0, 'connected_at_end': 'true'}] * 2)
        return [{'elapsed_seconds': 10, 'server_cpu_seconds': 5, 'client_cpu_seconds': 2,
                 'server_rss_bytes': 1024, 'client_rss_bytes': 2048}]

    def test_valid_capture_reports_application_and_cpu(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            result = runner.summarize_capture(path, 2, 10, self.capture(path), 0, 0)
            self.assertTrue(result['valid'])
            self.assertEqual(result['observer_items_per_second'], 10)
            self.assertEqual(result['processes']['server']['cpu_core_equivalents'], .5)

    def test_corruption_and_stalled_senders_fail(self):
        for corrupt, stalled in [(True, False), (False, True)]:
            with tempfile.TemporaryDirectory() as directory:
                path = pathlib.Path(directory)
                result = runner.summarize_capture(path, 2, 10, self.capture(path, corrupt, stalled), 0, 0)
                self.assertFalse(result['valid'])

    def test_delivery_gate_excludes_observer_and_detects_thinning(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            samples = self.capture(path)
            with (path / 'observer.csv').open('a', newline='') as file:
                csv.writer(file).writerows([['near_segment', '0'], ['observed_channel', 'packets'],
                                            ['52', '20'], ['peer_id', 'updates'], ['12', '100']])
            with (path / 'observer.sender.csv').open('w', newline='') as file:
                csv.writer(file).writerows([
                    ['remote_peer_id_start', 'remote_peer_id_end', 'socket_sent_full',
                     'socket_sent_delta', 'send_errors', 'connected_at_end'],
                    ['12', '12', '81', '44', '0', 'true'], ['3', '3', '110', '0', '0', 'true']])
            result = runner.summarize_capture(path, 2, 10, samples, 0, 0, 90, .98)
            self.assertEqual(result['observed_sender_items'], 125)
            self.assertEqual(result['observer_applied_ratio'], .8)
            self.assertEqual(result['failed_checks'], ['applied_ratio'])
            self.assertTrue(runner.summarize_capture(path, 2, 10, samples, 0, 0, 90, .8)['valid'])

    def test_delivery_gate_requires_stable_identifiable_senders(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            result = runner.summarize_capture(path, 2, 10, self.capture(path), 0, 0, 90, .98)
            self.assertIsNone(result['observer_applied_ratio'])
            self.assertEqual(result['failed_checks'], ['applied_ratio'])
        first = dict(remote_peer_id_start='1', remote_peer_id_end='1',
                     socket_sent_full='100', socket_sent_delta='0')
        for start, end in [('1', '1'), ('2', '3'), ('3', '3')]:
            second = dict(first, remote_peer_id_start=start, remote_peer_id_end=end)
            self.assertIsNone(runner.observed_senders([first, second], {'2'}, 2))

    def test_walk_checks_all_distances_and_still_detects_loss_and_staleness(self):
        for delivered, stale, failures in [(100, 0, []), (90, 0, ['per_peer_ratio']),
                                           (100, 1, ['zero_all_peer_stale_500ms'])]:
            with self.subTest(delivered=delivered, stale=stale), tempfile.TemporaryDirectory() as directory:
                path = pathlib.Path(directory)
                samples = self.capture(path)
                with (path / 'observer.csv').open('a', newline='') as file:
                    csv.writer(file).writerows([
                        ['motion_observed_peers', 2], ['all_peer_missing_expected_peers', 0],
                        ['all_peer_stale_500ms', stale], ['applied_full_items', 100 + delivered],
                        ['missing_expected_peers', 1], ['stale_peers_500ms', 1],
                        ['observed_channel', 'packets'], ['52', '20'],
                        ['all_peer_id', 'updates'], ['1', 100], ['3', delivered],
                        ['peer_id', 'updates'], ['1', 20]])
                with (path / 'observer.sender.csv').open('w', newline='') as file:
                    csv.writer(file).writerows([
                        ['remote_peer_id_start', 'remote_peer_id_end', 'socket_sent_full',
                         'socket_sent_delta', 'send_errors', 'connected_at_end'],
                        *[[peer, peer, 100, 0, 0, 'true'] for peer in (1, 2, 3)]])
                result = runner.summarize_capture(path, 3, 10, samples, 0, 0, 90, min_peer_ratio=.98)
                self.assertEqual(result['failed_checks'], failures)
                self.assertEqual(result['minimum_peer_ratio'], delivered / 100)
                self.assertEqual(result['observed_sender_items'], 200)

    def test_mixed_rates_and_weak_peer_without_channel_header(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            samples = self.capture(path)
            with (path / 'observer.csv').open('a', newline='') as file:
                csv.writer(file).writerows([
                    ['near_peers', '3'], ['applied_full_items', '507'],
                    ['peer_id', 'updates', 'p95_gap_ms'], ['1', '200', '60'],
                    ['2', '191', '65'], ['3', '116', '90']])
            with (path / 'observer.sender.csv').open('w', newline='') as file:
                writer = csv.writer(file)
                writer.writerow(['logical_client_index', 'remote_peer_id_start', 'remote_peer_id_end',
                                 'socket_sent_full', 'socket_sent_delta', 'send_errors', 'connected_at_end'])
                writer.writerows([[i, i, i, sent, 0, 0, 'true'] for i, sent in enumerate([110, 500, 200, 116])])
            (path / 'server-pairs.csv').write_text('observer_id\n0\n')
            (path / 'server-pairs.global.csv').write_text('elapsed_ms,pending_replacements\n0,284\n10000,284\n')
            result = runner.summarize_capture(path, 4, 10, samples, 0, 0, 90, .98, .96, 0, True)
            self.assertEqual(result['failed_checks'], ['per_peer_ratio'])
            self.assertEqual(result['minimum_peer_ratio'], 191 / 200)
            self.assertEqual(result['pending_replacements'], 0)
            self.assertEqual(result['observer_applied_ratio'], 507 / 816)
            self.assertEqual(result['eligible_ratio'], 507 / 516)
            (path / 'server-pairs.csv').write_text('observer_id\n2\n')
            (path / 'server-pairs.global.csv').write_text('elapsed_ms,pending_replacements\n0,284\n10000,285\n')
            result = runner.summarize_capture(path, 4, 10, samples, 0, 0, 90, .98, .95, 0, True)
            self.assertEqual(result['failed_checks'], ['diagnostic_observer', 'pending_replacements'])

    def test_partial_segments_and_sequence_anomalies_fail(self):
        for row in ('near_segment,1', 'near_segment_ms,9999', 'completed_observer_segment,peer_id,updates',
                    'sequence_resyncs,1', 'discontinuities,1', 'non_newer_sequences,1',
                    'sequence_ambiguities,1', 'sequence_order_unknown_gaps,1'):
            with self.subTest(row=row), tempfile.TemporaryDirectory() as directory:
                path = pathlib.Path(directory)
                samples = self.capture(path)
                with (path / 'observer.csv').open('a') as file:
                    file.write(row + '\n')
                self.assertFalse(runner.summarize_capture(path, 2, 10, samples, 0, 0)['valid'])

    def test_walk_profile_uses_server_defaults_and_its_own_cadence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            self.assertEqual(runner.server_fixture('unity', path), runner.FIXTURES / 'avatar-1500-server.xml')
            tree = ET.parse(runner.server_fixture('rust-walk', path))
            self.assertEqual(tree.findtext('BSRSMillisecondDefaultInterval'), '50')
            self.assertEqual(tree.findtext('BSRSIncreaseRate'), '0.005')
            self.assertEqual(tree.findtext('EnableComputeOffload'), 'false')
            samples = self.capture(path, sent=100)
            self.assertTrue(runner.summarize_capture(path, 2, 10, samples, 0, 0, 90)['valid'])
            self.assertFalse(runner.summarize_capture(path, 2, 10, samples, 0, 0)['valid'])
            samples = self.capture(path, sent=99)
            result = runner.summarize_capture(path, 2, 10, samples, 0, 0, 90)
            self.assertEqual(result['failed_checks'], ['sender_cadence'])

    def test_worker_overrides_only_change_the_local_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            for profile in ['unity', 'mixed', 'rust-walk']:
                fixture = runner.server_fixture(profile, path, 2, 65)
                self.assertEqual(fixture.parent, path)
                tree = ET.parse(fixture)
                self.assertEqual(tree.findtext('BSRMaxDegreeOfParallelism'), '2')
                self.assertEqual(tree.findtext('BSRSendPhaseBudgetPercent'), '65')
                self.assertEqual(tree.findtext('BSRSMillisecondDefaultInterval'), '20' if profile == 'unity' else '50')

    def test_invalid_delivery_gates_fail_before_startup(self):
        for flag, value in [('--min-applied-ratio', '1.01'), ('--min-peer-ratio', '-0.1'),
                            ('--min-peer-ratio', 'nan'), ('--max-pending-replacements', '-1'),
                            ('--send-workers', '-1'), ('--send-budget-percent', '10')]:
            with self.subTest(flag=flag, value=value), patch('sys.stderr', new_callable=io.StringIO) as err, \
                    patch('sys.argv', ['run-avatar-workload.py', '--output', 'unused', flag, value]):
                with self.assertRaises(SystemExit):
                    runner.main()
                self.assertIn(flag[2:], err.getvalue().split('error:')[-1])


if __name__ == '__main__':
    unittest.main()
