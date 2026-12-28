"""Avatar benchmark gates require actual application and sustained senders."""
import csv
import io
import json
import pathlib
import tempfile
import unittest
import xml.etree.ElementTree as ET
from unittest.mock import Mock, patch

from harness import avatar as runner
from harness.capture import observed_senders
from harness.observer import observer_metrics, read_observer, sender_interval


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
            self.assertIsNone(observed_senders([first, second], {'2'}, 2))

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

    def test_recorded_interval_overrides_legacy_index_for_cadence_and_delivery(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory)
            samples = self.capture(output)
            with (output / "observer.csv").open("a") as stream:
                stream.write("peer_id,updates\n81,100\n")
            for interval, passed in [(90, True), (20, False)]:
                # Index 1 historically meant 20 ms. New captures describe
                # their actual cadence, even without a logical index.
                (output / "observer.sender.csv").write_text(
                    "logical_client_index,remote_peer_id_start,remote_peer_id_end,socket_sent_full,"
                    "socket_sent_delta,send_errors,connected_at_end,nominal_interval_ms\n"
                    "0,99,99,500,0,0,true,20\n"
                    f"1,81,81,100,0,0,true,{interval}\n")
                result = runner.summarize_capture(output, 2, 10, samples, 0, 0, 90, mixed=True)
                self.assertEqual(result["valid"], passed)
                self.assertEqual(result["by_interval_ms"], {interval: {"peers": 1, "applied": 100, "expected": 100}})
            self.assertEqual(sender_interval({"nominal_interval_ms": "77"}, 90, True), 77)
            self.assertEqual(sender_interval({"nominal_interval_ms": "25"}, 20, False), 25)

    def test_legacy_cadence_fallback_only_for_absent_column(self):
        for index, expected in [(0, 90), (1, 20), (22, 50), (23, 90)]:
            self.assertEqual(sender_interval({"logical_client_index": str(index)}, 90, True), expected)
        for value in ("0", "-1", "1.2", "nan", "", None):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "nominal_interval_ms"):
                sender_interval({"nominal_interval_ms": value, "logical_client_index": "1"}, 90, True)

    def test_all_observer_sections_and_bom_stay_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "observer.csv"
            path.write_text("metric,value\nnear_peers,1\nobserved_channel,packets\n52,50\n"
                            "all_peer_id,updates\n52,30\npeer_id,updates,p95_gap_ms\n52,10,60\n"
                            "completed_observer_segment,peer_id,updates\n1,52,7\n", encoding="utf-8-sig")
            data = read_observer(path)
            self.assertEqual(observer_metrics(path), {"near_peers": "1"})
            self.assertEqual(data.metrics, observer_metrics(path))
            self.assertEqual(data.channels, {"52": 50})
            self.assertEqual(data.all_updates, {"52": 30})
            self.assertEqual(data.near_updates, {"52": 10})
            self.assertTrue(data.completed_segment)
            path.write_text("metric,value\nnear_peers,1\npeer_id,updates\n52,1\n52,2\n")
            with self.assertRaisesRegex(ValueError, "Duplicate"):
                read_observer(path)

    def test_empty_zero_negative_and_nonfinite_durations_fail_with_context(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            for samples in ([], [{}], *([{"elapsed_seconds": value}] for value in (0, -1, float("nan"), float("inf")))):
                with self.subTest(samples=samples), self.assertRaisesRegex(ValueError, "samples|elapsed_seconds"):
                    runner.summarize_capture(path, 2, 10, samples, 0, 0)

    def test_mixed_fixture_is_distinct_and_rejects_missing_or_ambiguous_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            self.assertEqual(runner.server_fixture("mixed", path).name, "mixed-server.xml")
            self.assertEqual(runner.server_fixture("rust-walk", path).name, "walk-server.xml")
            with patch.object(runner, "FIXTURES", path):
                for xml in ("", "<BSRMaxDegreeOfParallelism/>" * 2):
                    fixture = path / "avatar-1500-server.xml"
                    source = f"<Configuration>{xml}</Configuration>"
                    fixture.write_text(source)
                    with self.assertRaisesRegex(ValueError, "BSRMaxDegreeOfParallelism"):
                        runner.server_fixture("unity", path, send_workers=2)
                    self.assertEqual(fixture.read_text(), source)

    def test_mocked_mixed_silent_control_keeps_optional_health_error_and_releases_tree(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            output = root / "capture"
            binary = root / "dummy"
            binary.write_bytes(b"unused fixture")
            args = ["--output", str(output), "--server", str(binary), "--client", str(binary),
                    "--clients", "2", "--profile", "mixed", "--warmup-seconds", "0",
                    "--window-seconds", "10", "--voice-speaker-percent", "0"]
            server, client = Mock(pid=1, returncode=0), Mock(pid=2, returncode=0)
            server.poll.return_value = client.poll.return_value = None

            def measure(*_):
                self.assertFalse((output / "observe-start.marker").exists())
                samples = self.capture(output)
                (output / "observer.sender.csv").write_text(
                    "nominal_interval_ms,socket_sent_full,socket_sent_delta,send_errors,connected_at_end\n"
                    "90,100,0,0,true\n20,500,0,0,true\n")
                return samples

            with patch.object(runner.ProcessTree, "start", side_effect=[server, client]) as start, \
                    patch.object(runner.ProcessTree, "close") as close, \
                    patch.object(runner.ProcessTree, "stop") as stop, \
                    patch.object(runner, "select_port", side_effect=[1234, 2345]), \
                    patch.object(runner, "wait_for_server"), patch.object(runner, "wait_for_avatars", return_value={}), \
                    patch.object(runner, "measure", side_effect=measure), patch.object(runner.time, "sleep"), \
                    patch.object(runner, "health", side_effect=TimeoutError("late response")), \
                    patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(runner.main(args), 0)
            self.assertEqual(start.call_count, 2)
            server_env, client_env = (call.kwargs["env"] for call in start.call_args_list)
            self.assertEqual(server_env["BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE"], str(output / "observer.id"))
            self.assertEqual(client_env["BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE"], str(output / "observer.id"))
            self.assertEqual(client_env["BASIS_CLIENT_SHARED_RECEIVE"], "0")
            self.assertEqual(client_env["BASIS_CLIENT_LOAD_SINK_FILTER"], "0")
            self.assertNotIn("BASIS_VOICE_DIAGNOSTIC_CSV", client_env)
            command = start.call_args_list[1].args[0]
            self.assertIn("--mixed-avatar-cadence", command)
            self.assertNotIn("--voice", command)
            client.stdin.write.assert_called_once_with(b"quit 100 0\n")
            stop.assert_called_once_with(server, timeout=30)
            close.assert_called_once()
            self.assertTrue((output / "samples.csv").is_file())
            self.assertTrue((output / "mixed-server.xml").is_file())
            summary = json.loads((output / "summary.json").read_text())
            self.assertTrue(summary["valid"])
            self.assertEqual(summary["final_health_error"], "TimeoutError: late response")
            self.assertEqual(json.loads((output / "workload.json").read_text())["voice_speaker_percent"], 0)

    def test_server_exit_during_measurement_stops_sampling(self):
        with tempfile.TemporaryDirectory() as directory:
            args = Mock(output=pathlib.Path(directory), window_seconds=10, health_port=2345)
            server, client = Mock(pid=1, returncode=23), Mock(pid=2)
            server.poll.side_effect = [None, None, 23]
            client.poll.return_value = None
            with patch.object(runner, "native_sampler"), patch.object(runner, "health") as health:
                with self.assertRaisesRegex(RuntimeError, "server exited unexpectedly: 23"):
                    runner.measure(args, server, client, None)
            health.assert_called_once()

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
