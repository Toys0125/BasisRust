"""Regression coverage for Linux optimization suite workload gates."""

import contextlib
import io
import json
import subprocess
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from harness import windows_summary
from harness.optimization import runner
from harness.optimization.runner import summarize_workload


def make_capture(path, valid):
    """Write a tiny complete capture that exercises the real workload gates."""
    (path / 'workload.json').write_text(json.dumps({
        'server_ip': '127.0.0.1', 'server_kind': 'rust', 'clients': 1,
        'client_exit_code': 0, 'server_exit_code': 0,
    }))
    observer = {
        'window_started': 'true' if valid else 'false', 'window_ms': '60000',
        'near_peers': '0', 'applied_full_items': '100', 'applied_delta_items': '0',
        'gap_p50_ms': '10', 'gap_p95_ms': '20',
        'missing_expected_peers': '0', 'stale_peers_500ms': '0', 'decode_errors': '0',
        'unapplied_deltas': '0', 'malformed_items': '0', 'non_newer_sequences': '0',
        'discontinuities': '0', 'sequence_ambiguities': '0', 'sequence_resyncs': '0',
        'sequence_order_unknown_gaps': '0',
    }
    (path / 'observer.csv').write_text(''.join(f'{key},{value}\n' for key, value in observer.items()))
    with (path / 'process-metrics.csv').open('w') as stream:
        stream.write('unix_seconds,server_cpu_seconds,server_kernel_cpu_seconds,server_user_cpu_seconds,client_cpu_seconds,client_kernel_cpu_seconds,client_user_cpu_seconds,server_working_set_bytes,server_commit_charge_bytes,client_working_set_bytes,client_commit_charge_bytes,players_online,active_states\n')
        for index in range(31):
            elapsed = index * 2
            stream.write(f'{elapsed},{elapsed},{elapsed/2},{elapsed/2},{elapsed/2},{elapsed/4},{elapsed/4},1048576,2097152,1048576,2097152,1,1\n')
    health = []
    for seconds in (0, 60):
        health.append({'unix_seconds': seconds, 'extended': {
            'rawUdp': {'bytesOut': seconds * 1000, 'packetsOut': seconds * 10, 'wouldBlock': 0},
            'avatarSync': {'inboundUpdates': seconds * 10,
                           'outboundLogicalAvatarSends': seconds * 20,
                           'receiverSlices': 1},
            'reliable': {'retransmits': 0}, 'appMessages': {'protocolErrors': 0},
        }})
    (path / 'health.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in health))
    (path / 'server.log').write_text('')
    (path / 'observer.sender.csv').write_text(
        'connected_at_end,socket_sent_full,socket_sent_delta,send_errors\ntrue,3000,0,0\n')


class ProfileWorkloadGateTests(unittest.TestCase):
    def test_invalid_profile_workload_is_summarized_and_fails_suite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            capture, output = root / 'capture', root / 'output'
            capture.mkdir()
            output.mkdir()
            make_capture(capture, valid=False)
            failures = []

            summarize_workload(capture, output, failures, profile=True)

            self.assertEqual(failures, ['profile-validation'])
            result = json.loads((output / 'avatar-1500.summary.json').read_text())
            self.assertFalse(result['valid'])
            self.assertFalse(result['checks']['window_started'])

    def test_valid_profile_workload_passes_real_summary_gates(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            capture, output = root / 'capture', root / 'output'
            capture.mkdir()
            output.mkdir()
            make_capture(capture, valid=True)
            failures = []

            summarize_workload(capture, output, failures, profile=True)

            self.assertEqual(failures, [])
            result = json.loads((output / 'avatar-1500.summary.json').read_text())
            self.assertTrue(result['valid'], result['checks'])

    def test_truncated_or_reset_windows_cannot_be_ranked(self):
        with tempfile.TemporaryDirectory() as temporary:
            capture = Path(temporary)
            make_capture(capture, valid=True)
            workload = json.loads((capture / 'workload.json').read_text())
            workload['measurement_complete'] = False
            (capture / 'workload.json').write_text(json.dumps(workload))
            result = windows_summary.summarize(capture)
            self.assertFalse(result['valid'])
            self.assertFalse(result['checks']['measurement_complete'])
            for mutation, message in [('missing', 'Incomplete'), ('zero', 'positive'), ('reset', 'reset')]:
                make_capture(capture, valid=True)
                health = capture / 'health.jsonl'
                rows = [json.loads(row) for row in health.read_text().splitlines()]
                if mutation == 'missing':
                    rows.pop()
                elif mutation == 'zero':
                    rows[1]['unix_seconds'] = rows[0]['unix_seconds']
                else:
                    rows[0]['extended']['rawUdp']['bytesOut'] = 1_000_000
                health.write_text(''.join(json.dumps(row) + '\n' for row in rows))
                with self.subTest(mutation=mutation), self.assertRaisesRegex(ValueError, message):
                    windows_summary.summarize(capture)

    def test_missing_profile_workload_fails_suite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            capture, output = root / 'capture', root / 'output'
            capture.mkdir()
            output.mkdir()
            failures = []

            summarize_workload(capture, output, failures, profile=True)

            self.assertEqual(failures, ['profile-missing-workload'])
            self.assertFalse((output / 'avatar-1500.summary.json').exists())

    def test_malformed_workload_becomes_validation_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            capture, output = root / 'capture', root / 'output'
            capture.mkdir()
            output.mkdir()
            (capture / 'workload.json').write_text('{broken')
            failures = []

            summarize_workload(capture, output, failures, profile=True)

            self.assertEqual(failures, ['profile-validation'])
            self.assertTrue((output / 'avatar-1500-validation-error.txt').is_file())
            self.assertFalse((output / 'avatar-1500.summary.json').exists())


class RunnerTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
        stack.enter_context(patch.object(runner, 'interruptible', contextlib.nullcontext))
        self.owner = stack.enter_context(patch.object(runner, 'ProcessTree')).return_value.__enter__.return_value
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.output = self.root / 'results'
        for name in (*runner.MICRO_BINARIES, 'server', 'client'):
            (self.root / name).write_text(name)
        self.args = ['--binaries', str(self.root), '--client', str(self.root / 'client'),
                     '--output', str(self.output)]

    def load(self, name):
        return json.loads((self.output / name).read_text(encoding='utf-8'))

    def test_micro_uses_twelve_commands_and_records_timeout_after_cleanup(self):
        child = Mock(returncode=0)
        child.wait.side_effect = [subprocess.TimeoutExpired('perf', 600)] + [0] * 11
        self.owner.start.return_value = child
        self.assertEqual(runner.main(['micro', *self.args]), 1)
        self.assertEqual(self.owner.start.call_count, 12)
        self.owner.stop.assert_called_once_with(child, timeout=30)
        self.assertEqual(self.load('suite-status.json')['failed_commands'], ['registry-1-1'])
        self.assertTrue(self.load('registry-1-1.status.json')['timed_out'])
        self.assertEqual(self.load('registry-1-1.command.json')[:2], ['perf', 'stat'])
        self.assertEqual(set(self.load('manifest.json')['binaries']), set(runner.MICRO_BINARIES))

    def test_live_and_stress_require_matched_voice_options(self):
        (self.root / 'a.opus').write_bytes(b'fixture')
        args = [*self.args, '--audio', str(self.root)]
        for suite, count in [('live', 4), ('stress', 1)]:
            self.output = self.root / suite
            args[args.index('--output') + 1] = str(self.output)
            with patch.object(runner.Suite, 'run') as run, patch.object(runner, 'summarize_workload', return_value=True):
                self.assertEqual(runner.main([suite, *args]), 0)
            commands = {call.args[0]: call.args[1] for call in run.call_args_list}
            workload = [cmd for name, cmd in commands.items() if not name.endswith('-voice-validation')]
            self.assertEqual(len(workload), count)
            for name, command in commands.items():
                self.assertEqual(command[0], sys.executable)
                if name.startswith('voice-') and not name.endswith('-voice-validation'):
                    self.assertIn('--no-client-shared-receive', command)
                    self.assertIn('--client-voice-all-clients', command)
                    self.assertIn(name + '-voice-validation', commands)
            self.assertIn('a.opus', self.load('manifest.json')['audio_sha256'])

    def test_profile_detects_early_workload_exit_without_starting_perf(self):
        self.owner.start.return_value.poll.return_value = 2
        self.assertEqual(runner.main(['profile', *self.args]), 1)
        self.assertEqual(self.owner.start.call_count, 1)
        self.owner.stop.assert_called_once()
        failures = self.load('suite-status.json')['failed_commands']
        self.assertIn('profile-workload', failures)
        self.assertIn('profile-missing-workload', failures)
        self.assertIn('did not start measurement', (self.output / 'profile-error.txt').read_text())

    def test_bad_inputs_and_existing_outputs_are_untouched(self):
        with self.assertRaises(SystemExit):
            runner.main(['stress', *self.args])
        self.assertFalse(self.output.exists())
        self.output.mkdir()
        with self.assertRaises(SystemExit):
            runner.main(['live', *self.args])
        self.assertEqual(list(self.output.iterdir()), [])
        self.owner.start.assert_not_called()


if __name__ == '__main__':
    unittest.main()
