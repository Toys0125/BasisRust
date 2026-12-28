"""All native gates consume a single snapshot of the selected run."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from harness import analysis
from server_pgo_analysis import COUNTERS, IMAGE_FIELDS, UPLOAD_COUNTERS, summarize_pgo


def sample(time):
    scene = dict.fromkeys(COUNTERS, 0)
    scene.update(peerQueueLimit=1024, pendingRecipientMessages=0, peakPeerPendingMessages=1,
                 admittedRecipientMessages=100 * time)
    upload = dict.fromkeys(UPLOAD_COUNTERS, 0)
    upload.update(bytesPerSecondPerPlayer=131072, burstSeconds=2,
                  acceptedMessages=10 * time, acceptedBytes=512 * time)
    return {'monotonic_seconds': time, 'health': {'extended': {
        'images': dict.fromkeys(IMAGE_FIELDS, 0), 'sceneBatch': scene, 'uploadBudget': upload}}}


class FinalIntegrity(unittest.TestCase):
    def run_case(self, variant, images='zero', exit_code=0, base_valid=True):
        experiment = {'frozen': {'baseline': {'sha256': 'old'}, 'candidate': {'sha256': 'new'}},
                      'workload': {'clients': 2}}
        entry = {'variant': variant, 'server_settings': {'BASIS_SCENE_PEER_QUEUE_LIMIT': '1024',
                                                         'MaxUploadBytesPerSecondPerPlayer': '131072'}}
        samples = [sample(i) for i in range(3)]
        middle = samples[1]['health']['extended']
        if images == 'missing':
            del middle['images']
        elif images == 'dropped':
            middle['images']['egressDroppedMessages'] = 1
        elif images == 'invalid':
            middle['images']['egressDroppedMessages'] = False
        meta = {'completed': True, 'error': None, 'server_exit_code': exit_code,
                'window_start_monotonic': 0.5, 'window_end_monotonic': 1.5}
        base = {'checks': {'original_gate': base_valid}, 'metrics': {}, 'valid': base_valid}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'run.json').write_text(json.dumps(meta))
            (path / 'samples.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in samples))
            with patch('server_pgo_analysis.summarize_capture', return_value=base) as inner, \
                    patch.object(analysis, 'read_jsonl', wraps=analysis.read_jsonl) as load:
                result = summarize_pgo(path, experiment, entry)
                load.assert_called_once_with(path / 'samples.jsonl')
                capture, chosen, _ = inner.call_args.args
                self.assertEqual(capture.samples, samples)
                self.assertEqual(chosen['frozen']['server'], experiment['frozen'][variant])
                self.assertNotIn('server', experiment['frozen'])
                return result

    def test_correct_binary_and_single_window_for_each_variant(self):
        for variant in ('candidate', 'baseline'):
            result = self.run_case(variant)
            self.assertTrue(result['valid'])
            self.assertTrue(result['image_observations']['available'])
            self.assertEqual(result['scene_admission_window_deltas']['admittedRecipientMessages'], 100)
            self.assertEqual(result['upload_window_deltas']['acceptedBytes'], 512)
            self.assertEqual(result['metrics']['upload_accepted_bytes_per_client_per_second'], 256)

    def test_original_gates_are_retained(self):
        result = self.run_case('baseline', base_valid=False)
        self.assertFalse(result['valid'])
        self.assertFalse(result['original_valid'])
        self.assertEqual(result['original_checks'], {'original_gate': False})

    def test_native_image_telemetry_required_for_both_variants(self):
        for variant in ('candidate', 'baseline'):
            with self.assertRaises(KeyError):
                self.run_case(variant, 'missing')
            with self.assertRaisesRegex(ValueError, 'Invalid image'):
                self.run_case(variant, 'invalid')
            self.assertFalse(self.run_case(variant, 'dropped')['valid'])

    def test_forced_server_shutdown_cannot_qualify(self):
        for code in (3221225786, -2, 1, None, False):
            self.assertFalse(self.run_case('candidate', exit_code=code)['valid'])


if __name__ == '__main__':
    unittest.main()
