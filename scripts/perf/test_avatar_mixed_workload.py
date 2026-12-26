"""Mixed workload options must remain matched from CLI through capture commands."""
import argparse
from pathlib import Path
import subprocess
import sys
import unittest

from harness.client import avatar_motion_options
from harness.settings import ExperimentOptions, parser as settings_parser
from harness.workload import (MIXED_DEFAULTS, WORKLOAD_FIELDS, add_mixed_options,
                              mixed_client_options, validate_mixed_options, workload_metadata)
from harness.analysis import mixed_command_provenance, moving_avatar_metrics, stale_peer_qualification


class MixedWorkloadTests(unittest.TestCase):
    def parse(self, flags=()):
        parser = argparse.ArgumentParser()
        add_mixed_options(parser)
        return parser.parse_args(flags)

    def test_defaults_disable_extra_traffic_and_leave_client_options_empty(self):
        args = self.parse()
        self.assertEqual(vars(args), MIXED_DEFAULTS)
        self.assertEqual(mixed_client_options(args, Path('/run'), Path('/run/observe-start.marker')), [])
        validate_mixed_options(args)

    def test_bounds_reject_invalid_payloads_cadence_and_disabled_reliable_scene(self):
        for flags in (['--additional-avatar-bytes', '-1'], ['--additional-avatar-bytes', '256'],
                      ['--scene-data-bytes', '-1'], ['--scene-data-bytes', '23'],
                      ['--scene-data-bytes', '1025'], ['--scene-data-interval-ms', '0'],
                      ['--scene-data-reliable']):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                validate_mixed_options(self.parse(flags))
        for size in (24, 128, 1024):
            validate_mixed_options(self.parse(['--scene-data-bytes', str(size), '--additional-avatar-bytes', '255']))

    def test_forwarding_retains_all_options_and_frozen_metadata(self):
        args = self.parse(['--additional-avatar-bytes', '128', '--scene-data-bytes', '128',
                           '--scene-data-interval-ms', '50', '--scene-data-reliable'])
        self.assertEqual(vars(ExperimentOptions()), vars(settings_parser().parse_args([])))
        args = ExperimentOptions(**vars(args))
        self.assertTrue(args.scene_data_reliable)
        for field in WORKLOAD_FIELDS:
            setattr(args, field, 1)
        workload = workload_metadata(args)
        self.assertEqual({k: workload[k] for k in MIXED_DEFAULTS}, {k: getattr(args, k) for k in MIXED_DEFAULTS})
        path = Path('/capture/run')
        marker = path / 'observe-start.marker'
        command = ['client', '--observe-avatar-start-file', str(marker), *mixed_client_options(args, path, marker)]
        self.assertTrue(mixed_command_provenance(command, workload, path))
        for flag, value in (('--additional-avatar-bytes', '0'), ('--scene-data-bytes', '24'),
                            ('--scene-data-interval-ms', '100'), ('--scene-start-file', '/other-marker'),
                            ('--observe-scene-csv', '/other-csv')):
            changed = list(command)
            changed[changed.index(flag) + 1] = value
            with self.subTest(flag=flag):
                self.assertFalse(mixed_command_provenance(changed, workload, path))
        self.assertFalse(mixed_command_provenance([v for v in command if v != '--scene-data-reliable'], workload, path))
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            mixed_command_provenance([*command, '--scene-data-bytes', '128'], workload, path)

    def test_motion_policy_provenance_attests_world_movement_and_timing(self):
        path = Path('/run')
        for mode in ('fixed', 'random-walk'):
            command = ['client', *avatar_motion_options(mode)]
            workload = {'avatar_motion': mode}
            self.assertTrue(mixed_command_provenance(command, workload, path))
            self.assertFalse(mixed_command_provenance(command + ['--no-movement'], workload, path))
        for flag in ('--no-spread', '--unity-avatar-policy', '--fixed-spawn-positions', '--sync-batching'):
            self.assertFalse(mixed_command_provenance(command + [flag], workload, path))
        command[command.index('--movement-jitter-percent') + 1] = '0'
        self.assertFalse(mixed_command_provenance(command, workload, path))

    def test_stale_qualification_uses_radius_only_for_fixed_motion(self):
        obs = {'stale_peers_500ms': '5'}
        self.assertEqual(stale_peer_qualification(obs, True), {})
        self.assertEqual(stale_peer_qualification(obs, False), {'zero_stale_peers_500ms': False})
        self.assertEqual(stale_peer_qualification({'stale_peers_500ms': '0'}, False),
                         {'zero_stale_peers_500ms': True})

    def test_moving_percentiles_include_far_peers_and_validate_nonempty_windows(self):
        obs = {'gap_p50_ms': '20', 'gap_p95_ms': '30', 'all_peer_gap_p50_ms': '50',
               'all_peer_gap_p95_ms': '70', 'all_peer_applied_gaps': '12', 'motion_observed_peers': '2',
               'peers_moved_at_least_one_meter': '2', 'all_peer_stale_500ms': '0',
               'stale_peers_500ms': '1', 'near_stale_peers_500ms': '1',
               'all_peer_missing_expected_peers': '0', 'all_peer_max_end_age_ms': '10.5',
               'all_peer_min_observed_span_ms': '980.5'}
        for band, count, gaps in [('0_5', 1, 5), ('5_10', 0, 0), ('10_20', 0, 0),
                                  ('20_40', 0, 0), ('over_40', 1, 7)]:
            obs[f'distance_{band}_peers'] = str(count)
            obs[f'distance_{band}_gaps'] = str(gaps)
            if gaps:
                obs[f'distance_{band}_p95_ms'] = '30' if band == '0_5' else '70'
        metrics, checks = moving_avatar_metrics(obs, 2, 1)
        self.assertTrue(all(checks.values()))
        self.assertEqual((metrics['gap_p95_ms'], metrics['near_gap_p95_ms']), (70, 30))
        self.assertEqual(metrics['distance_over_40_gaps'], 7)
        self.assertEqual(metrics['near_stale_peers_500ms'], 1)
        self.assertTrue(checks['zero_all_peer_stale_500ms'])
        self.assertNotIn('distance_5_10_p95_ms', metrics)
        for field, value, gate in [('all_peer_stale_500ms', '1', 'zero_all_peer_stale_500ms'),
                                   ('all_peer_min_observed_span_ms', '0', 'measured_motion_gaps'),
                                   ('peers_moved_at_least_one_meter', '1', 'all_peers_observed_moving')]:
            self.assertFalse(moving_avatar_metrics({**obs, field: value}, 2, 1)[1][gate])
        self.assertFalse(moving_avatar_metrics({**obs, 'all_peer_missing_expected_peers': '1'}, 3, 1)[1]['all_peer_coverage'])
        with self.assertRaisesRegex(ValueError, 'Inconsistent'):
            moving_avatar_metrics({**obs, 'all_peer_applied_gaps': '0'}, 2, 1)

    def test_old_manifest_without_mixed_fields_is_compatible(self):
        self.assertTrue(mixed_command_provenance(['client'], {}, Path('/run')))

    def test_settings_and_revision_entry_points_advertise_the_same_options(self):
        for script in ('tune-avatar-settings.py', 'compare-avatar-revisions.py'):
            output = subprocess.check_output([sys.executable, '-B', str(Path(__file__).with_name(script)), '--help'], text=True)
            with self.subTest(script=script):
                for key in MIXED_DEFAULTS:
                    self.assertIn('--' + key.replace('_', '-'), output)


if __name__ == '__main__':
    unittest.main()
