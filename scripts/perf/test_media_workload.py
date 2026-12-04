"""Pure helper tests for run-media-workload.py."""

import importlib.util
import pathlib
import sys
import tempfile
import unittest

PERF = pathlib.Path(__file__).resolve().parent
if str(PERF) not in sys.path:
    sys.path.insert(0, str(PERF))
SPEC = importlib.util.spec_from_file_location("media_workload", PERF / "run-media-workload.py")
media = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(media)


class MediaWorkloadTests(unittest.TestCase):
    def test_matrix_accepts_small_preflight_and_full_fanout_includes_other_sharers(self):
        media.validate_matrix(4, [1, 2], ["clip", "live"])
        self.assertEqual(media.expected_pairs(4, 1), 3)
        self.assertEqual(media.expected_pairs(4, 2), 6)
        self.assertEqual(media.expected_pairs(500, 250), 124750)

    def test_matrix_rejects_invalid_share_counts_and_modes(self):
        for shares, modes in (([0], ["clip"]), ([5], ["clip"]), ([1, 1], ["live"]), ([1], ["audio"])):
            with self.subTest(shares=shares, modes=modes), self.assertRaises(ValueError):
                media.validate_matrix(4, shares, modes)

    def test_effective_config_disables_generic_upload_cap_and_applies_media_limits(self):
        overrides = media.config_overrides(4300, 10670, 250)
        self.assertEqual(overrides["MaxUploadBytesPerSecondPerPlayer"], "0")
        self.assertEqual(overrides["ScreenShareMaxConcurrent"], "250")
        self.assertEqual(overrides["ScreenShareEgressMegabitsPerSecond"], "0")
        self.assertEqual(overrides["VideoClipCacheMaxMegabytes"], "1024")
        self.assertEqual(overrides["VideoClipCacheServeMegabytesPerSecond"], "0")

    def test_write_config_adds_overrides_without_mutating_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = pathlib.Path(directory) / "fixture.xml"
            destination = pathlib.Path(directory) / "config.xml"
            original = b"<Configuration><SetPort>1</SetPort></Configuration>"
            fixture.write_bytes(original)
            media.write_effective_config(fixture, destination, {"SetPort": "4300", "ScreenShareMaxConcurrent": "250"})
            contents = destination.read_text()
            self.assertIn("<SetPort>4300</SetPort>", contents)
            self.assertIn("<ScreenShareMaxConcurrent>250</ScreenShareMaxConcurrent>", contents)
            self.assertEqual(fixture.read_bytes(), original)

    def test_mode_deadlines_keep_clip_timeout_and_live_window_plus_drain(self):
        self.assertEqual(media.run_deadline_seconds("clip", 60, 180), 180)
        self.assertEqual(media.run_deadline_seconds("live", 60, 180), 70)
        with self.assertRaises(ValueError):
            media.run_deadline_seconds("unknown", 60, 180)

    def test_setup_and_capacity_failures_are_distinguished(self):
        self.assertEqual(media.classify_failure(False, None, "readiness timeout"), "setup")
        self.assertEqual(media.classify_failure(True, {"event": "final", "valid": False}, None), "capacity")
        self.assertEqual(media.classify_failure(True, None, "run timeout"), "run")

    def test_summary_requires_all_pairs_and_zero_error_counters(self):
        final = {
            "event": "final", "valid": True, "mode": "live", "connected": 4, "expected_pairs": 6,
            "completed_pairs": 6, "send_errors": 0, "integrity_errors": 0,
            "malformed": 0, "duplicates": 0, "refusals": 0,
            "received_chunks": 100, "unique_chunks": 100, "complete_frames": 6,
            "source_frames": 10, "congestion": 0,
            "latency_ms": {"p50": 10, "p95": 20, "p99": 25, "max": 30},
        }
        result = media.summarize_client(final, "live", 2, 4, 0, 0, None)
        self.assertTrue(result["valid"])
        self.assertEqual(result["expected_pairs"], 6)
        final["completed_pairs"] = 5
        result = media.summarize_client(final, "live", 2, 4, 0, 0, None)
        self.assertFalse(result["valid"])
        self.assertIn("all_pairs_complete", result["failed_checks"])


if __name__ == "__main__":
    unittest.main()
