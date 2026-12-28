"""Simulate build, run and plot entry points with temporary evidence only."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import plot_week_sync
import run_week_sync as week


class WeekSyncTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
        self.output = self.root / "capture"
        self.audio = self.root / "audio"
        self.audio.mkdir()
        (self.audio / "a.opus").write_bytes(b"fake-opus")
        (self.audio / "b.OGG").write_bytes(b"fake-ogg")
        (self.audio / "note.txt").write_text("not audio")
        self.binary = self.root / "fixture"
        self.binary.write_bytes(b"not an executable")
        self.flags = ["--output", str(self.output), "--audio", str(self.audio), "--hours", "1", "--peak", "4"]

    def manifest(self):
        return json.loads((self.output / "manifest.json").read_text(encoding="utf-8"))

    def test_sources_follow_git_including_spaces_and_new_modules(self):
        names = ["BasisRustServer/a new module.rs", "BasisRustServer/Cargo.toml", "scripts/sim/code.py"]
        result = subprocess.CompletedProcess([], 0, stdout=b"\0".join(map(os.fsencode, names)) + b"\0")
        with patch.object(week.subprocess, "run", return_value=result) as run:
            self.assertEqual(week.source_files(), [week.ROOT / name for name in names])
        self.assertEqual(run.call_args.args[0][:4], ["git", "ls-files", "-z", "--"])
        self.assertEqual(run.call_args.kwargs["cwd"], week.ROOT)
        self.assertTrue(run.call_args.kwargs["check"])

    def test_missing_sources_and_invalid_inputs_do_not_create_output(self):
        with patch.object(week.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout=b"")):
            with self.assertRaisesRegex(ValueError, "no tracked"):
                week.source_files()
            for extra in ([], ["--peak", "2"], ["--binary", str(self.root / "missing")]):
                with self.assertRaises(SystemExit):
                    week.main([*self.flags, *extra])
        self.assertFalse(self.output.exists())

    def fake_command(self, command, **kwargs):
        if command[:2] == ["git", "rev-parse"]:
            return subprocess.CompletedProcess(command, 0, stdout="head\n", stderr="")
        if command[0] == "cargo":
            self.assertIn("--locked", command)
            self.assertEqual(kwargs["env"]["CARGO_PROFILE_RELEASE_DEBUG"], "1")
            artifact = {"reason": "compiler-artifact", "target": {"name": "basis_server_core"},
                        "profile": {"test": True}, "executable": str(self.binary)}
            return subprocess.CompletedProcess(command, 0, stdout="noise\n" + json.dumps(artifact), stderr="")
        if "--list" in command:
            return subprocess.CompletedProcess(command, 0, stdout=f"{week.TEST_NAME}: test\n", stderr="")
        self.assertEqual(command[1:4], ["--exact", week.TEST_NAME, "--ignored"])
        self.assertEqual(Path(command[0]).read_bytes(), self.binary.read_bytes())
        self.assertEqual(self.manifest()["run"]["status"], "running")
        env = kwargs["env"]
        self.assertEqual(env["BASIS_WEEK_OPUS_FILE"], str(self.audio.resolve()))
        self.assertEqual(env["BASIS_WEEK_PEAK_PLAYERS"], "4")
        result = dict(valid=True, requested_peak=4, logical_hours=1, logical_seconds=3600,
                      observed_peak=3, audio_files=["a.opus", "b.OGG"], protocol_errors=0)
        Path(env["BASIS_WEEK_OUTPUT"]).write_text(json.dumps(result))
        return subprocess.CompletedProcess(command, 0)

    def run_mock(self, extra=(), command=None):
        tracked = week.ROOT / "scripts/sim/run-week-sync.py"
        with patch.object(week, "source_files", return_value=[tracked]), \
                patch.object(week.subprocess, "run", side_effect=command or self.fake_command):
            return week.main([*self.flags, *extra])

    def test_supplied_binary_skips_build_and_protects_completed_evidence(self):
        self.assertEqual(self.run_mock(["--binary", str(self.binary)]), 0)
        manifest = self.manifest()
        self.assertTrue(manifest["build"]["build_skipped"])
        self.assertEqual(manifest["build"]["binary_sha256"], week.sha256(self.binary))
        self.assertEqual(manifest["run"]["status"], "finished")
        self.assertTrue(manifest["result_validation"]["valid"])
        self.assertEqual(len(manifest["audio"]), 2)
        self.assertEqual(manifest["git_head"], "head")
        with self.assertRaises(SystemExit):
            self.run_mock()
        self.assertEqual(self.manifest(), manifest)

    def test_build_path_and_unambiguous_test_selection(self):
        self.assertEqual(self.run_mock(), 0)
        self.assertEqual(self.manifest()["build"]["artifact"], str(self.binary))
        self.assertEqual(self.manifest()["build"]["exit_code"], 0)
        self.assertTrue((self.output / "build.jsonl").is_file())

    def test_frozen_legacy_binary_uses_the_original_filter(self):
        listing = subprocess.CompletedProcess([], 0, stdout=f"{week.LEGACY_TEST_NAME}: test\n")
        with patch.object(week.subprocess, "run", return_value=listing):
            self.assertEqual(week.simulation_test(self.binary), week.LEGACY_TEST_NAME)

    def test_incompatible_binary_is_rejected_before_the_run(self):
        def incompatible(command, **kwargs):
            if "--list" in command:
                return subprocess.CompletedProcess(command, 0, stdout="a_different_test: test\n")
            self.assertNotIn("--exact", command)
            return self.fake_command(command, **kwargs)
        self.assertEqual(self.run_mock(command=incompatible), 2)
        self.assertIn("no supported week simulation test", self.manifest()["result_validation"]["error"])

    def test_interruption_records_the_failed_run(self):
        def interrupt(command, **kwargs):
            if "--exact" in command:
                raise KeyboardInterrupt
            return self.fake_command(command, **kwargs)
        self.assertEqual(self.run_mock(command=interrupt), 130)
        self.assertEqual(self.manifest()["run"]["status"], "interrupted")
        self.assertFalse(self.manifest()["result_validation"]["valid"])

    def test_zero_exit_with_incomplete_results_is_rejected(self):
        def incomplete(command, **kwargs):
            if "--exact" in command:
                (self.output / "result.json").write_text('{"valid": true}')
                return subprocess.CompletedProcess(command, 0)
            return self.fake_command(command, **kwargs)
        self.assertEqual(self.run_mock(command=incomplete), 2)
        self.assertFalse(self.manifest()["result_validation"]["valid"])

    def test_plot_help_and_bad_data_need_no_plotting_dependencies(self):
        with self.assertRaisesRegex(ValueError, "logical hour"):
            plot_week_sync.plot({"hourly": [{"hour": 3}, {"hour": 3}]}, self.output)
        for name in ("run-week-sync.py", "plot-week-sync.py"):
            result = subprocess.run([sys.executable, "-B", "-S", str(Path(__file__).resolve().with_name(name)),
                                     "--help"], cwd=self.root, capture_output=True, text=True,
                                    env=dict(os.environ, PATH="", PYTHONPATH=""), timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("usage:", result.stdout)
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
