"""Public CLI names and module imports must be safe on an ordinary Python installation."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

from harness.io import PERF

# Public entry points include commands documented in historical capture manifests.
COMMANDS = (
    "analyze-event-memory.py",
    "analyze-windows-native.py",
    "analyze-windows-voice.py",
    "compare-avatar-revisions.py",
    "compare-optimization-suite.py",
    "compare-windows-avatar-crossover.py",
    "export-windows-managed-cpu.py",
    "generate-image-fixture.py",
    "remote-avatar-client.py",
    "review-branches.py",
    "run-avatar-workload.py",
    "run-image-workload.py",
    "run-linux-optimization-suite.py",
    "run-persistence-benchmark.py",
    "run-scene-workload.py",
    "run-windows-avatar-crossover.py",
    "run-windows-avatar-workload.py",
    "run-windows-native-profile.py",
    "run-windows-voice-workload.py",
    "server_pgo.py",
    "stage_release.py",
    "summarize-persistence-benchmark.py",
    "summarize_windows_avatar.py",
    "tune-avatar-settings.py",
)


class EntryPointTests(unittest.TestCase):
    def isolated_python(self, code):
        with tempfile.TemporaryDirectory() as temporary:
            result = subprocess.run(
                [sys.executable, "-B", "-S", "-c", textwrap.dedent(code),
                 *(str(PERF / name) for name in COMMANDS)],
                cwd=temporary, text=True, capture_output=True, timeout=45,
                env=dict(os.environ, PATH="", PYTHONPATH=str(PERF), PYTHONUTF8="1"))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(list(Path(temporary).iterdir()), [])

    def test_importing_the_package_and_cli_shims_does_no_work(self):
        self.isolated_python("""
            from importlib import import_module
            import pkgutil
            import runpy
            import sys
            from unittest.mock import patch

            with patch("argparse.ArgumentParser.parse_args", side_effect=AssertionError("parsed arguments")), \\
                    patch("subprocess.Popen", side_effect=AssertionError("started a process")), \\
                    patch("pathlib.Path.mkdir", side_effect=AssertionError("created a directory")):
                import harness
                for info in pkgutil.walk_packages(harness.__path__, "harness."):
                    import_module(info.name)
                import_module("test_windows_avatar_tools")
                for filename in sys.argv[1:]:
                    runpy.run_path(filename, run_name="import_check")
        """)

    def test_help_without_tools_site_packages_or_repository_cwd(self):
        self.isolated_python("""
            import contextlib
            import io
            import runpy
            import sys

            for filename in sys.argv[1:]:
                sys.argv = [filename, "--help"]
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    try:
                        runpy.run_path(filename, run_name="__main__")
                    except SystemExit as exc:
                        if exc.code != 0:
                            raise AssertionError((filename, exc.code))
                if "usage:" not in output.getvalue().lower():
                    raise AssertionError(filename)
        """)


if __name__ == "__main__":
    unittest.main()
