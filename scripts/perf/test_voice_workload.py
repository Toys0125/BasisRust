"""Regression checks for the receive population used by the voice suite."""
import pathlib
import sys
import unittest

from harness import voice as RUNNER
from harness import client as AVATAR


class ReceivePopulationTests(unittest.TestCase):
    def command(self, platform, speakers):
        return RUNNER.workload_command(
            pathlib.Path("binaries"), pathlib.Path("capture"), pathlib.Path("audio"),
            "measurement", 1000, speakers, 45, 120, platform)

    def test_linux_suite_disables_both_voice_dropping_receive_paths(self):
        for speakers in (0, 10, 100):
            with self.subTest(speakers=speakers):
                command = self.command("posix", speakers)
                self.assertEqual(command[0], sys.executable)
                self.assertEqual(command[command.index("--voice-speaker-percent") + 1], str(speakers))
                self.assertIn("--client-voice-all-clients", command)
                self.assertIn("--no-client-shared-receive", command)
                self.assertEqual(command[command.index("--client") + 1], str(pathlib.Path("binaries") / "client"))

    def test_windows_uses_same_population_without_linux_fallback(self):
        for speakers in (0, 10, 100):
            with self.subTest(speakers=speakers):
                command = self.command("nt", speakers)
                self.assertEqual(command[0], sys.executable)
                self.assertEqual(command[command.index("--voice-speaker-percent") + 1], str(speakers))
                self.assertIn("--client-voice-all-clients", command)
                self.assertNotIn("--no-client-shared-receive", command)
                self.assertEqual(command[command.index("--client") + 1], str(pathlib.Path("binaries") / "client.exe"))
                self.assertEqual("--voice-audio-folder" in command, speakers > 0)

    def test_standalone_linux_voice_forces_unfiltered_receive_over_inherited_settings(self):
        env = {"BASIS_CLIENT_SHARED_RECEIVE": "1", "BASIS_CLIENT_LOAD_SINK_FILTER": "1"}
        env.update(AVATAR.client_receive_overrides(True, False, False, "posix"))
        self.assertEqual(env["BASIS_CLIENT_SHARED_RECEIVE"], "0")
        self.assertEqual(env["BASIS_CLIENT_LOAD_SINK_FILTER"], "0")

    def test_avatar_only_keeps_explicit_receive_options(self):
        self.assertEqual(AVATAR.client_receive_overrides(False, False, False, "posix"), {})
        self.assertEqual(AVATAR.client_receive_overrides(False, True, True, "posix"), {
            "BASIS_CLIENT_SHARED_RECEIVE": "0", "BASIS_CLIENT_LOAD_SINK_FILTER": "0"})


if __name__ == "__main__":
    unittest.main()
