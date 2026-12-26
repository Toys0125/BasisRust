"""Exercise complete and interrupted cohorts without starting a server."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import server_pgo
from harness import cohort, revisions, settings
from harness.io import sha256


class ExperimentTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.output = self.root / "capture"
        self.stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        self.stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
        self.stack.enter_context(patch.object(cohort, "select_port", return_value=1234))
        self.stack.enter_context(patch.object(settings, "command_metadata", return_value={}))
        self.stack.enter_context(patch.object(settings.platform, "platform", return_value="test"))
        self.stack.enter_context(patch.object(settings, "experiment_lock", contextlib.nullcontext))
        self.stack.enter_context(patch.object(settings, "interruptible", contextlib.nullcontext))
        for name in ("baseline", "candidate", "client"):
            (self.root / name).write_text("BASIS_AVATAR_FLUSH_LANES " + name)
        self.runs = []
        self.workload = self.stack.enter_context(patch.object(cohort, "run_workload", side_effect=self.launch))
        self.analysis = self.stack.enter_context(patch.object(cohort, "summarize", side_effect=self.summary))

    def recorded(self, name):
        return json.loads((self.output / name).read_text(encoding="utf-8"))

    def launch(self, args, directory, server_env, client_env, *, legacy_fallback):
        manifest = self.recorded("experiment.json")
        entry = manifest["runs"][-1]
        self.assertEqual(legacy_fallback, manifest["comparison_kind"] == "revisions")
        self.assertEqual(entry["name"], directory.name)
        self.assertEqual(entry["server_settings"], cohort.relevant_env(server_env))
        self.assertEqual(entry["client_settings"], cohort.relevant_env(client_env))
        self.assertEqual(args.server.parent, self.output / "frozen")
        self.assertEqual(args.client.parent, self.output / "frozen")
        self.runs.append((args.server.name, server_env["BASIS_AVATAR_FLUSH_LANES"]))
        directory.mkdir()

    def summary(self, directory, experiment, entry):
        self.assertEqual(Path(experiment["frozen"]["server"]["path"]).name, self.runs[-1][0])
        # Identical offers mean the ranking must be inconclusive.
        metrics = dict.fromkeys(("gap_p50_ms", "gap_p95_ms", "server_transmit_mbps",
                                 "server_transmit_capacity_percent", "built_logical_avatar_work_per_second",
                                 "server_cpu_cores", "client_cpu_cores", "observer_applied_items_per_second",
                                 "sender_socket_items_per_second", "inbound_updates_per_second"), 1)
        return dict(entry, valid=True, checks={"good": True}, metrics=metrics,
                    started_unix_seconds=len(self.runs), finished_unix_seconds=len(self.runs) + 0.5)

    def settings_run(self):
        return settings.main(["--output", str(self.output), "--server", str(self.root / "baseline"),
                              "--client", str(self.root / "client"), "--mode", "quick"])

    def test_settings_counterbalance_and_provenance(self):
        self.assertEqual(self.settings_run(), 0)
        self.assertEqual(self.runs, [("server", lane) for lane in ("0", "6", "6", "0")])
        manifest = self.recorded("experiment.json")
        self.assertIn("harness/cohort.py", manifest["tool_sha256"])
        self.assertTrue(manifest["invocation"][1].endswith("tune-avatar-settings.py"))
        summary = self.recorded("summary.json")
        self.assertEqual(summary["ranking"]["status"], "inconclusive")
        self.assertEqual(len(summary["runs"]), 4)
        self.assertTrue((self.output / "report.md").is_file())

    def test_revision_order_and_cpu_affinity_restoration(self):
        build = self.root / "build.json"
        build.write_text(json.dumps({"binary_sha256": {
            k: sha256(self.root / k) for k in ("baseline", "candidate", "client")}}))
        set_affinity = Mock()
        with patch.object(revisions.platform, "system", return_value="Linux"), \
                patch.object(revisions.os, "sched_getaffinity", return_value={0, 1, 2}, create=True), \
                patch.object(revisions.os, "sched_setaffinity", set_affinity, create=True), \
                patch.object(revisions, "cpu_list", side_effect=lambda value: [int(value)]), \
                patch.object(settings, "cpu_list"), patch.object(settings.shutil, "which", return_value="taskset"), \
                patch.object(revisions, "interruptible", contextlib.nullcontext):
            status = revisions.main(["--output", str(self.output), "--baseline", str(self.root / "baseline"),
                                     "--candidate", str(self.root / "candidate"), "--client", str(self.root / "client"),
                                     "--server-cpus", "1", "--client-cpus", "2", "--build-manifest", str(build),
                                     "--blocks", "1", "--scene-data-bytes", "128", "--scene-data-reliable"])
        self.assertEqual(status, 0)
        self.assertEqual(self.runs, [(variant, "0") for variant in ("baseline", "candidate", "candidate", "baseline")])
        self.assertTrue(self.recorded("summary.json")["comparison"]["complete_and_valid"])
        self.assertTrue(self.recorded("experiment.json")["workload"]["scene_data_reliable"])
        set_affinity.assert_called_with(0, {0, 1, 2})

    def test_pgo_passes_typed_options_without_reparsing_command_line(self):
        pipeline = object.__new__(server_pgo.Pipeline)
        pipeline.settings = settings
        pipeline.verify_source = Mock()
        pipeline.save = Mock()
        pipeline.manifest = {"attempts": [{}]}
        pipeline.profiles = self.root / "profiles"
        pipeline.options = SimpleNamespace(server_cpus=None, client_cpus=None, warmup_seconds=3,
                                           window_seconds=10, evaluation_rounds=2, avatar_motion="random-walk")

        def artifact(name):
            return {"path": str(self.root / name), "sha256": sha256(self.root / name)}

        pipeline.client = artifact("client")
        binaries = {key: artifact(key) for key in ("baseline", "candidate")}
        result = {"valid": True, "checks": dict.fromkeys(server_pgo.INTEGRITY_CHECKS, True)}
        with patch.object(server_pgo, "select_port", return_value=1234), \
                patch.object(server_pgo, "run_workload") as launch, \
                patch.object(server_pgo, "summarize_pgo", return_value=result), \
                patch.object(settings, "parser", side_effect=AssertionError("Unexpected CLI parsing")):
            self.assertEqual(len(pipeline.cohort(self.output, 2, binaries)), 4)
        self.assertEqual(launch.call_count, 4)
        workload = self.recorded("experiment.json")["workload"]
        self.assertEqual(workload["additional_avatar_bytes"], 128)
        self.assertEqual(workload["scene_data_bytes"], 128)
        self.assertEqual(workload["scene_data_interval_ms"], 200)
        self.assertEqual(workload["avatar_motion"], "random-walk")
        self.assertEqual(workload["window_seconds"], 10)

    def test_interruption_keeps_the_pending_run_and_reports_failure(self):
        self.workload.side_effect = KeyboardInterrupt()
        self.assertEqual(self.settings_run(), 130)
        self.assertIn("KeyboardInterrupt", self.recorded("experiment.json")["error"])
        failed, = self.recorded("summary.json")["runs"]
        self.assertFalse(failed["valid"])
        self.assertEqual(failed["name"], "01-lanes-0-round-1")
        self.analysis.assert_not_called()

    def test_changed_input_prevents_second_launch(self):
        def replace_frozen(*args, **kwargs):
            self.launch(*args, **kwargs)
            (self.output / "frozen" / "client").write_text("changed")
        self.workload.side_effect = replace_frozen
        self.assertEqual(self.settings_run(), 1)
        self.assertEqual(len(self.runs), 1)
        summary = self.recorded("summary.json")
        self.assertTrue(summary["runs"][0]["valid"])
        self.assertIn("Frozen artifact changed", summary["runs"][1]["error"])

    def test_failed_gates_still_write_the_full_validated_summary(self):
        def invalid(*args):
            return dict(self.summary(*args), valid=False, checks={"delivery": False})
        self.analysis.side_effect = invalid
        self.assertEqual(self.settings_run(), 1)
        failed, = self.recorded("summary.json")["runs"]
        self.assertEqual(self.recorded(failed["name"] + "/validated-summary.json"), failed)
        self.assertIn("delivery", self.recorded("experiment.json")["error"])


if __name__ == "__main__":
    unittest.main()
