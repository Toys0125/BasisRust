"""Exercise the complete comparison CLI against tiny, frozen synthetic captures."""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from harness.io import write_json
from harness.optimization import compare, profiles, runner, trials, validation


def micro_capture(path):
    path.mkdir()
    write_json(path / "manifest.json", {"binaries": dict.fromkeys(runner.MICRO_BINARIES, "bin"),
                                        "client_sha256": "client"})
    registry = dict(processed_operations=32768, client_pending_at_end=0, protocol_errors_delta=0,
                    client_ack_errors=0, operations_per_second=500, batch_completion_p95_ms=1,
                    config="/fixture/config.xml")
    reliable = dict(delivered=512, unique_received=512, messages=512, ordering_or_payload_errors=0,
                    duplicates=0, receiver_completion_ms=100, first_transmission_to_delivery_p95_ms=10)
    logs = {
        "ordered_admission_microbench": "\n".join(
            f"case={case} sample={index} ns_per_reservation=15"
            for case in ("one_peer", "sixty_four_peers") for index in range(5)),
        "peer_snapshot_microbench": "\n".join(
            json.dumps({"active_peers": count, "strategies": [
                dict(name=strategy, elapsed_ns=[10] * 6, passes_per_sample=2)
                for strategy in ("scan", "clone", "reuse")]}) for count in (0, 100, 1000)),
        "bench_word_channel_read_against_bit_loop_reference": "word=1500µs bit_loop=2ms",
        "profile_receive_framing": "\n".join(
            f"scenario={case} {mode}: 24 ns/tick"
            for case in ("tick", "bundle") for mode in ("merged", "compact")),
        "profile_750_clients_framing_cpu": "merged: 20 ms total\ncompact: 10 ms total",
        "profile_gpu_distance_consumption": "\n".join(
            f"phase={phase} round={index} mode={mode} pairs=3998000 elapsed_us=2500"
            for phase in (0, 0.8, 2, 4) for index in range(8) for mode in range(3)),
    }
    for name, _ in runner.micro_commands(path):
        write_json(path / f"{name}.status.json", {"exit_code": 0, "timed_out": False})
        (path / f"{name}.perf.csv").write_text("# comment\n15;;cycles\n<not supported>;;task-clock\n")
        default = registry if name.startswith("registry-") else reliable
        (path / f"{name}.log").write_text(logs.get(name, "RESULT " + json.dumps(default)), encoding="utf-8")


def live_capture(path, variant):
    path.mkdir()
    write_json(path / "manifest.json", {"binaries": {"server": variant}, "client_sha256": "client",
                                        "audio_sha256": {"clip.opus": "same"}})
    for case, clients, speakers in (("avatar-1000", 1000, 0), ("avatar-1500", 1500, 0),
                                    ("voice-10pct", 250, 10), ("voice-100pct", 100, 100)):
        directory = path / case
        directory.mkdir()
        meta = dict(clients=clients, tokio_workers=4, server_rayon_threads_override=16, server_kind="rust",
                    server_avatar_diagnostics=False, warmup_seconds=20, measurement_window_seconds=60,
                    server_port=64142, health_port=64353, server_ip="127.0.0.1", movement_interval_ms=20,
                    jitter_percent=0, unity_frame_accumulator_fps=60, layout="dense", pose="fixed",
                    voice=bool(speakers), p2p=False, server_profiling=False,
                    client_shared_receive_disabled=bool(speakers), voice_audio_folder="/local/audio" if speakers else None,
                    voice_speaker_percent=speakers, voice_frame_duration_ms=20 if speakers else None,
                    voice_reencode=False if speakers else None, expected_observer_peers=clients - 1,
                    client_binary_sha256="client", server_binary_sha256=variant, server_config_fixture_sha256="fixture",
                    client_config_fixture_sha256="client-config", server_config_local_copy_sha256="fixture")
        metrics = dict(gap_p95_ms=20 if variant == "baseline" else 15, observer_items_per_second=120,
                       server_cpu_cores=1, combined_cpu_cores=2, client_cpu_cores=1)
        write_json(path / f"{case}.summary.json", dict(valid=False, checks={"zero_retransmits": False},
                                                       metadata=meta, metrics=metrics, minimum_sender_sends=3000))
        write_json(path / f"{case}.status.json", {"exit_code": 0})
        if speakers:
            write_json(path / f"{case}-voice-validation.status.json", {"exit_code": 0})
            write_json(directory / "validated-summary.json",
                       dict(valid=True, capacity_pass=True, checks={}, capacity_checks={}, metrics={}))
        write_retransmits(directory, [1, 1])


def write_retransmits(directory, counts):
    (directory / "health.jsonl").write_text("".join(
        json.dumps({"extended": {"reliable": {"retransmits": n}}}) + "\n" for n in counts))


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.micro = self.root / "baseline-micro-a"
        self.live = self.root / "baseline-live-a"

    def test_end_to_end_json_without_plotting_or_external_commands(self):
        for variant in ("baseline", "candidate"):
            micro_capture(self.root / f"{variant}-micro-a")
            live_capture(self.root / f"{variant}-live-a", variant)
        output = self.root / "reports" / "summary"
        with redirect_stdout(io.StringIO()), patch.object(compare, "plots") as plots, \
                patch.object(trials, "counter_metrics", wraps=trials.counter_metrics) as counters:
            compare.main([str(self.root), "--output", str(output), "--tags", "a", "--no-plots"])
            plots.assert_not_called()
            self.assertEqual(counters.call_count, 24)
        result = json.loads(output.with_suffix(".json").read_text())
        self.assertTrue(result["live_all_eligible"])
        self.assertEqual(len(result["micro_aggregate"]), 37)
        self.assertEqual(len(result["live_aggregate"]), 4)
        self.assertEqual(result["live_aggregate"]["avatar-1500"]["gap_p95_ms"]["change_percent"], -25)
        self.assertEqual(result["micro_aggregate"]["channel/word"]["completion_ms"]["candidate"], 1.5)
        self.assertEqual(result["micro_command_counters"]["baseline"][0]["registry-1-1"], {"cycles": 15})
        self.assertEqual(result["profiles"], {})
        record = result["live_runs"]["baseline"][0]["voice-10pct"]
        self.assertFalse(record["strict_valid"])
        self.assertTrue(record["eligible"])
        self.assertEqual(record["inputs"]["voice_audio_folder"], "audio")

    def test_partial_or_invalid_micro_results_fail_even_with_assertions_disabled(self):
        micro_capture(self.micro)
        name = self.micro / "registry-1-1.log"
        original = name.read_text()
        name.write_text(original.replace("32768", "32767"))
        with self.assertRaisesRegex(ValueError, "registry workload"):
            trials.read_micro(self.micro)
        name.write_text(original)
        gpu = self.micro / "profile_gpu_distance_consumption.log"
        gpu.write_text("\n".join(gpu.read_text().splitlines()[1:]))
        with self.assertRaisesRegex(ValueError, "truncated log"):
            trials.read_micro(self.micro)

    def test_retransmits_during_window_and_counter_resets(self):
        live_capture(self.live, "baseline")
        write_retransmits(self.live / "avatar-1500", [1, 2])
        records = trials.read_live(self.live)
        self.assertFalse(records["avatar-1500"]["eligible"])
        with self.assertRaisesRegex(ValueError, "ineligible live trials"):
            validation.validate_live_eligibility({"baseline": [records]})
        write_retransmits(self.live / "avatar-1500", [1, 0, 1])
        with self.assertRaisesRegex(ValueError, "reset retransmission"):
            trials.read_live(self.live)

    def test_changed_voice_corpus_and_client_identity_are_rejected(self):
        live_capture(self.live, "baseline")
        candidate = self.root / "candidate-live-a"
        live_capture(candidate, "candidate")
        manifests = {variant: json.loads((self.root / f"{variant}-live-a" / "manifest.json").read_text())
                     for variant in ("baseline", "candidate")}
        live = {"baseline": [trials.read_live(self.live)], "candidate": [trials.read_live(candidate)]}
        live["candidate"][0]["avatar-1500"]["inputs"]["client_binary_sha256"] = "changed"
        with self.assertRaisesRegex(ValueError, "client binary"):
            validation.validate_trial_inputs(live, manifests, "baseline", "candidate")
        write_json(candidate / "manifest.json", {"audio_sha256": {"clip.opus": "changed"}})
        with self.assertRaisesRegex(ValueError, "voice corpus"):
            validation.validate_live_audio(self.root, "baseline", "candidate", ["a"], manifests)

    def test_preexported_profile_weights_samples_and_rejects_loss(self):
        path = self.root / "server.data"
        path.with_suffix(".leaf-samples.txt").write_text("1.1: 30 ff one\n2.2: 10 ee two\n")
        report = path.with_suffix(".report.txt")
        report.write_text("# Total Lost Samples: 0\n")
        with patch.object(profiles.subprocess, "run") as run:
            result = profiles.profile_samples(path)
            run.assert_not_called()
        self.assertEqual(result["shares"], {"one": 75, "two": 25})
        report.write_text("# Total Lost Samples: 3\n")
        with self.assertRaisesRegex(ValueError, "lost 3"):
            profiles.profile_samples(path)

    def test_aggregation_refuses_mismatched_and_ineligible_trials(self):
        case = {"metrics": {"milliseconds": 1}}
        for other in ({"other": case}, {"case": dict(case, eligible=False)}):
            with self.assertRaises(ValueError):
                trials.aggregate({"a": [{"case": case}], "b": [other]}, "a", "b")


if __name__ == "__main__":
    unittest.main()
