"""Focused checks for shared script benchmark server launch helpers."""

import argparse
import json
import pathlib
import tempfile
import unittest
from unittest.mock import Mock, patch
import xml.etree.ElementTree as ET

from harness import server as script_server
from harness.workload import mixed_client_options
from harness.server import population_matches, server_population


FIXTURE = pathlib.Path(__file__).resolve().parents[2] / "docs/performance/fixtures/avatar-1500-server.xml"


class ReadinessTests(unittest.TestCase):
    def test_csharp_requires_exact_visitors_and_authenticated_client_indices(self):
        log = '\n'.join(['client 0 connected as remote peer 5',
                         'client 1 connected as remote peer 6',
                         'client 1 connected as remote peer 6'])
        counts = server_population({'visitors': 2}, 'csharp', client_log=log)
        self.assertIsNone(counts['active_states'])
        self.assertTrue(population_matches(counts, 'csharp', 2))
        for visitors, altered in ((3, log), (2, log.replace('client 0', 'client 2')), (True, log)):
            self.assertFalse(population_matches(server_population({'visitors': visitors}, 'csharp', client_log=altered), 'csharp', 2))
        self.assertFalse(population_matches(server_population({'visitors': 2}, 'csharp'), 'csharp', 2))

    def test_rust_still_requires_avatar_state_count(self):
        counts = server_population({'players_online': 2}, 'rust', 'active_states=1\nactive_states=2')
        self.assertTrue(population_matches(counts, 'rust', 2))
        self.assertFalse(population_matches(server_population({'players_online': 2}, 'rust'), 'rust', 2))

    def test_mixed_flags_preserve_workload_and_shared_marker(self):
        args = argparse.Namespace(additional_avatar_bytes=128, scene_data_bytes=128,
                                  scene_data_interval_ms=50, scene_data_reliable=False)
        path = pathlib.Path('/capture')
        flags = mixed_client_options(args, path, path / 'observe-start.marker')
        self.assertEqual(flags, ['--additional-avatar-bytes', '128', '--scene-data-bytes', '128',
            '--scene-data-interval-ms', '50', '--observe-scene-csv', str(path / 'scene.csv'),
            '--scene-start-file', str(path / 'observe-start.marker')])


class SharedHarnessTests(unittest.TestCase):
    def test_health_bypasses_proxies_and_only_appends_valid_objects(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(
            script_server.urllib.request, "build_opener"
        ) as build:
            capture = pathlib.Path(temp) / "health.jsonl"
            response = build.return_value.open.return_value.__enter__.return_value
            response.read.side_effect = [b'{"status":"healthy"}', b'[]', b'not json']
            self.assertEqual(script_server.health(1234, capture), {"status": "healthy"})
            self.assertEqual(build.call_args.args[0].proxies, {})
            build.return_value.open.assert_called_with("http://127.0.0.1:1234/health", timeout=2)
            for _ in range(2):
                with self.assertRaises(ValueError):
                    script_server.health(1234, capture)
            self.assertEqual(json.loads(capture.read_text())["status"], "healthy")

    def test_diagnostics_share_election_only_with_the_measured_rust_server(self):
        stale = {"BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID": "0",
                 script_server.OBSERVER_FILE: "previous-capture",
                 "BASIS_AVATAR_DIAGNOSTICS": "true"}
        output = pathlib.Path("new")
        server, client = script_server.avatar_diagnostics(stale, stale, output, 17)
        self.assertNotIn("BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID", server)
        self.assertEqual(server[script_server.OBSERVER_FILE], client[script_server.OBSERVER_FILE])
        self.assertEqual(server[script_server.OBSERVER_FILE], str(output / "observer.id"))
        self.assertEqual(server["BASIS_AVATAR_DIAGNOSTIC_START_FILE"], str(output / "observe-start.marker"))
        self.assertEqual(server["BASIS_AVATAR_DIAGNOSTIC_WINDOW_SECS"], "17")
        self.assertEqual(stale[script_server.OBSERVER_FILE], "previous-capture")
        for env in script_server.avatar_diagnostics(server, client, output, 17, enabled=False):
            self.assertEqual(env, {"BASIS_AVATAR_DIAGNOSTICS": "true"})

    def test_revision_fallback_keeps_file_election_and_only_sets_the_legacy_server_id(self):
        stale = {script_server.OBSERVER_ID: "99", script_server.OBSERVER_FILE: "previous"}
        output = pathlib.Path("run")
        server, client = script_server.avatar_diagnostics(stale, stale, output, 10, legacy_fallback=True)
        self.assertEqual(server[script_server.OBSERVER_ID], "0")
        self.assertNotIn(script_server.OBSERVER_ID, client)
        self.assertEqual(server[script_server.OBSERVER_FILE], str(output / "observer.id"))
        self.assertEqual(client[script_server.OBSERVER_FILE], server[script_server.OBSERVER_FILE])
        self.assertEqual(script_server.avatar_diagnostics(
            server, client, output, 10, enabled=False, legacy_fallback=True), ({}, {}))

    def test_readiness_detects_server_exit_even_if_health_replies(self):
        server, client = Mock(returncode=23), Mock()
        server.poll.side_effect = [None, 23]
        client.poll.return_value = None
        with tempfile.TemporaryDirectory() as temp, patch.object(
            script_server, "health", return_value={"players_online": 2}
        ):
            root = pathlib.Path(temp)
            (root / "server.log").write_text("active_states=2")
            with self.assertRaisesRegex(RuntimeError, "server exited unexpectedly: 23"):
                script_server.wait_for_avatars(server, client, "rust", 1234, 2, root, 15)

    def test_readiness_rejects_a_preexisting_population(self):
        server = Mock()
        server.poll.return_value = None
        with patch.object(script_server, "health", return_value={"players_online": 1, "status": "healthy"}):
            with self.assertRaisesRegex(RuntimeError, "empty fresh server"):
                script_server.wait_for_server(server, "rust", 1234, 1, require_empty=True)


class ScriptServerTests(unittest.TestCase):
    def test_rust_launch_uses_isolated_base_dir_and_ports(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            binary = root / "basis-server"
            binary.write_bytes(b"rust-binary")
            command, config, metadata = script_server.prepare_server(
                "rust", binary, root / "run", FIXTURE, 1234, 2345)
            self.assertEqual(command[command.index("--port") + 1], "1234")
            self.assertEqual(command[command.index("--health-port") + 1], "2345")
            self.assertTrue(config.is_file())
            self.assertEqual(metadata["kind"], "rust")

    def test_csharp_never_overwrites_an_existing_run_or_recurses_into_publish(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            publish = root / "publish"
            publish.mkdir()
            binary = publish / "app"
            binary.write_bytes(b"server")
            runtime = root / "run"
            runtime.mkdir()
            saved = runtime / "config"
            saved.write_bytes(b"already here")
            for target in (runtime, publish, publish / "nested"):
                with self.assertRaises(ValueError):
                    script_server.prepare_server("csharp", binary, target, FIXTURE, 1234, 2345)
            self.assertEqual(saved.read_bytes(), b"already here")

    def test_csharp_copies_runtime_translates_config_and_sidecar(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            publish = root / "publish"
            publish.mkdir()
            apphost = publish / "BasisNetworkConsole"
            apphost.write_bytes(b"apphost")
            (publish / "BasisNetworkConsole.dll").write_bytes(b"assembly")
            (publish / "BasisNetworkConsole.runtimeconfig.json").write_text("{}")
            (publish / "BasisNetworkConsole.deps.json").write_text("{}")
            (publish / "BasisNetworkServer.dll").write_bytes(b"server assembly")
            (publish / "BasisNetworkCore.dll").write_bytes(b"core assembly")
            (publish / "config").mkdir()
            (publish / "config" / "permissions.xml").write_text("stale permissions")
            (publish / "logs").mkdir()
            (publish / "logs" / "old.log").write_text("prior run")
            (publish / "defaultlibrary").mkdir()
            (publish / "defaultlibrary" / "published.dat").write_text("published resource")
            (publish / "initialresources").mkdir()
            (publish / "initialresources" / "published.dat").write_text("published resource")
            runtime = root / "run"
            command, config, metadata = script_server.prepare_server(
                "csharp", apphost, runtime, FIXTURE, 1234, 2345)
            self.assertEqual(command, [str(runtime / apphost.name)])
            self.assertEqual((runtime / "BasisNetworkConsole.dll").read_bytes(), b"assembly")
            self.assertFalse((runtime / "config" / "permissions.xml").exists())
            self.assertFalse((runtime / "logs" / "old.log").exists())
            self.assertTrue((runtime / "defaultlibrary" / "published.dat").is_file())
            self.assertTrue((runtime / "initialresources" / "published.dat").is_file())
            values = {node.tag: node.text for node in ET.parse(config).getroot()}
            self.assertEqual(values["SetPort"], "1234")
            self.assertEqual(values["HealthCheckPort"], "2345")
            self.assertEqual(values["HealthCheckHost"], "127.0.0.1")
            transport = ET.parse(metadata["transport_config"]).getroot()
            self.assertIsNotNone(transport.find("IPv6Enabled"))
            self.assertEqual(metadata["kind"], "csharp")
            self.assertEqual(set(metadata["runtime_file_sha256"]), {
                "BasisNetworkConsole.dll", "BasisNetworkConsole.deps.json",
                "BasisNetworkConsole.runtimeconfig.json", "BasisNetworkServer.dll",
                "BasisNetworkCore.dll"})

    def test_readiness_and_population_require_authenticated_join_logs_for_csharp(self):
        csharp = {"ready": True, "listening": True, "visitors": 3}
        rust = {"status": "healthy", "players_online": 3}
        self.assertTrue(script_server.ready(csharp, "csharp"))
        self.assertFalse(script_server.ready({"ready": True, "visitors": 3}, "csharp"))
        self.assertTrue(script_server.ready(rust, "rust"))
        log = "client 1 connected as remote peer\nclient 2 connected as remote peer\n"
        self.assertEqual(script_server.population(csharp, "csharp", log), 2)
        self.assertEqual(script_server.population(rust, "rust"), 3)


if __name__ == "__main__":
    unittest.main()
