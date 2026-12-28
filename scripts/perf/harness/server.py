"""Shared server launch and readiness helpers for script-data benchmarks."""

from __future__ import annotations

import http.client
import json
import os
import pathlib
import re
import shutil
import socket
import time
import urllib.request
import xml.etree.ElementTree as ET

from .io import sha256
from .process import require_running

HEALTH_ERRORS = (OSError, http.client.HTTPException, ValueError)
OBSERVER_FILE = "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE"
OBSERVER_ID = "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID"

TRANSPORT_FIELDS = (
    "UseNativeSockets", "NatPunchEnabled", "PingInterval", "DisconnectTimeout",
    "SimulatePacketLoss", "SimulateLatency", "SimulationPacketLossChance",
    "SimulationMinLatency", "SimulationMaxLatency", "ReconnectDelay",
    "MaxConnectAttempts", "ReuseAddresss", "DontRoute", "Ipv6Enabled",
    "MtuOverride", "MtuDiscovery", "DisconnectOnUnreachable", "AllowPeerAddressChange",
)


def prepare_server(kind, binary, base_dir, fixture, port, health_port):
    """Prepare an isolated Rust or C# server and return (command, config, metadata)."""
    kind = str(kind).lower()
    binary = pathlib.Path(binary).resolve()
    base_dir = pathlib.Path(base_dir).resolve()
    fixture = pathlib.Path(fixture).resolve()
    if kind not in ("rust", "csharp"):
        raise ValueError("kind must be 'rust' or 'csharp'")
    if not binary.is_file() or not fixture.is_file():
        raise FileNotFoundError(binary if not binary.is_file() else fixture)

    metadata = {"kind": kind, "binary": str(binary), "binary_sha256": sha256(binary)}
    if kind == "rust":
        config = base_dir / "config" / "config.xml"
        config.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(fixture, config)
        command = [str(binary), "--base-dir", str(base_dir), "--port", str(port),
                   "--no-console", "--health-host", "127.0.0.1", "--health-port", str(health_port)]
        metadata["config_sha256"] = sha256(config)
        return command, config, metadata

    # The C# console resolves config/config.xml beside its apphost. Start
    # with an isolated tree, never overwriting or removing a published config.
    if binary.parent == base_dir or binary.parent in base_dir.parents:
        raise ValueError("C# run directory must be outside the published runtime")
    if base_dir.exists() and any(base_dir.iterdir()):
        raise ValueError("C# run directory must be empty")
    shutil.copytree(binary.parent, base_dir, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("config", "logs"))
    config = base_dir / "config" / "config.xml"
    config.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(fixture, config)
    tree = ET.parse(config)
    root = tree.getroot()
    restriction = root.find("BasisUserRestrictionMode")
    if restriction is not None and restriction.text == "None":
        restriction.text = "Normal"
    for name, value in (("SetPort", str(port)), ("HealthCheckHost", "127.0.0.1"),
                        ("HealthCheckPort", str(health_port))):
        node = root.find(name)
        if node is None:
            node = ET.SubElement(root, name)
        node.text = value
    tree.write(config, encoding="utf-8", xml_declaration=True)

    # Current C# builds load LiteNetLib options from a sidecar. Translate only
    # fields present in the shared fixture; the schema owns the remaining defaults.
    transport = ET.Element("LNLTransportConfig")
    for name in TRANSPORT_FIELDS:
        node = root.find(name)
        if node is not None:
            output_name = "IPv6Enabled" if name == "Ipv6Enabled" else name
            ET.SubElement(transport, output_name).text = node.text
    transport_path = config.parent / "transports" / "litenetlib.xml"
    transport_path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(transport).write(transport_path, encoding="utf-8", xml_declaration=True)

    launch = base_dir / binary.name
    runtime_hashes = {}
    for name in ("BasisNetworkConsole.dll", "BasisNetworkConsole.deps.json",
                 "BasisNetworkConsole.runtimeconfig.json", "BasisNetworkServer.dll",
                 "BasisNetworkCore.dll"):
        path = base_dir / name
        if path.is_file():
            runtime_hashes[name] = sha256(path)
    metadata.update({"config_sha256": sha256(config), "transport_config": str(transport_path),
                     "transport_config_sha256": sha256(transport_path),
                     "runtimeconfig": str(base_dir / (binary.stem + ".runtimeconfig.json")),
                     "runtime_file_sha256": runtime_hashes})
    return [str(launch)], config, metadata


def ready(status, kind):
    """Return whether the server health response says the listener is ready."""
    if kind == "csharp":
        return status.get("ready") is True and status.get("listening") is True and "visitors" in status
    return status.get("status") == "healthy"


def server_population(status, kind, server_log='', client_log=''):
    """Keep transport visitors, authenticated joins and avatar state distinct."""
    if kind == 'csharp':
        visitors = status.get('visitors')
        joins = {int(n) for n in re.findall(r'client (\d+) connected as remote peer', client_log)}
        return {'players_online': visitors if type(visitors) is int else -1,
                'active_states': None, 'authenticated_client_indices': sorted(joins)}
    counts = re.findall(r'active_states=(\d+)', server_log)
    players = status.get('players_online')
    return {'players_online': players if type(players) is int else -1,
            'active_states': int(counts[-1]) if counts else -1}


def population_matches(counts, kind, clients):
    if kind == 'csharp':
        return (counts['players_online'] == clients
                and counts['authenticated_client_indices'] == list(range(clients)))
    return counts['players_online'] == counts['active_states'] == clients


def population(status, kind, client_log_text=""):
    """Conservative count for scenes, which do not require active avatar states."""
    counts = server_population(status, kind, client_log=client_log_text)
    players = max(0, counts["players_online"])
    if kind == "csharp":
        return min(players, len(counts["authenticated_client_indices"]))
    return players


def avatar_population(status, kind, output):
    if kind == "csharp":
        return server_population(status, kind, client_log=(output / "client.log").read_text(errors="replace"))
    return server_population(status, kind, server_log=(output / "server.log").read_text(errors="replace"))


def select_port(kind, port):
    """Reject occupied UDP (dual stack) or loopback health TCP ports."""
    if not 0 <= port <= 65535:
        raise ValueError("Ports must be 0..65535")
    if os.name == 'nt' and port:
        # Windows wildcard binds can exclude an existing specific interface.
        # Check the actual loopback destinations as well as the wildcard.
        if kind == socket.SOCK_STREAM:
            with socket.socket(socket.AF_INET, kind) as live:
                live.settimeout(.5)
                if live.connect_ex(('127.0.0.1', port)) == 0:
                    raise OSError('Health port already has a live listener')
        else:
            for family, host in ((socket.AF_INET, '127.0.0.1'), (socket.AF_INET6, '::1')):
                with socket.socket(family, kind) as exact:
                    exact.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                    exact.bind((host, port))
    family = socket.AF_INET6 if kind == socket.SOCK_DGRAM else socket.AF_INET
    with socket.socket(family, kind) as probe:
        if family == socket.AF_INET6:
            probe.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        if os.name != 'nt' and kind == socket.SOCK_STREAM:
            # Allow this sweep's closed TCP connections in TIME_WAIT, while
            # still rejecting any live listener (no SO_REUSEPORT).
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if os.name == 'nt':
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        probe.bind(('::' if family == socket.AF_INET6 else '127.0.0.1', port))
        return probe.getsockname()[1]


def health(port, capture=None, *, timeout=2):
    # Ignore HTTP proxy environment variables for this local-only experiment.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(f'http://127.0.0.1:{port}/health', timeout=timeout) as response:
        status = json.loads(response.read())
    if not isinstance(status, dict):
        raise ValueError("Expected a JSON object from /health")
    if capture is not None:
        with capture.open("a", encoding="utf-8") as stream:
            print(json.dumps(dict(status, unix_seconds=time.time())), file=stream)
    return status


def wait_for_server(server, kind, port, timeout, *, require_empty=False):
    deadline = time.monotonic() + timeout
    while True:
        require_running(server)
        try:
            status = health(port)
        except HEALTH_ERRORS:
            status = {}
        if ready(status, kind):
            require_running(server)
            if require_empty and server_population(status, kind)["players_online"] != 0:
                raise RuntimeError("Health is not an empty fresh server")
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("Server health readiness timed out")
        time.sleep(.2)


def wait_for_avatars(server, client, kind, port, clients, output, timeout):
    deadline = time.monotonic() + timeout
    while True:
        require_running(server, client)
        try:
            status = health(port)
        except HEALTH_ERRORS:
            status = {}
        counts = avatar_population(status, kind, output)
        if population_matches(counts, kind, clients):
            require_running(server, client)
            return status
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Clients not ready: population={counts}, requested={clients}")
        time.sleep(.5)


def avatar_diagnostics(server_env, client_env, output, window, *, enabled=True, legacy_fallback=False):
    """Tie the server to the client's election, including elections after the marker.

    Work on copies so successive runs cannot inherit a prior capture's paths.
    With diagnostics disabled or a C# server, never use an ambient observer ID.
    """
    def clean(env):
        return {key: value for key, value in env.items()
                if not key.upper().startswith("BASIS_AVATAR_DIAGNOSTIC_")}

    server_env, client_env = clean(server_env), clean(client_env)
    if enabled:
        client_env[OBSERVER_FILE] = server_env[OBSERVER_FILE] = str(output / "observer.id")
        if legacy_fallback:
            # Revision comparisons can include a server that requires a numeric
            # ID to emit global counters. File-aware servers prefer the election.
            server_env[OBSERVER_ID] = "0"
        server_env.update(BASIS_AVATAR_DIAGNOSTIC_START_FILE=str(output / "observe-start.marker"),
                          BASIS_AVATAR_DIAGNOSTIC_CSV=str(output / "server-pairs.csv"),
                          BASIS_AVATAR_DIAGNOSTIC_WINDOW_SECS=str(window))
    return server_env, client_env
