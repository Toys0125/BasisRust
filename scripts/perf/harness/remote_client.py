"""Run one Linux load-generator process over SSH and retain CPU/NIC counters."""
import argparse
import json
import shlex
import shutil
import os
from pathlib import Path, PurePosixPath
import platform
import subprocess
import sys
import threading
import time

from .client import avatar_client_command, avatar_motion_options
from .io import sha256, write_json
from .process import interruptible, linux_process_times
from .server import OBSERVER_FILE


def _publish_election(output, process):
    """Forward changes during warmup and the first election after the shared marker."""
    last = None
    while process.poll() is None:
        marked = (output / "observe-start.marker").exists()
        try:
            value = (output / "observer.id").read_text().strip()
        except FileNotFoundError:
            value = None
        if value != last:
            print(value or "-", flush=True)
            last = value
        if marked and value:
            return
        time.sleep(.05)


def _mirror_election(stream, output):
    # Only the helper writes stdout in relay mode. The load generator and
    # the SSH diagnostics share stderr, which the coordinator logs separately.
    destination = output / "observer.id"
    pending = output / "observer.id.tmp"
    with stream:
        for line in stream:
            peer = line.strip()
            if peer == b"-":
                destination.unlink(missing_ok=True)
            elif peer.isdigit() and len(peer) <= 5 and int(peer) <= 65535:
                pending.write_bytes(peer)
                pending.replace(destination)


class RemoteClient:
    """Run the helper from the requested matching revision on the Linux host."""

    def __init__(self, args):
        self.host = args.remote_ssh
        self.output = args.output
        self.root = PurePosixPath(args.remote_root)
        self.remote = PurePosixPath(args.remote_output)
        self.relay = not args.no_server_avatar_diagnostics
        self.reader = None

    def ssh(self, arguments):
        return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", self.host, shlex.join(arguments)]

    def command(self, args, client_env):
        client = avatar_client_command(self.root / "client-target/release/basis-rust-client",
                                       self.root / "docs/performance/fixtures/avatar-1500-client.xml",
                                       args, self.remote, avatar_motion_options("fixed"))
        overrides = [f"BASIS_CLIENT_TOKIO_WORKERS={args.workers}", "BASIS_AVATAR_DIAGNOSTICS=true"]
        for name in ("BASIS_CLIENT_SHARED_RECEIVE", "BASIS_CLIENT_LOAD_SINK_FILTER"):
            if name in client_env:
                overrides.append(f"{name}={client_env[name]}")
        return self.ssh(["env", *overrides, "python3", "-B", str(self.root / "scripts/perf/remote-avatar-client.py"),
                         "--output", str(self.remote), *(["--relay-observer"] if self.relay else []), "--", *client])

    def follow(self, client):
        if self.relay:
            self.reader = threading.Thread(target=_mirror_election, args=(client.stdout, self.output), daemon=True)
            self.reader.start()

    def mark(self):
        subprocess.run(self.ssh(["touch", "--", str(self.remote / "observe-start.marker")]), check=True, timeout=20)

    def collect(self, client, process_ids):
        if self.reader:
            self.reader.join(timeout=5)
            if self.reader.is_alive() or not (self.output / "observer.id").is_file():
                raise RuntimeError("Remote observer identity was not published")
        subprocess.run(["scp", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-r",
                        self.host + ":" + str(self.remote), str(self.output / "remote")],
                       check=True, timeout=180)
        for source in (self.output / "remote").glob("observer*.csv"):
            shutil.copy2(source, self.output / source.name)
        metadata = json.loads((self.output / "remote/client-process.json").read_text())
        process_ids["remote_client_pid"] = metadata["client_pid"]
        write_json(self.output / "processes.json", process_ids)
        if client.returncode != 0 or metadata["exit_code"] != 0:
            raise RuntimeError(f"Remote client/helper shutdown failed: client={metadata['exit_code']}, ssh={client.returncode}")
        return metadata


@interruptible()
def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--relay-observer", action="store_true", help="publish the elected peer on stdout")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.output.exists():
        parser.error("command required and output must not exist")
    args.output.mkdir(parents=True)
    metadata = {"platform": platform.platform(), "hostname": platform.node(),
                "logical_processors": os.cpu_count(), "command": command,
                "client_binary_sha256": sha256(command[0]),
                "started_unix_seconds": time.time()}
    if "--config" in command:
        fixture = Path(command[command.index("--config") + 1])
        metadata["client_config_fixture_sha256"] = sha256(fixture)
    env = dict(os.environ)
    if args.relay_observer:
        env[OBSERVER_FILE] = str(args.output / "observer.id")
    else:
        env.pop(OBSERVER_FILE, None)
    process = subprocess.Popen(command, stdin=subprocess.PIPE, env=env,
                               stdout=sys.stderr if args.relay_observer else None)

    def relay():
        try:
            while True:
                data = os.read(sys.stdin.fileno(), 4096)
                if not data:
                    break
                process.stdin.write(data)
                process.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass
        finally:
            # SSH EOF must not leave the load process behind.
            if process.poll() is None:
                try:
                    process.stdin.write(b"quit 100 0\n")
                    process.stdin.flush()
                except (BrokenPipeError, OSError, ValueError):
                    pass
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.terminate()

    metadata["client_pid"] = process.pid
    try:
        write_json(args.output / "client-process.json", metadata)
        if args.relay_observer:
            threading.Thread(target=_publish_election, args=(args.output, process), daemon=True).start()
        threading.Thread(target=relay, daemon=True).start()
        deadline = time.monotonic() + 600
        with (args.output / "linux-metrics.jsonl").open("w") as metrics:
            while process.poll() is None:
                if time.monotonic() > deadline:
                    raise RuntimeError("remote client exceeded its ten-minute lifetime")
                row = {"unix_seconds": time.time(), "interfaces": {}}
                marker = args.output / "observe-start.marker"
                if marker.exists():
                    row["measurement_elapsed_seconds"] = time.time() - marker.stat().st_mtime
                try:
                    row.update(linux_process_times(process.pid))
                    for interface in Path("/sys/class/net").iterdir():
                        row["interfaces"][interface.name] = {
                            key: int((interface / "statistics" / key).read_text())
                            for key in ("rx_bytes", "tx_bytes", "rx_packets", "tx_packets", "rx_dropped", "tx_dropped", "rx_errors", "tx_errors", "rx_missed_errors")}
                except (FileNotFoundError, ProcessLookupError):
                    pass
                metrics.write(json.dumps(row) + "\n")
                metrics.flush()
                time.sleep(2)
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        process.stdin.close()
        metadata.update(exit_code=process.returncode, finished_unix_seconds=time.time())
        write_json(args.output / "client-process.json", metadata)
    return process.returncode
