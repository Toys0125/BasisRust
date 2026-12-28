"""Record and run counterbalanced settings or server-revision experiments."""

import copy
from pathlib import Path
import shutil
import socket
import sys

from .analysis import summarize
from .io import PERF, sha256, write_json
from .ranking import run_order
from .server import select_port
from .workload import relevant_env, run_workload


def prepare_cohort(args, env, servers):
    """Freeze the inputs, ports and worker settings before the first trial."""
    args.port = select_port(socket.SOCK_DGRAM, args.port)
    args.health_port = select_port(socket.SOCK_STREAM, args.health_port)
    args.output.mkdir(parents=True)
    frozen = args.output / "frozen"
    frozen.mkdir()
    artifacts = {}
    common = ("client", "server_config", "client_config")
    sources = {**servers, **{key: getattr(args, key) for key in common}}
    for key, original in sources.items():
        destination = frozen / (key + original.suffix)
        shutil.copy2(original, destination)
        artifacts[key] = {"original_path": str(original), "path": str(destination), "sha256": sha256(destination)}
        if key in common or key == "server":
            setattr(args, key, destination)
    server_env = dict(env)
    if args.rayon_threads is not None:
        server_env["RAYON_NUM_THREADS"] = str(args.rayon_threads)
    if args.tokio_workers is not None:
        server_env["TOKIO_WORKER_THREADS"] = str(args.tokio_workers)
    client_env = dict(env, BASIS_CLIENT_TOKIO_WORKERS=str(args.client_workers), BASIS_AVATAR_DIAGNOSTICS="true")
    return artifacts, server_env, client_env


def tool_hashes(*entrypoints):
    """Record relative names so a capture remains inspectable on a different host."""
    paths = [PERF / name for name in entrypoints]
    paths.extend(sorted((PERF / "harness").rglob("*.py")))
    return {path.relative_to(PERF).as_posix(): sha256(path) for path in paths}


def verify_inputs(experiment):
    for artifact in experiment["frozen"].values():
        if sha256(Path(artifact["path"])) != artifact["sha256"]:
            raise RuntimeError("Frozen artifact changed: " + artifact["path"])
    for filename, expected in experiment["tool_sha256"].items():
        if sha256(PERF / filename) != expected:
            raise RuntimeError("Tool source changed during experiment: " + filename)


def _trial(experiment, index, round_index, arm, server_env, client_env):
    frozen = experiment["frozen"]
    if experiment["comparison_kind"] == "settings":
        name = f"{index:02d}-lanes-{arm}-round-{round_index + 1}"
        identity = {"lanes": arm}
        server_env = dict(server_env, BASIS_AVATAR_FLUSH_LANES=str(arm))
    else:
        name = f"{index:02d}-{arm}"
        identity = {"variant": arm}
        frozen = dict(frozen, server=frozen[arm])
    entry = {"name": name, "round": round_index, **identity,
             "server_settings": relevant_env(server_env), "client_settings": relevant_env(client_env)}
    return entry, server_env, frozen


def run_experiment_cohort(args, experiment, server_env, client_env, save):
    """Persist each intent before launch, then retain every result or failure."""
    if experiment["comparison_kind"] == "settings":
        arms = experiment["lanes"]
    elif experiment["comparison_kind"] == "revisions":
        arms = ["baseline", "candidate"]
    else:
        raise ValueError("Unknown comparison kind")
    order = run_order(arms, experiment["repeats"])
    manifest = args.output / "experiment.json"
    runs = []
    write_json(manifest, experiment)
    try:
        for index, (round_index, arm) in enumerate(order, 1):
            entry, selected, frozen = _trial(experiment, index, round_index, arm, server_env, client_env)
            experiment["runs"].append(entry)
            write_json(manifest, experiment)
            print(f"START {entry['name']} ({index}/{len(order)})", flush=True)
            verify_inputs(experiment)
            trial = copy.copy(args)
            trial.server = Path(frozen["server"]["path"])
            directory = args.output / entry["name"]
            run_workload(trial, directory, selected, client_env,
                         legacy_fallback=experiment["comparison_kind"] == "revisions")
            result = summarize(directory, dict(experiment, frozen=frozen), entry)
            runs.append(result)
            write_json(directory / "validated-summary.json", result)
            metrics = result["metrics"]
            print(f"  valid={result['valid']} applied p50/p95={metrics['gap_p50_ms']:.2f}/"
                  f"{metrics['gap_p95_ms']:.2f}ms TX={metrics['server_transmit_mbps']:.1f}Mbps "
                  f"({metrics['server_transmit_capacity_percent']:.1f}% target) "
                  f"built={metrics['built_logical_avatar_work_per_second']:.0f}/s "
                  f"server/client CPU={metrics['server_cpu_cores']:.2f}/{metrics['client_cpu_cores']:.2f}", flush=True)
            if not result["valid"]:
                raise RuntimeError("Failed gates: " + ", ".join(k for k, v in result["checks"].items() if not v))
            save(runs)
    except (Exception, KeyboardInterrupt) as exc:
        experiment["error"] = f"{type(exc).__name__}: {exc}"
        if len(runs) < len(experiment["runs"]):
            runs.append({**experiment["runs"][-1], "valid": False, "error": experiment["error"]})
        write_json(manifest, experiment)
        save(runs)
        print(f"Stopped: {experiment['error']}. Evidence retained: {args.output}", file=sys.stderr)
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    return 0
