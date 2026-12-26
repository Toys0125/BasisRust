"""Shared avatar command line and voice reception policy."""

from .io import csv_rows


def avatar_motion_options(mode):
    if mode == 'fixed':
        return ['--movement-interval-ms', '20', '--movement-jitter-percent', '0', '--no-spread',
                '--unity-avatar-policy', '--unity-frame-rate', '60', '--unity-pose-amplitude-degrees', '20']
    if mode == 'random-walk':
        return ['--movement-interval-ms', '20', '--movement-jitter-percent', '10']
    raise ValueError(f'Unknown avatar motion policy: {mode}')


def avatar_client_command(binary, fixture, args, output, motion, *, batch_size=25, extra=()):
    return [str(binary), "--config", str(fixture),
            "--ip", getattr(args, "server_ip", "127.0.0.1"), "--port", str(args.port),
            "--clients", str(args.clients), "--no-reconnect", "--connect-timeout-ms", "60000",
            "--connect-batch-size", str(batch_size), "--connect-batch-delay-ms", "250",
            *motion, *extra,
            "--observe-avatar-csv", str(output / "observer.csv"), "--avatar-observe-radius", "40",
            "--avatar-observe-expected-peers", str(args.clients - 1),
            "--observe-avatar-start-file", str(output / "observe-start.marker"),
            "--observe-avatar-window-secs", str(args.window_seconds)]


def client_receive_overrides(voice_enabled, all_clients, no_shared, platform_name):
    overrides = {}
    if no_shared or (voice_enabled and platform_name != "nt"):
        overrides["BASIS_CLIENT_SHARED_RECEIVE"] = "0"
    if all_clients or voice_enabled:
        overrides["BASIS_CLIENT_LOAD_SINK_FILTER"] = "0"
    return overrides


def voice_options(percent, folder, output, client_env, *, reencode=False, platform_name=None):
    """None keeps avatar-only defaults. Zero is the matched silent control."""
    client_env.pop("BASIS_VOICE_DIAGNOSTIC_CSV", None)
    if percent is None:
        return []
    # The portable workload pins both switches on every OS. The native
    # voice suite preserves the Windows receive path in both conditions.
    client_env.update(client_receive_overrides(True, False, platform_name is None, platform_name))
    if not percent:
        return []
    client_env["BASIS_VOICE_DIAGNOSTIC_CSV"] = str(output / "voice.csv")
    return ["--voice", "--voice-audio-folder", str(folder.resolve()),
            "--voice-speaker-percent", str(percent), "--voice-jitter-percent", "0",
            "--voice-frame-duration-ms", "20", *([] if reencode else ["--no-voice-reencode"])]


def add_voice_metrics(summary, output, clients, seconds):
    voice = {r["metric"]: int(r["value"]) for r in csv_rows(output / "voice.summary.csv")}
    expected = voice["sent_packets"] * (clients - 1)
    summary["voice"] = voice
    # Spatial exclusions and frames crossing the window boundary affect this ratio.
    summary["voice_raw_fanout_ratio"] = voice["received_packets"] / expected if expected else None
    if (voice["clients"] != clients or abs(voice["window_ms"] - 1000 * seconds) > 100
            or not expected or not voice["received_packets"] or voice["send_errors"]
            or voice["malformed_packets"] or voice["self_received_packets"]):
        summary["failed_checks"].append("voice_traffic")
        summary["valid"] = False
