"""Plot observed hourly coverage from run-week-sync.py's result.json."""
import argparse
import json
from pathlib import Path


def plot(result, output):
    """Load plotting libraries only when producing the charts."""
    hours = result["hourly"]
    indices = [row["hour"] for row in hours]
    if (not indices or any(type(hour) is not int or not 0 <= hour < 168 for hour in indices)
            or len(set(indices)) != len(indices)):
        raise ValueError("Expected unique logical hour indices in 0..167")
    # Leave unobserved cells empty, even in partial historical captures.
    days = max(indices) // 24 + 1

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    fig, axes = plt.subplots(3, 1, figsize=(12, 9), constrained_layout=True)
    try:
        for axis, (key, title, unit, cmap) in zip(axes, [
            ("active", "Connected players after hourly churn", "players", "viridis"),
            ("joins", "Verified admissions and 100-byte owner snapshots", "joins", "Blues"),
            ("overload_voice_dropped", "Observed voice losses in intentional 32-frame overload windows", "frames", "Oranges"),
        ]):
            values = np.full((days, 24), np.nan)
            for hour in hours:
                values[hour["hour"] // 24, hour["hour"] % 24] = hour[key]
            chart = axis.imshow(values, aspect="auto", cmap=cmap, vmin=0)
            axis.set_title(title, loc="left", fontsize=12)
            axis.set_yticks(range(days), [f"Day {day + 1}" for day in range(days)])
            axis.set_xticks(range(0, 24, 2))
            axis.set_xlabel("Logical hour of day")
            fig.colorbar(chart, ax=axis, label=unit, fraction=0.018, pad=0.01)
        fig.suptitle(
            f"Observed week simulation · {result['logical_hours']} logical hours · "
            f"peak {result['observed_peak']} players · {result['protocol_errors']} protocol errors\n"
            "Loopback UDP with an accelerated schedule and wall-clock production timers",
            fontsize=14,
        )
        output.parent.mkdir(parents=True, exist_ok=True)
        for extension in ("png", "svg"):
            fig.savefig(output.with_suffix(f".{extension}"), dpi=160)
    finally:
        plt.close(fig)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("output", type=Path, help="output filename prefix")
    args = parser.parse_args(argv)
    result = json.loads(args.result.read_text(encoding="utf-8"))
    plot(result, args.output)
