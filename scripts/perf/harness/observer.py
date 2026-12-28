"""Parse the sectioned observer format and per-sender cadence once per capture."""

import csv
from dataclasses import dataclass, field


@dataclass
class Observer:
    metrics: dict = field(default_factory=dict)
    channels: dict = field(default_factory=dict)
    all_updates: dict = field(default_factory=dict)
    near_updates: dict = field(default_factory=dict)
    completed_segment: bool = False


def read_observer(path, *, metrics_only=False, strict_metrics=True):
    """Read global metrics, packet counts, all/near peer tables and the handover marker.

    Older captures omit one or both of the channel and all-peer tables. The
    completed-segment table describes a different observer and must not be
    combined with the current peer counts.
    """
    data = Observer()
    tables = {"observed_channel": data.channels, "all_peer_id": data.all_updates,
              "peer_id": data.near_updates}
    table = data.metrics
    with path.open(newline="", encoding="utf-8-sig") as stream:
        for row in csv.reader(stream):
            if not row:
                continue
            key = row[0]
            if key == "completed_observer_segment":
                data.completed_segment = True
                break
            if key in tables:
                if metrics_only:
                    break
                table = tables[key]
                if key != "observed_channel" and row[1:2] != ["updates"]:
                    raise ValueError("Malformed observer peer header")
            elif table is data.metrics:
                if len(row) != 2:
                    raise ValueError("Malformed observer metric section")
                if key == "metric":
                    continue
                if strict_metrics and key in table:
                    raise ValueError("Duplicate observer metric: " + key)
                table[key] = row[1]
            else:
                if key in table:
                    raise ValueError("Duplicate observer channel or peer: " + key)
                if len(row) < 2 or not key or int(row[1]) < 0:
                    raise ValueError("Malformed observer channel or peer count")
                table[key] = int(row[1])
    return data


def observer_metrics(path):
    return read_observer(path, metrics_only=True).metrics


def sender_interval(sender, movement_ms=20, mixed=False):
    """Use the generating client's nominal interval, including in mixed runs."""
    if "nominal_interval_ms" in sender:
        value = sender["nominal_interval_ms"]
        if not value or not value.isascii() or not value.isdigit() or int(value) == 0:
            raise ValueError(f"Invalid nominal_interval_ms: {value!r}")
        return int(value)
    # Only pre-column mixed captures need the historical client's assignment.
    if mixed:
        return {1: 20, 2: 50}.get(int(sender["logical_client_index"]) % 20, movement_ms)
    return movement_ms


def sender_sends(sender):
    return int(sender["socket_sent_full"]) + int(sender["socket_sent_delta"])
