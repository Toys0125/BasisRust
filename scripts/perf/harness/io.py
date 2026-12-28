"""Paths, provenance and capture formats shared by the benchmark drivers."""

import csv
import hashlib
import json
from pathlib import Path

PERF = Path(__file__).resolve().parents[1]
ROOT = PERF.parents[1]
FIXTURES = ROOT / "docs/performance/fixtures"


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path, value, *, sort_keys=False):
    text = json.dumps(value, indent=2, allow_nan=False, sort_keys=sort_keys)
    path.write_text(text + "\n", encoding="utf-8")


def read_jsonl(path):
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def csv_rows(path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        return list(csv.DictReader(stream))
