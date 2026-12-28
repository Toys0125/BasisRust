# Performance harness

Run the existing command names from the repository root. Each hyphenated
Python script delegates to an importable module in `harness/`. Importing a
module never starts a workload. The CLI help and unit tests use only the
Python standard library.

```sh
python -B scripts/perf/run-avatar-workload.py --help
python -B scripts/perf/tune-avatar-settings.py --help
python -B scripts/perf/compare-optimization-suite.py --help
python -B scripts/perf/server_pgo.py --help
python -B -m unittest discover -s scripts/perf -p 'test_*.py'
python -B -m unittest discover -s scripts/sim -p 'test_*.py'
```

The tests use temporary fixtures, mocked workloads, and small local child
processes for process-ownership checks. Run them on both Windows and Linux
to exercise the native Job Object and POSIX process-group paths.

## Choosing a driver

| Task | Entry point | What it records |
| --- | --- | --- |
| Portable avatar delivery | `run-avatar-workload.py` | Unity, walk, or mixed cadence with process and observer samples |
| Native Windows or Linux counters | `run-windows-avatar-workload.py` | Process, transport, and server health measurements |
| Voice and silent controls | `run-windows-voice-workload.py` | Shared receive settings and per-run voice validation |
| Compare settings or binaries | `tune-avatar-settings.py`, `compare-avatar-revisions.py` | Frozen inputs, counterbalanced trials, and failed runs |
| Train and validate a PGO server | `server_pgo.py` | Native profile training, evaluation, and promotion evidence |
| Linux optimization suites | `run-linux-optimization-suite.py`, `compare-optimization-suite.py` | Microbenchmarks, live trials, and paired profiles |

The drivers invoke installed tools directly. For instance, the voice suite
uses FFmpeg and FFprobe, and Linux profiling uses `perf`. The comparison
command accepts `--no-plots` for standard-library JSON analysis. Rendering
charts requires Matplotlib and NumPy. The JPEG fixture generator uses Pillow.

For SSH runs, `--remote-root` must point to a matching Linux checkout that
contains the helper under `scripts/perf/`, the harness package, the client
fixture, and the release client under `client-target/release/`. Supply a new
`--remote-output` directory. The coordinator forwards observer elections from
the remote client and retrieves the evidence with SCP.

## Extending the harness

- Use `harness.process` for child ownership, cancellation, and native counters.
  `harness.server` prepares an isolated server configuration, selects ports,
  and polls loopback health without consulting proxy settings. Keep the XML
  fixtures in `docs/performance/fixtures/` immutable.
- Build avatar commands with `harness.client`. Omitting the speaker percentage
  selects the ordinary avatar workload. An explicit `--voice-speaker-percent 0`
  selects the matched silent control, with the same receive settings as voice.
- With Rust diagnostics enabled, both processes share the run's `observer.id`.
  Keep that path separate from the client config. At startup the client only
  clears a regular file containing a previous decimal peer ID. A departing
  observer withdraws its ID during warmup. After the measurement marker, the
  first published ID stays fixed for the capture.
  Revision comparisons also supply observer ID 0 so older servers emit global
  counters. File-aware servers use the elected ID even with this fallback.
  The portable driver closes `samples.csv` before its optional final health
  request and records a failure under `final_health_error` in `summary.json`.
- Use `harness.observer` for the sectioned observer CSV and sender cadence.
  A present `nominal_interval_ms` must be a positive integer. Only historical
  mixed captures without that column use the old index-based cadence.
- Compose checks on `harness.analysis.Capture` so all gates see the same
  metadata, samples, and CSV tables. The settings and revision coordinators
  share `harness.cohort`. PGO adds trial-specific native telemetry gates
  and keeps its own profile training and retry policy.

Keep generated captures, logs, test binaries, and plots out of Git. See the
[PGO guide](../../docs/performance/server-pgo.md) for native toolchain and
release requirements.
