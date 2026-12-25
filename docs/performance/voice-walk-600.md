# Avatar delivery with 600 walking clients and 60 speakers

Measured on 21 December 2026 with Linux under WSL2 on a Ryzen 7 9800X3D. Each server used four logical CPUs on the same machine. The client generator ran on separate CPUs.

## Timed runs

| Server | Runs | CPU | Poses applied/s | Voice received | Avatar checks passed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous Rust | 3 | 68.21% | 5,903 | 98.05% | 0/3 |
| Updated Rust | 3 | 49.26% | 6,654 | 100.02% | 3/3 |
| C# | 3 | 67.92% | 2,914 | 52.93% | 0/3 |

The updated build used 18.95 percentage points less server CPU than the previous Rust build and 18.66 points less than C#. The numbers above are arithmetic means of the 20-second runs. The table below also includes the separate 35-second runs and the six-speaker and silent controls.

The lowest one-second tick sample rose from 5.9 to 67.6 ticks/s. The observer applied 88.68% of movement before the change and 99.96% afterward. The mean per-run p95 gap fell from 161.5 ms to 115.9 ms. The updated server reported 3.99 million logical avatar sends/s while sending 173,252 UDP packets/s across all traffic, down from 185,635 packets/s.

The previous Rust build recorded 45,237 updates arriving behind an earlier pending pose across the three runs. The updated build recorded zero. Both had zero pending overwrites. The observer on the updated build recorded no stale peers, unapplied deltas or decode errors. All three C# observations ended with 599 stale peers. C# voice gaps reached 3.76 seconds. The longest gap on updated Rust was 59.5 ms. The analysis verified 3,000 sampled voice frames from updated Rust against their source bytes and decoded 12 non-silent streams.

## Changes under load

On Linux the voice coordinator normally collects frames for 10 ms. When the last batch averaged at least 16 planned frame deliveries per connected session, it targets 20 ms for the next batch. Compact sends can carry 64 small frames in one turn. Direct compact bursts with 16 or more entries can use UDP segmentation once the payloads fill one MTU. The 100 ms audio expiry and the avatar distance and update policies are unchanged.

If the automatic worker controller rolled back a trial, it can retry before the usual 30 seconds when throughput halves, the smoothed send pass takes at least two tick periods and CPU remains at or below 70%. These runs measured all changes together.

## Individual runs

| Run | Seconds | Speakers | CPU | Slowest ticks/s | Poses/s | Applied | Lowest peer | Pose p95 ms | Voice | Voice p95 / max ms | Pass |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| base-10-A | 20 | 60 | 62.86% | 6.8 | 6,061 | 91.04% | 89.24% | 151.6 | 99.40% | 31 / 138.8 | no |
| base-10-B | 20 | 60 | 68.81% | 5.9 | 5,525 | 83.00% | 80.72% | 189.2 | 95.74% | 46 / 265.3 | no |
| base-10-C | 20 | 60 | 72.95% | 8.6 | 6,123 | 91.99% | 89.24% | 143.6 | 99.01% | 37 / 206.1 | no |
| csharp-10-A | 20 | 60 | 65.51% | — | 2,469 | 37.09% | 21.97% | 0.8 | 55.09% | 0 / 3689.4 | no |
| csharp-10-B | 20 | 60 | 71.45% | — | 2,962 | 44.49% | 23.98% | 0.4 | 51.37% | 0 / 3759.0 | no |
| csharp-10-C | 20 | 60 | 66.80% | — | 3,312 | 49.75% | 31.53% | 0.5 | 52.34% | 0 / 3138.8 | no |
| fixed-10-A | 20 | 60 | 52.15% | 67.6 | 6,656 | 100.00% | 99.10% | 113.5 | 99.99% | 24 / 59.5 | yes |
| fixed-10-B | 20 | 60 | 47.79% | 71.7 | 6,651 | 99.91% | 99.55% | 116.7 | 100.04% | 23 / 57.9 | yes |
| fixed-10-C | 20 | 60 | 47.85% | 72.8 | 6,654 | 99.96% | 96.41% | 117.6 | 100.02% | 23 / 53.9 | yes |
| base-10-L | 35 | 60 | 66.48% | 5.0 | 5,950 | 89.39% | 70.69% | 167.9 | 99.41% | 32 / 241.8 | no |
| base-10-N | 35 | 60 | 70.84% | 6.7 | 6,239 | 93.74% | 91.26% | 137.8 | 99.09% | 35 / 190.8 | no |
| fixed-10-M | 35 | 60 | 54.68% | 12.8 | 6,558 | 98.53% | 84.10% | 120.8 | 99.87% | 27 / 98.8 | no |
| fixed-10-N | 35 | 60 | 59.98% | 9.0 | 6,494 | 97.55% | 90.72% | 127.3 | 99.84% | 32 / 150.2 | no |
| fixed-1-A | 20 | 6 | 40.40% | 59.8 | 6,659 | 100.03% | 99.55% | 111.2 | 99.96% | 23 / 50.8 | yes |
| fixed-0-A | 20 | 0 | 24.41% | 74.8 | 6,655 | 99.98% | 99.55% | 106.9 | — | — / — | yes |

The slowest tick rate is the lowest difference in cumulative avatar ticks divided by elapsed time between consecutive health samples 0.8–1.2 seconds apart. The C# health samples omit this counter. One tick can cover a subset of receivers. Applied poses at the observer measure actual delivery. A short p95 can reflect bursts with long pauses in between.

## Longer walks

Across two 35-second measurements per Rust build, server CPU fell from 68.66% to 57.33% and the fraction of poses applied rose from 91.56% to 98.04%. Neither updated run passed both delivery thresholds. In `fixed-10-M` the observer applied 98.53% overall. One peer fell below the 90% minimum. Peer 74 sent 390 poses. The server queued 328 for the observer, who applied all 328. Server diagnostics classified 296 as medium quality and 32 as high. The configured send interval increases with squared distance, so this check counts intentional distance reductions alongside missed updates. Every other peer exceeded 96%.

In `fixed-10-N` the lowest individual ratio was 90.7%, but the aggregate was 97.55%. Several slow receiver cycles early in the run brought the lowest tick sample below 10 ticks/s. Both longer runs kept all 599 observed peers current at the end and had no unapplied deltas.

In a separate diagnostic run, setting `BASIS_AVATAR_MIN_RECEIVER_SLICES=4` produced 6,147 poses/s and 92.35% applied despite more frequent ticks. That run used an extra thread sampler and is excluded from the averages. The default remains automatic.

## How to read the results

- The previous Rust build used `c72001e`. The updated build includes the load-sensitive worker retry, Linux voice batching and compact UDP segmentation changes. The C# build used `a7bef0d507`. All runs used defaults for the worker counts.
- Each run started fresh processes. Ten clients joined per batch with 250 ms between batches. All 600 clients walked with 90 ms movement intervals and 10% jitter. One was the observer for the other 599. The client generator used four Tokio workers on CPUs 8–15. The server ran on CPUs 0, 2, 4 and 6. Server CPU is process CPU seconds divided by elapsed seconds and four. Random paths and speaker selection varied.
- The measurement followed a seven-second warmup. Speaker percentages in directory names are 10 for 60 talkers, 1 for six and 0 for none. Speakers sent pre-encoded synthetic mono Opus every 20 ms. The relay ran without P2P. The test used loopback and no Unity client, microphone, mixer or WAN.
- Avatar checks require a complete window, at least 98% applied overall, at least 90% for every observed peer and no stale peers, decode failures or unapplied deltas. Rust also requires zero pending replacements. A dash for applied percentage means the observation was incomplete. Applied poses per second use the actual duration of each observation.
- Voice receipt divides all received frames by frames sent times 599. Timing boundaries can push both voice and avatar ratios slightly above 100%. Hearing range can exclude listeners. This measures delivery against a full room. It cannot establish exact network loss. Voice gaps come from one observer. Dense batching can add up to 10 ms of collection delay. Arrival gaps do not measure end-to-end latency.
- One attempt (fixed-10-L) lost a client before all 600 became ready. The server logged 599 active players. It has no timed window. Its logs are retained and the replacement run is marked M.

## Reproduce

From the repository root, point SERVER and CLIENT to the release executables and CLIPS to the directory of pre-encoded 20 ms Opus files. Use a fresh output directory for each run.

~~~bash
ulimit -n 8192
python3 scripts/perf/run-avatar-workload.py --profile rust-walk \
  --server "$SERVER" --client "$CLIENT" --server-kind rust \
  --clients 600 --server-cpus 0,2,4,6 --client-cpus 8-15 \
  --port 0 --health-port 0 --warmup-seconds 7 --window-seconds 20 \
  --min-applied-ratio 0.98 --min-peer-ratio 0.90 --max-pending-replacements 0 \
  --voice-speaker-percent 10 --voice-audio-folder "$CLIPS" --output "$OUT"
~~~

For C#, use the published console executable with `--server-kind csharp` and omit `--max-pending-replacements`. For a matched silent control, set `--voice-speaker-percent 0` and omit `--voice-audio-folder`. Omitting both voice options preserves the original avatar-only workload. To calculate sampled tick rates use `extended.avatarTiming.ticks` and `unix_seconds` from the health log.
