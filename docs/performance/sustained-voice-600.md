# Sustained voice with 600 walking clients

Measured on 21 December 2026. The baseline is Rust at `904fcde`, the [previous 20-second comparison](voice-walk-600.md) build. The experimental server can [send completed chunks while other workers build](avatar-tick-pacing.md#overlapping-avatar-builds-and-sends) during a slow avatar tick. It retains one socket sender, the same receiver plan, compression, distance policy and 100 ms audio expiry.

**Keep overlap off by default.** It improved mean 35-second delivery and buffering, but it fell behind the baseline in both 90-second trials. The benchmark used the enabled implementation before adding the opt-in switch. To try that path, set `BASIS_AVATAR_OVERLAP_SENDS=1` on the server.

## Results

Each row gives the arithmetic mean of three 35-second runs. The 90-second runs appear separately below because host load changed substantially. The last column counts windows that met every avatar check.

| Rust build | Seconds | CPU | Poses/s | Applied | Gap p95 ms | Lowest ticks/s | Slow samples | Buffered | Voice | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 904fcde | 35 | 62.67% | 6,171 | 92.71% | 152.3 | 6.7 | 7.3 | 16,306 | 99.18% | 1/3 |
| Overlap | 35 | 61.28% | 6,448 | 96.84% | 131.1 | 7.6 | 4.0 | 6,260 | 99.66% | 1/3 |

The observer must apply 98% of the other 599 clients' movement overall and at least 90% for each peer during a complete window. A stale peer at the end (500 ms), a decode error, an unapplied delta or a pending overwrite also fails the window. Applied poses per second and gap percentiles come from the observer. A peer walking away can fall below the minimum through the normal distance policy.

The slowest tick rate uses consecutive health samples 0.8–1.2 seconds apart. Slow samples count those below 15 ticks/s. This diagnostic is separate from the pass criteria. A tick can serve a slice of the room. Buffered counts inputs arriving behind another pending pose. The queue preserves their order during processing, but the next snapshot contains only the latest state.

## Individual windows

The order was updated then baseline for A, baseline then updated for B, updated then baseline for L, baseline then updated for C and baseline then updated for L2. Each pair used the same settings. A fresh random walk for each run means these are workload comparisons with different paths.

| Run | Seconds | CPU | Poses/s | Applied | Lowest peer | Gap p95 ms | Lowest ticks/s | Slow samples | Buffered | Voice | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| base-10-A | 35 | 60.43% | 6,533 | 98.16% | 90.72% | 121.4 | 8.8 | 3 | 3,859 | 99.95% | yes |
| base-10-B | 35 | 61.48% | 5,756 | 86.49% | 81.70% | 181.6 | 4.7 | 13 | 30,851 | 98.30% | no |
| base-10-C | 35 | 66.10% | 6,223 | 93.50% | 86.08% | 153.9 | 6.5 | 6 | 14,209 | 99.29% | no |
| base-10-L | 90 | 65.46% | 6,208 | 93.27% | 77.66% | 151.6 | 5.7 | 20 | 35,362 | 99.18% | no |
| base-10-L2 | 90 | 78.07% | 4,048 | 60.81% | 57.14% | 262.4 | 3.8 | 76 | 229,621 | 87.13% | no |
| updated-10-A | 35 | 54.54% | 6,545 | 98.27% | 95.38% | 120.8 | 7.9 | 1 | 3,238 | 99.87% | yes |
| updated-10-B | 35 | 60.63% | 6,399 | 96.11% | 92.33% | 131.4 | 6.9 | 4 | 8,035 | 99.79% | no |
| updated-10-C | 35 | 68.66% | 6,399 | 96.13% | 85.90% | 140.9 | 8.0 | 7 | 7,508 | 99.33% | no |
| updated-10-L | 90 | 67.09% | 6,155 | 92.47% | 74.03% | 153.8 | 7.8 | 18 | 29,250 | 98.72% | no |
| updated-10-L2 | 90 | 80.83% | 3,566 | 53.58% | 49.50% | 282.5 | 3.8 | 87 | 270,366 | 85.52% | no |

The first 90-second overlap trial recorded 12 receiver cycle samples above 90 ms, down from 17 on the baseline. The maximum voice gap rose from 255 to 438 ms. The lowest peer sent 1,001 poses, the server queued 741 and the observer applied all 741. Of those, 432 used medium and 131 used low quality. Distance reductions and slow cycles both affect this result.

During the L2 baseline the Windows host reached 100% CPU. Server CPU excludes other activity on the machine. The overlap run ended with 149 stale peers and 3,834 unapplied deltas. Both L2 runs had socket drops. The earlier trials had no stale peers or unapplied deltas. Every window had zero pending overwrites. The L2 regressions rule out enabling overlap by default on this evidence.

Voice receipt is the sum of received packets divided by sent packets times 599. This compares delivery with full-room fanout. Hearing range and window boundaries affect it, and ambiguous wrapped sequences in the longer trials prevent an exact unique count. Voice gaps describe arrivals at one observer. The sample check compares received Opus payloads with their source bytes and decodes each sampled stream to check duration and non-silence.

The separate Linux UDP segmentation experiment lowered the threshold to two messages totaling at least one MTU. It reached 96.83% applied at 65.93% CPU over 35 seconds and 96.66% at 66.47% CPU over 90 seconds. Neither passed. The extra transport changes were removed. The second long segmentation run was stopped early and excluded.

## Reproduce

Run the release server on Linux under WSL2. The host was a Ryzen 7 9800X3D. Each window used freshly started processes and the same Rust client binary on eight logical CPUs with four Tokio workers. The server ran on four separate logical CPUs. CPU is the server process's CPU seconds divided by elapsed seconds and four. The client, other host activity and system-wide CPU are excluded. Paths, speaker selection and competing host load vary between runs.

Ten clients joined every 250 ms. All 600 walked with 90 ms movement intervals and 10% jitter. One client observed the other 599. Sixty speakers continuously sent 20 ms, 48 kHz mono Opus frames from four synthetic voices without re-encoding. The 35-second trials used 48-second clips. The 90-second trials used the same clips extended to 110 seconds by repeating encoded packets. This was a loopback relay test with P2P off, full client receives, automatic worker sizing and default Linux socket settings. It excludes Unity, microphone capture, mixing and WAN effects.

Use the [movement and voice harness](../../scripts/perf/run-avatar-workload.py) from the repository root. Point `SERVER` and `CLIENT` at the respective release executables, `CLIPS` at the input audio directory and `OUT` at a new directory for each run. Set `SECONDS_TO_MEASURE` to 35 or 90.

~~~bash
ulimit -n 8192
python3 scripts/perf/run-avatar-workload.py --profile rust-walk \
  --server "$SERVER" --client "$CLIENT" --server-kind rust \
  --clients 600 --server-cpus 0,2,4,6 --client-cpus 8-15 \
  --port 0 --health-port 0 --warmup-seconds 7 --window-seconds "$SECONDS_TO_MEASURE" \
  --min-applied-ratio 0.98 --min-peer-ratio 0.90 --max-pending-replacements 0 \
  --voice-speaker-percent 10 --voice-audio-folder "$CLIPS" --output "$OUT"
~~~
