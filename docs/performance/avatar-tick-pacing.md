# Avatar tick pacing at 601 peers

The Rust loop used to start another pass as soon as 4 ms had elapsed. At
601 active avatars, a full pass can check 360,600 directed pairs. The default
Rust clients send movement roughly every 90 ms. Most pairs have no new data
on any given pass, but checking them still costs CPU. Batching a few more
updates also reduces the number of small per-receiver flushes.

## What changes

- The loop starts at 4 ms. When smoothed work exceeds the configured tick
  budget, the target period grows by 2 ms per tick, up to 12 ms. Below 75%
  of budget it shrinks by 1 ms. This leaves a band where the period holds.
- The scheduler divides the smaller of half the base send interval and the
  receiver cycle budget by the effective number of slices. This limits the
  period immediately, subject to the existing 4 ms floor. Idle rosters and
  full-rate broadcast bypass restore the 4 ms target.
- The period includes work. A tick that already took longer gets no added
  sleep. The per-pair generation, distance and quality checks are unchanged.
  A pose arriving just after a pass can wait longer for the next one.
- With extended metrics enabled, `tick_period_ms` in the avatar timing line
  reports the requested period. `smooth_tick_us` measures work. The receiver
  cycle and observer gaps can be longer when work exceeds budget.
- Receiver groups run in parallel. Within a completed group the loop collects
  its batches serially. It totals the final messages, logical sends and batches
  once per tick, removing shared counter writes from the receiver workers.
- Each sender has up to eight pending poses. They drain in sequence order on
  one worker, with a single current pose available to receivers after the
  drain. Additional poses in a burst increment `pending_buffered`. An overflow
  discards the oldest pose and increments `pending_replacements`. Duplicate
  or older sequences cannot displace a newer pending pose. The separate
  application input queue can still coalesce frames before they reach this
  stage. None of these counters measures UDP delivery.

## Automatic send workers

The server sizes the receiver build and flush phases together. It uses the
[C# send controller](https://github.com/BasisVR/Basis/blob/a7bef0d507a83b3f3dce58bcd3503d60a902d368/Basis%20Server/BasisNetworkServer/Reduction/BasisServerReductionSystemEvents.Parallelism.cs)
as a reference. Once every 100 ms it estimates the work for a slice from
the active population multiplied by the number of receivers in a full
slice. It divides those pairs by the measured pairs per worker per busy
millisecond and by the available send budget, rounding up. The budget is
60% of the requested tick period by default, so a 12 ms tick allows 7.2 ms.
The avatar base interval still controls the intended per-pair cadence.

The estimate uses the actual receiver count, including a shorter last slice,
and the number of build jobs the slice can fill. It discounts older samples
by 10% per pass and ignores passes shorter than 0.25 ms for throughput.
The controller gives back one worker per step as demand falls. It can
double the worker count per step while smoothed process CPU is at most 70%
of the available CPUs. After 24 timed passes it keeps a wider assignment
only if aggregate throughput improved by at least 5%. A failed trial limits
the ceiling for 30 seconds or until population changes by more than 25%.
An empty room resets the estimate. A run of 24 short passes ends a pending
trial and lets the scheduler return to its starting width.

Rust shares Rayon's existing pool. One job runs on the tick thread. Larger
passes split whole compression groups across jobs, keeping each receiver's
packets in order. Voice workers, UDP receive threads and avatar input
processing keep their own scheduling. Rust has one send socket and no C#
core allocator shared with the peer update loop. Automatic mode reserves
up to two CPUs (at most half the available CPUs), starts with half the
remainder rounded down and clamped to 1–4 workers, and can try up to eight
workers within that remainder. A four-CPU process starts at one and may
try two. The Rayon pool size always bounds the job count. A positive
`BASIS_AVATAR_FLUSH_LANES` can further limit concurrent socket sends.

`/health` exposes `sendWorkers`, `sendWorkerCap`, `sendBudgetPercent`,
`sendDuty` and `pairsPerWorkerMs` in `extended.avatarTiming` and in
`bsr.load` when the corresponding metrics are enabled. The BSR load fields
`intervalMs` and `hz` describe the paced tick used for sizing. Extended timing
also reports `availableCores` and `processCpuFraction`. The CPU sample is
process time divided by elapsed time and detected CPU count, smoothed with
30% weight on the latest sample. Linux, macOS and Windows have CPU clocks
for this check. If unavailable, the throughput trial still applies.

Use the [workload commands](#reproduce-the-delivery-and-batching-tests) with
`BASIS_AVATAR_SENDMMSG=false` for both profiles. Compare `--send-workers 0`
with `--send-workers 1`. The optional `--send-budget-percent` changes only
the run's local fixture. Read `readiness.csv` for one-second worker samples.

### Worker comparison at 601 peers

The previous scheduler is commit `63f3b97`. Automatic and pinned runs used
the same updated release binary. All used the same Rust client binary and
the four-CPU WSL2 setup described below. Each fresh run used a 7 s warmup
after the ramp and a 20 s window. Cross-receiver `sendmmsg` was off. The
first round ran previous walk, previous mixed, automatic mixed, automatic
walk. The second reversed the order. One automatic mixed startup reached
only 600 active peers and a client disconnected. I stopped it before the
measurement window and repeated it from a fresh process. Its cause remains
unknown. All eight completed comparison windows passed the delivery checks.

| Profile | Scheduler | CPU A / B | Mean CPU | Applied/s | Gap p95 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 90 ms walk | Previous | 40.26% / 42.04% | 41.15% | 6,679 | 103.89 |
| 90 ms walk | Automatic | 36.82% / 39.14% | 37.98% | 6,664 | 108.27 |
| Mixed | Previous | 42.62% / 36.85% | 39.74% | 7,199 | 98.81 |
| Mixed | Automatic | 33.31% / 37.94% | 35.62% | 7,186 | 102.77 |

The last two columns average the observer's per-run pose rates and p95
gaps. Automatic mode saved 3.17 percentage points of CPU on the walk and
4.11 on mixed traffic. The mixed result varied by run and the second round
favored the previous scheduler. Mean p95 gaps grew by about 4 ms. The
automatic runs delivered 99.83–100.04% of the aggregate eligible rate, with
at least 97.29% per sender. The 50 ms group reached 99.14% and 99.56%.
There were no sync queue overflows, unapplied deltas, decode errors or stale
peers at the end. The last periodic status recorded 60 and 63 coalesced
inputs in the mixed runs, including warmup, and none in the walks.

Both automatic walks used two workers at all 40 one-second samples. The
mixed runs used two workers at 29 samples and one at 11. During the first
mixed run the controller lowered its ceiling to one after a throughput trial.

For comparison, pinning one worker for one additional window per profile
used 29.84% CPU on the walk and 31.92% on mixed traffic. Both windows passed.
The walk delivered 6,580 poses/s (98.68% of eligible sends) with a 112.41 ms
p95 gap. Mixed traffic delivered 7,188 poses/s (99.94%) with a 107.84 ms
p95 gap. Automatic mode kept the walk closer to its target and had shorter
p95 gaps on both profiles, so it remains the default.

These short runs measure one Rust observer. They cannot guarantee delivery
on a remote server or tell us what a Unity observer would render.

## Delivery and Linux batching

A receiver visited every 24 ms with a 50 ms interval must wait until 72 ms
for its second send. Resetting the schedule at each actual send repeats
that delay. The scheduler now carries lateness forward, up to half an
interval, and discards accumulated lateness after a full missed interval.
It keeps the actual send timestamp for diagnostics. A short gap can follow
a late visit. This preserves average cadence while bounding catch-up.

The slice controller accounts for the trailing wait and only adds slices
when the work exceeds the longer paced period. Cycle telemetry measures
start to start. The deterministic receiver test uses 5 ms work per tick,
a 50 ms send interval and a 3.6 s window. It covers both a fixed two-slice
roster and adaptive slicing. It expects 72 selections for 20 ms and 50 ms
sources and 40 for 90 ms sources. The original pacing patch selected only
50 of 72 poses for the 50 ms source with adaptive slicing.

On Linux, `BASIS_AVATAR_SENDMMSG=true` groups up to 32 complete UDP
datagrams across receivers in the same flush job. It uses the same compact
framing as ordinary sends. Large groups retain the existing per-peer
segmentation path. On error or partial progress the sender tries only the
remaining datagrams through the ordinary nonblocking path. The diagnostic
CSV counts datagrams accepted through `sendmmsg` separately from fallbacks.

### Matched runs after the delivery fixes

These batching runs used `63f3b97` before automatic worker sizing.

Keep `BASIS_AVATAR_SENDMMSG` off by default. Batching reduced mean server CPU
by 2.97 percentage points for mixed cadences. For the walk, the change went
from a 5.51 point increase in the first pair to a 2.81 point decrease in the
second. Two short windows per setting cannot establish a consistent saving.

All eight runs used identical Rust 1.99.0 release binaries under WSL2 on a
Ryzen 7 9800X3D. Server CPU is process CPU time divided by wall time and four
logical CPUs (0, 2, 4, 6). The 601 Rust clients used CPUs 8–15. Each fresh
process ramped by ten connections every 250 ms and warmed up for 7 s before
the 20 s window. The first round ran mixed off, mixed on, walk on, walk off.
The second reversed that order. Each row gives the two CPU readings in round
order and the mean of each metric, including the two within-run p95 gaps.

| Profile | Batching | CPU A / B | Mean CPU | Applied/s | Gap p95 (ms) | Datagrams/s via `sendmmsg` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 90 ms walk | Off | 40.52% / 40.74% | 40.63% | 6,670 | 104.42 | 0 |
| 90 ms walk | On | 46.04% / 37.92% | 41.98% | 6,653 | 109.19 | 55,770 |
| Mixed | Off | 42.07% / 41.57% | 41.82% | 7,195 | 99.41 | 0 |
| Mixed | On | 37.97% / 39.74% | 38.86% | 7,201 | 97.85 | 22,941 |

One Rust observer saw all 600 other peers in every run, with zero decode
errors, unapplied deltas or stale peers at the end. The lowest individual
rate was 98.25% of its target. In the mixed runs the 30 senders at 50 ms
reached 99.17–100.07% as a group. The 30 faster senders were limited by
the server's 50 ms policy. The remaining 540 sent every 90 ms. The walk
used 10% jitter and the usual distance policy.

Before the bounded queue, the two exploratory mixed runs overwrote 76 and
226 pending poses. All eight final windows had zero overflows, with up to
258 extra poses buffered per run. The upstream application queue still
coalesced inputs. Its last periodic status recorded 25–187 in the mixed
runs and zero on the walks. Those counts include warmup and can end before
shutdown. Processing a burst in order still leaves just its latest pose
available for the next receiver pass. These tests measure the rate at one
observer, so they cannot establish lossless delivery or Unity performance.

## Earlier measurements before the delivery corrections

The two historical comparisons below use the initial pacing implementation
and a single pending slot per sender. Their replacement counts record all
overwrites of that slot. The follow-up batching runs use the bounded queue.

Linux x86-64 under WSL2 on a Ryzen 7 9800X3D. Each server ran on four logical
CPUs on separate cores (0,2,4,6). The generator used CPUs 8–15. CPU is the
change in server process CPU seconds divided by elapsed time and four.
Each fresh run used 601 Rust clients, with one measuring delivery from the
other 600. The observer measures gaps between applied poses. It cannot
measure Unity rendering or end-to-end input latency.

Rust baseline and client were built with Rust 1.99.0 in release mode from
[`6f64f26`](https://github.com/Toys0125/BasisRust/commit/6f64f2635cff5720d151a398e933be03c652fcdf).
The paced build used the same revision with the scheduler change. The C#
server used [`a7bef0d507`](https://github.com/BasisVR/Basis/commit/a7bef0d507a83b3f3dce58bcd3503d60a902d368),
published for Linux x64 in Release mode with .NET 10. Its
[CPU meter](https://github.com/BasisVR/Basis/blob/a7bef0d507a83b3f3dce58bcd3503d60a902d368/Basis%20Server/BasisNetworkCore/Protocol/BasisNetworkCommons.cs#L376-L406)
smooths process utilization. Its
[send loop](https://github.com/BasisVR/Basis/blob/a7bef0d507a83b3f3dce58bcd3503d60a902d368/Basis%20Server/BasisNetworkServer/Reduction/BasisServerReductionSystemEvents.SendLoop.cs#L193-L250)
stretches VeryLow and Low intervals by 4× and 2× at tier 2 despite the
log label “dropping”. The table uses the same external process sampler for
all builds.

Clients joined in batches of ten with 250 ms between batches. Movement
started after the ramp, with 90 ms intervals, 10% jitter and random walks.
The server base interval was 50 ms with a distance increase rate of 0.005.
Voice, P2P and GPU offload were disabled. The first two windows were 20 s
after 7 s warmup. A third used 30 s after 10 s warmup. The first baseline
and C# windows overlapped a build on client CPUs. The subsequent runs
used no concurrent build. Each row is one process run.

| Server | Window | CPU | Applied/s | Gap p95 (ms) | Unapplied deltas | Stale peers at end |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust main | 20 s | 68.4% | 6,648 | 140.44 | 0 | 0 |
| Rust main | 20 s | 68.4% | 6,607 | 129.02 | 0 | 0 |
| Rust main | 30 s | 67.5% | 6,621 | 118.40 | 0 | 0 |
| Rust paced | 20 s | 38.8% | 6,674 | 109.12 | 0 | 0 |
| Rust paced | 20 s | 48.1% | 6,627 | 114.79 | 0 | 0 |
| Rust paced | 30 s | 44.4% | 6,662 | 110.61 | 0 | 0 |
| C# | 20 s | 33.1% | 6,665 | 108.12 | 68 | 0 |
| C# | 20 s | 27.9% | 6,611 | 101.27 | 1,333 | 15 |
| C# | 30 s | 29.1% | 6,626 | 103.85 | 1,379 | 31 |

Median Rust CPU fell from 68.4% to 44.4% (35% relative). In the 30 s runs,
both Rust builds received about 6,677 avatar updates/s. The paced build
ran 82 passes/s versus 182 and built 3.99 million logical sends/s versus
3.97 million. All six Rust runs passed the observer checks. C# used less
CPU in each run, but all three C# runs failed the unapplied-delta check.
Two ended with peers whose last applied pose was over 500 ms old. C# also
logged host UDP input errors. These observations do not identify the cause
of the missed deltas. A single observer cannot establish delivery to every
receiver, and these short loopback runs cannot predict a remote host's CPU.

A fixed 16 ms experiment used 31% CPU but delivered only 5,802 items/s at the
observer. This motivated the 12 ms ceiling and slice limit. In a separate
stress test using colocated clients with the 20 ms Unity policy, baseline
runs used 75–79% and the paced run used 75%. Throughput varied from 13,306
to 16,845 applied items/s in the baseline and was 13,249 with pacing. Those
15 s runs show no clear CPU benefit at that higher input rate.

### Historical repeat on the updated branch

I rebuilt the server from `6f64f26` with and without the changes and
repeated the 601-peer walk on the same CPU sets. Both builds used the same
release client. The order was main, pacing alone, updated, capped workers,
updated, main, updated, main. There was no concurrent server build. Each
row below is a separate run with default workers, including failed checks.

| Server | Window | CPU | Applied/s | Applied / sent | Gap p95 (ms) | Pending replacements |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main | 20 s | 59.05% | 6,668 | 100.00% | 100.49 | Unavailable |
| Main | 20 s | 63.75% | 6,501 | 97.49% | 113.66 | Unavailable |
| Main | 30 s | 64.17% | 6,659 | 99.86% | 104.58 | Unavailable |
| Updated | 20 s | 40.21% | 6,679 | 100.15% | 110.25 | 0 |
| Updated | 20 s | 37.69% | 6,672 | 100.05% | 109.48 | 0 |
| Updated | 30 s | 37.29% | 6,665 | 99.95% | 109.17 | 0 |

Median server CPU fell from 63.75% to 37.69% of four logical CPUs
(40.9% relative). The median applied rate was 6,659 poses/s on main and
6,672 poses/s with the patch. The median p95 gap increased by 4.90 ms.
The server received about 6,678 poses/s on both builds. Median logical
recipient sends were 3.99 million/s and 4.01 million/s respectively,
while the loop ran 215 and 82 passes/s.

The observer saw all 600 peers with zero unapplied deltas, decode errors
or stale peers at the end of every updated run. The lowest individual
peer's near-pose count was 93.8% of its socket sends across the three
updated runs. The second main run fell below the 98% aggregate floor.
The first main and updated runs were checked against the same floor
after capture. The replacement column uses the change during the measured
window. During warmup before the 30 s updated run, 284 pending poses were
replaced and one input was coalesced. The longest tick by then was 84 ms.
There is no equivalent replacement counter in main.

The C# figures above are from the earlier runs with the same client profile
and CPU sets. Its median CPU was 29.07%. Neither round used a Unity observer.

The separate 20 s run with pacing alone used 41.75% CPU, with 6,666
applied poses/s and a p95 gap of 110.64 ms. The clearest savings came from
scanning and flushing less often. Run-to-run variation makes the smaller
changes in counter and receiver group cost hard to isolate.

One additional 20 s test with `RAYON_NUM_THREADS=2` and
`BASIS_UDP_RECEIVE_WORKERS=1` used 33.82% CPU and delivered 6,643 poses/s.
It recorded 149 pending replacements during the final five seconds, when
the maximum tick time reached 107 ms. Worker defaults remain unchanged.

## Reproduce the delivery and batching tests

Build both release binaries from this branch. The generator publishes the
elected observer's remote peer ID during warmup. The server uses it for
per-sender diagnostics, and the runner checks it against the receiver
missing from the observed peer table. Legacy diagnostic callers can still
specify `BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID` directly.

Use a fresh output directory for each invocation and choose CPU IDs that
keep the server and clients on separate physical cores. Run the following
from the repository root with both values of `BASIS_AVATAR_SENDMMSG`.

```sh
cargo build --locked --release --manifest-path BasisRustServer/Cargo.toml -p basis-server-console
cargo build --locked --release --manifest-path BasisRustClient/Cargo.toml -p basis-rust-client

BASIS_AVATAR_SENDMMSG=false python3 scripts/perf/run-avatar-workload.py \
  --profile rust-walk --clients 601 --server-cpus 0,2,4,6 --client-cpus 8-15 \
  --port 0 --health-port 0 --warmup-seconds 7 --window-seconds 20 \
  --min-applied-ratio 0.98 --min-peer-ratio 0.90 --max-pending-replacements 0 \
  --output captures/walk-601-off

BASIS_AVATAR_SENDMMSG=true python3 scripts/perf/run-avatar-workload.py --profile mixed --clients 601 \
  --server-cpus 0,2,4,6 --client-cpus 8-15 --port 0 --health-port 0 \
  --warmup-seconds 7 --window-seconds 20 --min-applied-ratio 0.98 \
  --min-peer-ratio 0.96 --max-pending-replacements 0 --output captures/mixed-601-on
```

Use `--server PATH` to select a frozen Rust build. For C#, add
`--server-kind csharp --server PATH_TO_PUBLISHED_BasisNetworkConsole` and
omit the Rust-only replacement limit.
The default profile remains `unity`. Review `summary.json` for failures,
`samples.csv` for CPU deltas, and `observer.csv` for per-peer gaps.
The sender check requires at least 90% of nominal sends from every client.
The runner also rejects observer handovers, incomplete segments and
sequence anomalies. The pending replacement limit checks the difference
between the first and last server samples and requires a complete window.

`mixed` colocates the clients with jitter disabled and a 50 ms server base
interval. In each group of 20 client indices, offsets 1 and 2 send every
20 and 50 ms respectively. Everyone else sends every 90 ms. The server can
forward at most 20 poses/s on average for each 20 ms source. Both ratio
thresholds account for that cap in this profile. `observer_applied_ratio`
still reports the raw ratio to all other clients' sends. `eligible_ratio`,
`minimum_peer_ratio` and `by_interval_ms` show the policy-adjusted results.

The optional `--min-applied-ratio` check for the walk divides the observer's applied full
and delta counts by the number of movement frames the other clients sent
to their sockets. It matches IDs in the observer's peer table to the sender
records, excluding the observer's own sends. It fails if the observer changes
or the sender IDs cannot be matched. A frame sent before the window can
arrive inside it and vice versa, so the ratio can slightly exceed 1. This is
a throughput check. It cannot prove that every individual pose arrived.

The 98% floor is specific to this short walk with a 90 ms input interval.
Rechecking the original captures passed this floor on all six Rust runs
and caught the fixed 16 ms experiment at 87.0%. C# passed the throughput
floor and still failed the separate delta checks. Leave the floor unset for
workloads where distance or rate policy intentionally reduces delivery.
