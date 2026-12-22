# Avatar tick pacing at 600 and 601 peers

See the [latest matched results](#matched-benchmark-results-601-and-600-peers)
for the comparison with C# and the previous Rust scheduler. Earlier sections
describe how the worker and batching defaults evolved.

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
- Receiver groups run in parallel. The tick thread counts the final messages,
  logical sends and batches as each group of results becomes ready to flush.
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

Each measurement uses the actual receiver count, including a shorter last
slice. The controller uses elapsed wall time for throughput and duty. It
uses the combined time spent building and flushing for per-worker capacity.
Concurrent building and sending count once toward the elapsed deadline.
The controller discounts older samples
by 10% per pass and ignores passes shorter than 0.25 ms for throughput.
The controller gives back one worker per step as demand falls. It can
double the worker count per step while smoothed process CPU is at most 70%
of the available CPUs. After 24 timed passes it keeps a wider assignment
only if aggregate throughput improved by at least 5%. A failed trial limits
the ceiling for 30 seconds or until population changes by more than 25%.
At a steady population the controller can retry early if smoothed throughput
falls to half the rate at rollback, send work takes at least two tick periods
and process CPU is at most 70%. Another failed trial resets the comparison
rate. See [voice under movement load](voice-walk-600.md) for the 600-client test.
An empty room resets the estimate. A run of 24 short passes ends a pending
trial and lets the scheduler return to its starting width.

Rust shares Rayon's existing pool. A single build job normally runs on the tick thread. Larger
passes split whole compression groups across jobs, keeping each receiver's
packets in order. Voice workers, UDP receive threads and avatar input
processing keep their own scheduling. Rust has one send socket and no C#
core allocator shared with the peer update loop. Automatic mode reserves
up to two CPUs (at most half the available CPUs), starts with half the
remainder rounded down and clamped to 1–4 workers, and can try up to eight
workers within that remainder. A four-CPU process starts at one and may
try two. The Rayon pool size always bounds the job count. A positive
`BASIS_AVATAR_FLUSH_LANES` can further limit concurrent socket sends.

### Overlapping avatar builds and sends

The experimental `BASIS_AVATAR_OVERLAP_SENDS=1` option is off by default.
On Linux with automatic worker sizing and one flush lane, a slow pass can
send completed groups while Rayon builds the remaining receivers. This
applies to spread-out rooms of 128–4,096 active avatars with compression
enabled, spatial culling and profiling off, and at least 256 receivers in
the current slice. It requires a multithreaded pool and a tick thread outside
that pool. The trigger is an effective tick interval above 16 ms. The
ordinary path resumes as soon as the interval falls back within that limit.

Each builder hands off up to 48 receivers at a time. The queue holds one
chunk per build job. The tick thread owns the socket flush and waits for
the whole pass before taking the next sender snapshot. A receiver belongs
to one group per pass. Receivers can finish in different orders without
reordering updates to any individual receiver.

The diagnostic global CSV field `overlapped_passes` counts uses of this path.
For these passes, `build_micros` covers elapsed time outside the flush and
`flush_micros` includes time spent sending while other groups are still being
built. See the [sustained voice measurements](sustained-voice-600.md).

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

On Linux, `sendmmsg` groups up to 64 complete UDP datagrams across receivers
in the same flush job. Since `c72001e` this is enabled by default with
`BASIS_AVATAR_FLUSH_LANES=1` to limit contention on the shared socket.
Set `BASIS_AVATAR_SENDMMSG=false` to disable batching. The batched path
uses the same compact framing as ordinary sends. Large multi-MTU bursts
(`>= 16` packets totaling at least `4 * mtu` bytes) retain the existing per-peer
segmentation path. On error or partial progress the sender tries only the
remaining datagrams through the ordinary nonblocking path. The diagnostic CSV
counts datagrams accepted through `sendmmsg` separately from fallbacks.

### Matched runs after the delivery fixes

These batching runs used `63f3b97` before automatic worker sizing.
That revision left `BASIS_AVATAR_SENDMMSG` off by default. Batching reduced mean server CPU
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

## CPU comparison at 600–601 peers

Starting from commit `aa2a345` (historical mean 37.98% CPU on 601-peer
`rust-walk` and 35.62% on 601-peer `mixed`; historical C# `a7bef0d507` median
29.07%), per-thread `/proc` profiling on the 4-CPU WSL2 setup showed that
nearly the entire gap against C# was kernel (`sys`) CPU: `aa2a345` burned
14.91% user + 22.37% sys vs fresh C# `a7bef0d507` at 13.65% user + 12.05% sys.

Three sources dominated the excess CPU:

1. **UDP receive wakeup storms and 500 Hz reliable polling (~7.9% of 4 CPUs):**
   Three async `read_loop` tasks contended on one `tokio::net::UdpSocket` fd,
   and `MergedDatagramBuilder::flush_for_peer` unconditionally set
   `reliable_active = true` even when keepalive pings flushed synchronously,
   causing `reliable_dispatch_loop` to run ~493 DashMap passes/s (~400
   peers/s visited) on an otherwise idle reliable plane.
2. **Multi-lane Linux socket contention (+9.2 percentage points):**
   Flushing `sendmmsg` from two Rayon lanes onto a single Linux UDP socket
   caused heavy kernel socket lock contention (38.27% with 2 lanes vs 29.06%
   with 1 lane on the same build).
3. **Cohort/window mismatch on both workloads:**
   `order_receiver_cohorts` returned `false` for colocated rooms (`mixed`) and
   `true` for spread-out rooms (`rust-walk`), causing 64-sender window
   fragmentation on `mixed` (~1.2–1.36M outbound messages/s, ~60 MB/s) and
   5-level cohort-tree fragmentation on `rust-walk` (~220k outbound
   messages/s, ~58 MB/s).

### Verified changes retained

- **Receive path and in-place decryption (`basis-transport`):**
  - Default `udp_receive_worker_count()` to `1` on all platforms. Set
    `BASIS_UDP_RECEIVE_WORKERS` to override the count.
  - On Linux when `receive_workers == 1`, bind the socket blocking with a 50 ms
    read timeout on a dedicated `BSR-UdpRecv` thread (never registering it on
    the main Tokio epoll reactor), synchronously handle `Unreliable` and `Pong`
    packets via `try_process_realtime_unreliable_sync`, and use
    nonblocking sends on the shared socket.
    Windows and macOS (and Linux with `receive_workers > 1`) retain the async
    `tokio::net::UdpSocket` `read_loop` with up to 32-datagram burst draining.
  - Added `InboundSeal::open_in_place` to decrypt ChaCha20Poly1305 frames in
    place without per-packet `Vec` allocations.
  - Made `reliable_dispatch_loop` wake-driven (`ReliableDispatchWake` with a
    50 ms fallback when idle) and stopped `flush_for_peer` from flagging
    `reliable_active` when `peer_send_turn` drains completely. Combined
    `BSR-UdpRecv` + `tokio-rt-worker` CPU fell from ~7.9% to ~2.0% on
    `rust-walk` (lower than C#'s single blocking `ReceiveThread`).
- **Linux batching and single-lane flush (`basis-transport`, `avatar_sync`):**
  - Default Linux `BASIS_AVATAR_SENDMMSG=true` and `BASIS_AVATAR_FLUSH_LANES=1`
    (Windows keeps its existing 6-lane default; both remain env-overridable).
  - Raised `multi_send` batch size from 32 to 64 with thread-local scratch,
    lock-free `SessionReadGate::is_closed()` (`AtomicBool`), single session
    validation per receiver, and a GSO kick-out threshold requiring both
    `packets.len() >= 16` and `total_bytes >= mtu * 4`.
- **Avatar sync hot path (`basis-server-core`, `basis-protocol`):**
  - Replaced `order_receiver_cohorts` with `peers_are_colocated`: colocated
    rooms (`mixed`) use 16-receiver cohorts with sparse active-sender tracking
    (cutting outbound messages from ~1.25M/s to ~155k/s and egress from ~60 MB/s
    to ~23.7 MB/s); spread-out rooms (`rust-walk`) use direct full-MTU greedy
    bundling without DashMap cache overhead (cutting outbound messages from
    ~220k/s to ~60k/s and egress from ~57.9 MB/s to ~53.5 MB/s) while keeping
    `codec_for_tick(use_cohorts || large_room)` so adaptive LZ4/Zstd selection
    remains active.
  - Added a dense `last_seen_dense: Vec<u64>` generation mirror on
    `SenderTracking` + tick-scoped `sender_generations`, staggered initial
    500 ms distance-refresh deadlines for rooms with `>= 64` peers, inlined
    `process_pending_updates` for `< 256` updates, switched `live_players` to
    `PeerIdMap`, avoided redundant `bundle_ratios` writes, made `flush_tick`
    synchronous, and updated `SendWorkers::record_phases` to account for serial
    flush lanes so `mixed` can scale back down to 1 worker when within budget.
  - Optimized `DELTA_CHANNEL` column-major transpose in `write_bundle_group`
    with sequential writes over `0..min_len` and a compact active-row list over
    ragged tails.
  - Combined the duplicate `authenticated_peers` lookup in `realtime.rs` and
    parked `BSR-AvatarInput` on a `Condvar` (50 ms timeout) when idle while
    keeping 1 ms active burst batching.

### Failed or abandoned trials

- **Second Tokio `current_thread` runtime on `BSR-UdpRecv`:** Kept
  `handle.socket` registered on the main Tokio reactor, causing every UDP
  datagram to wake both epoll reactors (8.4% combined CPU). Replaced with the
  blocking Linux `BSR-UdpRecv` thread and `MSG_DONTWAIT` sends (~2.0% total).
- **Per-packet `Condvar` wakes without active batching in `BSR-AvatarInput`:**
  Triggered ~7,000 futex wakes/s, raising `BSR-AvatarInput` CPU from 0.73% to
  1.41%. Reverted to idle-only `Condvar` park plus 1 ms active batching
  (~0.67–0.77% CPU, keeping `avatar_coalesced` at 0 on `rust-walk`).
- **2-lane Linux `sendmmsg`:** Added +9.2 pp kernel socket lock contention vs
  1-lane `sendmmsg` (38.27% vs 29.06% on the same build).
- **Cohort tree packetization on spread-out `rust-walk`:** Fragmented bundles
  across 5 tree levels (~221k messages/s, ~58 MB/s vs ~60k messages/s, ~53.5
  MB/s with direct per-receiver full-MTU bundling).
- **Forgetting `large_room` in `codec_for_tick`:** Passing only `use_cohorts`
  accidentally disabled adaptive LZ4/Zstd selection on spread-out `rust-walk`,
  forcing Zstd on all ~60k bundles/s (+2–3 pp CPU). Passing
  `use_cohorts || large_room` restored LZ4 selection and dropped `rust-walk`
  from ~25.1% to ~22.9% CPU and p95 from ~101.6 ms to ~97.7 ms.

### Matched benchmark results (601 and 600 peers)

The 28 attempts in `captures/avatar-cpu-parity-600/{results.csv,measurements.zip}`
used the same WSL2 Ryzen 7 9800X3D host (16 logical CPUs), CPU affinity
`server=0,2,4,6` and `client=8-15`, external process CPU
(`cpu_seconds / (elapsed_seconds * 4)`), Rust `1.99.0` `--locked --release`
builds, C# `a7bef0d507` published `.NET 10` `linux-x64` self-contained release
build, slow ramp (10/250 ms), 7 s warmup, 20 s window, and the same release
`basis-rust-client` binary. Each `(workload, clients)` group ran in alternating
ABC-CBA order (`aa2a345`, optimized Rust, fresh C# `a7bef0d507`, then reversed)
with no concurrent builds or load tests. Two runs timed out before reaching
the requested population. The logs retain `walk601-base-B` and `walk600-opt-B`.
The comparison uses the replacement runs `walk601-base-C` and `walk600-opt-C`.

| Workload | Clients | Build | Valid | CPU A / B | Mean CPU | Applied/s | Gap p95 (ms) | Eligible % | Weakest peer % | 50 ms group % | Unapplied deltas | Stale peers |
| --- | ---: | --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rust-walk` | 601 | `aa2a345` | 2/2 | 35.58% / 30.12% | 32.85% | 6,665.9 | 109.47 | 99.97% | 99.10% | — | 0, 0 | 0, 0 |
| `rust-walk` | 601 | **Optimized Rust** | **2/2** | **22.09% / 23.64%** | **22.86%** | **6,671.7** | **97.67** | **100.05%** | **99.55%** | — | **0, 0** | **0, 0** |
| `rust-walk` | 601 | Opt (`sendmmsg=false`) | 1/1 | 23.04% | 23.04% | 6,669.9 | 97.51 | 100.03% | 99.10% | — | 0 | 0 |
| `rust-walk` | 601 | Fresh C# `a7bef0d507` | 0/2 | 26.52% / 21.81% | 24.17% | 6,643.8 | 102.83 | 99.64% | 76.68% | — | 135, 712 | 0, 0 |
| `rust-walk` | 600 | `aa2a345` | 1/2 | 31.81% / 36.45% | 34.13% | 6,639.9 | 110.02 | 99.74% | 88.69% | — | 0, 0 | 0, 0 |
| `rust-walk` | 600 | **Optimized Rust** | **2/2** | **22.74% / 23.36%** | **23.05%** | **6,656.8** | **102.88** | **100.00%** | **99.55%** | — | **0, 0** | **0, 0** |
| `rust-walk` | 600 | Fresh C# `a7bef0d507` | 0/2 | 23.09% / 25.93% | 24.51% | 6,643.5 | 100.94 | 99.81% | 87.33% | — | 300, 386 | 0, 0 |
| `mixed` | 601 | `aa2a345` | 2/2 | 32.64% / 29.51% | 31.07% | 7,198.3 | 97.39 | 100.03% | 99.55% | 100.00% | 0, 0 | 0, 0 |
| `mixed` | 601 | **Optimized Rust** | **2/2** | **20.90% / 19.93%** | **20.41%** | **7,191.6** | **97.98** | **100.01%** | **99.25%** | **99.88%** | **0, 0** | **0, 0** |
| `mixed` | 601 | Opt (`sendmmsg=false`) | 1/1 | 21.81% | 21.81% | 7,199.4 | 98.31 | 100.00% | 99.50% | 99.72% | 0 | 0 |
| `mixed` | 601 | Fresh C# `a7bef0d507` | 0/2 | 17.15% / 19.00% | 18.07% | 6,990.5 | 98.89 | 97.20% | 82.75% | 82.82% | 0, 0 | 0, 0 |
| `mixed` | 600 | `aa2a345` | 2/2 | 32.60% / 32.85% | 32.72% | 7,187.7 | 96.74 | 99.98% | 99.55% | 100.03% | 0, 0 | 0, 0 |
| `mixed` | 600 | **Optimized Rust** | **2/2** | **19.90% / 20.79%** | **20.34%** | **7,180.4** | **98.15** | **99.99%** | **99.25%** | **99.79%** | **0, 0** | **0, 0** |
| `mixed` | 600 | Fresh C# `a7bef0d507` | 0/2 | 18.26% / 17.31% | 17.79% | 6,984.4 | 98.79 | 97.21% | 82.75% | 83.05% | 0, 0 | 0, 0 |

Across all 10 completed optimized Rust runs (including both `sendmmsg=false`
checks), `pending_replacements`, `protocol_errors`, `decode_errors`,
`unapplied_deltas`, `stale_peers_500ms`, `avatar_rejected`, and `would_block`
send attempts were all `0`. Lifetime upstream `avatar_coalesced` was `0` on every
`rust-walk` run and `3–44` on `mixed` (vs `0–63` on `aa2a345`). The `pending_buffered` count
was `0` on `rust-walk` and `63–277` on `mixed`. Peak RSS stayed at 76–83 MB for
Rust vs 243–254 MB for C#.

#### Assessment and remaining gap

The matched runs compare Rust `c72001e` with its parent `aa2a345` and C#
`a7bef0d507`. The older C# median of 29.07% came from a different round.
Each mean here uses two completed 20-second windows. The observer is one
Rust client, included in the total population.

On the walk, Rust used 1.46 percentage points less CPU than C# at 600
clients and 1.31 points less at 601. All four optimized Rust walks passed.
All four C# walks failed the delivery checks with 135–712 unapplied deltas
per window. At 600 clients Rust's mean p95 gap fell about 7.13 ms from the
previous Rust revision and remained 1.95 ms above C#.

On mixed inputs, Rust used 2.56 percentage points more CPU than C# at
600 clients and 2.34 points more at 601. The observer applied about 200
more poses per second with Rust. The 50 ms senders reached 99.79–99.88%
of target on Rust and 82.82–83.05% on C#. The observer measures effective
cadence and cannot identify where a particular update was lost. At 600
clients the mixed p95 gap increased by 1.41 ms from the previous Rust
revision, and mean applied poses fell by about seven per second. These
small differences are hard to separate from run-to-run variation.

One separate 601-client profile recorded 17.74% CPU while the scheduler
mostly used one worker. The tick thread spent 7.72% of the four CPUs in
the kernel. This points to socket costs and changes in worker count as
areas to investigate. The profile alone cannot attribute the gap to either.

#### Follow-up with one send worker

Two additional 600-client mixed runs used the same release binaries and CPU
sets as the optimized runs. They kept Linux batching enabled and added
`--send-workers 1`. Both passed with zero unapplied deltas, decode errors,
stale peers and pending queue overflows.

| Run | CPU | Applied/s | Gap p95 (ms) | Eligible | Weakest peer | 50 ms group |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 17.94% | 7,184.05 | 97.32 | 100.05% | 99.55% | 100.08% |
| B | 19.72% | 7,177.95 | 99.20 | 99.96% | 99.00% | 99.52% |

One worker averaged 18.83% CPU and 99.80% of the 50 ms group's target.
That leaves a 1.04 percentage point gap to C# on this workload. These
follow-up runs were separate from the alternating comparison and only
tested mixed traffic. They do not establish that pinning one worker is
better for other rooms. The captures are in
`captures/avatar-cpu-parity-600/one-worker.zip`.

### Trade-offs and regression tests

- The CPU measurements cover Linux under WSL2. Windows and macOS retain
  asynchronous UDP receive, but the default receive worker count changed
  from a CPU-based count to one on every platform. Windows still caps the
  flush at six lanes. macOS uses the selected build width. Linux defaults
  to one flush lane. These are separate from the adaptive build worker count.
- Added targeted regression tests across all touched crates:
  - `basis-protocol`: `delta_bundle_transpose_handles_ragged_lengths_and_tail_patches`
  - `basis-transport`: `open_in_place_decrypts_and_preserves_unsealed_large_control_packets`,
    `synchronous_keepalive_ping_does_not_leave_peer_reliable_active`, and
    `sendmmsg_batches_many_small_messages_per_receiver_without_gso_kickout`
    (Linux)
  - `basis-server-core`: `sender_tracking_fast_seen_stays_synced_across_resets_growth_and_reclaim`,
    `peers_are_colocated_distinguishes_dense_spread_and_non_finite`, and
    `serial_flush_phase_does_not_pin_unnecessary_build_workers`
- Verified both platforms: Linux workspace unit tests (`cargo +1.99.0 test --locked --workspace --lib`,
  598 passed, 0 failed, 7 ignored), Windows unit tests for touched crates
  (`cargo test --locked -p basis-protocol -p basis-transport -p basis-server-core --lib`,
  503 passed, 0 failed, 7 ignored), Windows `cargo check --locked --workspace --tests`,
  and `cargo fmt --check`.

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
