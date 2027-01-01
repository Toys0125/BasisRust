# Avatar delivery on Linux

## Where the missing updates went

The [decoder](../../BasisRustClient/crates/basis-client-core/src/observer.rs#L404)
runs on the receiving client. Each item gets the timestamp recorded before
the bundle was decoded. In the earlier 12 separate 56-client
pairs, the same server executable queued 47.2 fewer updates/s for the
observer with the new client, and the observer applied 47.2 fewer. The
server ran 115 instead of 164 ticks/s on average. The p95 gap increased by
2.16 ms [0.31, 4.02]. In eight rooms with both clients running together,
the difference was −0.27 ms [−0.98, 0.44] and delivery differed by 0.03%.
At 200 clients the earlier differences were −65.9 queued and −68.9 applied
updates/s. The standard 200-client observer received full poses only.

The [tick loop](../../BasisRustServer/crates/basis-server-core/src/avatar_sync/mod.rs#L389)
[drains pending poses in order](../../BasisRustServer/crates/basis-server-core/src/avatar_sync/frames.rs#L616),
takes a snapshot of current sender states and builds updates for the receivers
due on that pass. It waits for [packet sending](../../BasisRustServer/crates/basis-server-core/src/avatar_sync/flush.rs#L45)
to finish before starting another tick. Several input poses can feed one
snapshot. An observer can miss intermediate poses even with no queue overflow,
socket errors or decode failures.

At 200 clients, the old Linux default sent all receiver groups through one
job on the UDP socket. Extra workers could build packets in parallel while
sending remained serial. With the PR client, the server received about
10,000 poses/s but spent more than the 20 ms input interval sending each tick.
Changing only the number of send jobs on the original release reproduced the
bottleneck. In short probes with one, two and three jobs, delivery averaged
4,107, 6,165 and 8,432 updates/s respectively. The three-job override cost
extra CPU at 56 clients with little room to improve delivery.

The retained change starts with one send job on Linux and lets up to three
existing workers flush separate groups of receivers when sending repeatedly
exceeds its budget. Jobs decrease under light load or CPU pressure.
[Configuration and rollback](avatar-tick-pacing.md) cover the explicit
overrides. The encoder, wire format and client decoder are unchanged from
`4083e53`.

## Matched release comparisons

We ran on a Linux x86-64 Xeon E5-2620 v3 VM with Rust 1.99.0 release builds,
no PGO, RAM-backed temporary storage and loopback networking. The Unity
fixture used 128 extra bytes and a 20 ms movement interval. Server CPUs
were 8–15 and client CPUs 16–21. Each fresh room warmed up for four seconds
after readiness and measured eight seconds. For each size we ran each of
the six orders once, shuffled. The original builds are from `6f60b1b`.
The decoder-only comparison uses that same server and the `4083e53`
client. The updated server runs with the same `4083e53` client.

The primary rate counts updates applied at one observer. Room sends are
logical avatar updates across all receivers. Server counters end on a tick
boundary and use their own duration. CPU is process time in core equivalents.
The p95 measures the gap between successive applied updates from the same
peer. Each run contributes one p95. This does not measure one-way latency.

| Clients | Build | Observer updates/s | Room sends/s | Mean p95 (ms) | Server CPU (cores) | CPU µs/send | Flush ms/tick |
|---:|---|---:|---:|---:|---:|---:|---:|
| 56 | Original | 2,735.1 | 152,406 | 27.14 | 0.786 | 5.157 | 0.73 |
| 56 | Decoder only | 2,718.4 | 151,422 | 27.80 | 0.751 | 4.959 | 0.81 |
| 56 | Decoder and server fix | 2,705.7 | 150,700 | 29.40 | 0.752 | 4.991 | 0.85 |
| 200 | Original | 4,127.8 | 813,623 | 66.22 | 1.563 | 1.922 | 30.54 |
| 200 | Decoder only | 4,169.2 | 820,010 | 65.81 | 1.556 | 1.901 | 31.21 |
| 200 | Decoder and server fix | 8,518.0 | 1,637,728 | 37.48 | 2.114 | 1.295 | 5.18 |

Each estimate below uses the six within-block differences. Intervals are two-sided 95% Student t intervals for each endpoint, with no multiplicity adjustment. Positive p95 changes mean longer gaps.

| Clients | Change | Updates/s [95% CI] | P95 ms [95% CI] | Server CPU cores [95% CI] |
|---:|---|---:|---:|---:|
| 56 | Client only | −16.7 [−64.8, +31.4] | +0.66 [−3.32, +4.64] | −0.035 [−0.086, +0.016] |
| 56 | Server with the same decoder | −12.7 [−53.3, +27.9] | +1.59 [−1.94, +5.13] | +0.001 [−0.041, +0.044] |
| 56 | Both against original | −29.4 [−63.6, +4.8] | +2.25 [−0.16, +4.67] | −0.034 [−0.091, +0.023] |
| 200 | Client only | +41.4 [−240.1, +322.8] | −0.41 [−4.92, +4.10] | −0.006 [−0.024, +0.011] |
| 200 | Server with the same decoder | +4,348.8 [+3,725.6, +4,972.0] | −28.34 [−34.52, −22.16] | +0.557 [+0.473, +0.641] |
| 200 | Both against original | +4,390.2 [+3,880.3, +4,900.1] | −28.75 [−32.03, −25.47] | +0.551 [+0.479, +0.622] |

At 200 clients, **all six blocks** improved delivery and p95 with the
same decoder. The server change doubled room sends. The observer applied
85.6% of offered updates, up from 41.9%. The average sampled receiver
cycle fell from 47.2 to 13.7 ms. Extra poses buffered behind another
pose fell from about 39,135 to 1,446 per diagnostic window. Neither
figure counts dropped packets.

The tradeoff is higher total CPU and network traffic. Server CPU rose
35.8% as it sent more updates. CPU per logical send fell 31.9%. Raw UDP
bytes per logical send stayed close to 29 in the sampled intervals,
so bandwidth needs grew roughly in proportion to delivery.

At 56 clients, sending already took under a millisecond on average.
The updated server had shorter p95 gaps in three of six comparisons
against the decoder-only build. Against the original client and server
it had longer gaps and fewer updates in five of six. The intervals allow
a small regression. Earlier runs have very similar changes in queue and
observer rates, but the reason the server ran at a different cadence
with one client build in those runs remains uncertain.

All 36 primary windows passed the harness checks, covered every expected
peer and had zero pending replacements, decode errors, unapplied deltas or
sequence discontinuities. We also required that no pause over one second
on a separate timer on CPU 23 overlapped measurement. We started blocks
just after periodic host pauses where possible. No builds ran during
measurement.

## Direct comparison of both server changes

Each row is a mean over six additional 56-client blocks. Both server candidates use the PR client.

| Build | Updates/s | P95 ms | CPU cores |
|---|---:|---:|---:|
| Original server and client | 2,728.5 | 26.45 | 0.769 |
| Adaptive flush only | 2,722.9 | 26.70 | 0.771 |
| Adaptive flush and pacing filter | 2,747.3 | 25.00 | 0.786 |

Adding the filter changed delivery by +24.4 [−10.3, +59.0] updates/s, p95 by −1.70 [−4.65, +1.24] ms and server CPU by +0.015 [−0.021, +0.051] cores.

The retained server changed delivery by −5.6 [−52.9, +41.8] updates/s
and p95 by +0.24 [−3.62, +4.11] ms against the original build in this
second set of 56-client rooms. The extra filter limited the effect of
a long tick on the target period. Its incremental benefit was uncertain,
so the tick pacing policy stays unchanged.

In a separate six-block comparison per size, the filtered build averaged
2,731 updates/s at 56 clients and 8,776 at 200. At 56 it used 0.045
[0.026, 0.063] more CPU cores than the original. One additional 200-client
block had 47 pending replacements on the original server. We excluded
all three windows from that block and reran the same order. The separate
experiment and the direct comparison are excluded from the primary results.

## Secondary checks

These short controls use fresh processes. The first four comparisons use one pair in each order. For the last two checks, the tick budget order reverses between client builds. Separate profiles use different traffic and server policies.

| Clients | Workload | Change | Applied updates/s | Mean p95 ms | Server CPU cores |
|---:|---|---|---:|---:|---:|
| 200 | unity | One lane → adaptive, identical binaries | 4,114.1 → 8,839.8 | 67.87 → 35.95 | 1.591 → 2.114 |
| 96 | unity | Original server → updated server | 4,614.9 → 4,589.8 | 31.32 → 31.30 | 0.878 → 0.886 |
| 200 | mixed | Original server → updated server | 2,384.4 → 2,388.0 | 102.16 → 98.73 | 1.134 → 1.155 |
| 200 | delta | Original server → updated server | 4,435.8 → 7,634.7 | 64.03 → 46.79 | 1.577 → 2.264 |
| 56 | unity | 1 → 6 ms tick budget, original client | 2,623.8 → 2,752.1 | 31.93 → 25.04 | 0.620 → 0.750 |
| 56 | unity | 1 → 6 ms tick budget, PR client | 2,617.1 → 2,745.1 | 31.79 → 24.42 | 0.631 → 0.831 |

The mixed profile uses 20/50/90 ms sources, a 50 ms server interval and no
extra bytes. At least 32,159 applied deltas on the old server and 31,913
on the updated server came from bundles. Subtracting the count of unbundled
delta packets from applied deltas gives a conservative lower bound.

The delta check used 32 extra bytes and a minimum of 17 messages per
bundle. The original server delivered at least 14,459 bundled deltas
and the updated server at least 64,735 across their two windows each.
Both orders improved delivery and p95. The share of applied updates that
were deltas changed from 23% to 61%, so these figures measure the whole
system with the decoder held fixed. All 20 secondary windows passed the
workload and timing checks with zero pending replacements.

Changing only the original server's tick work budget moved both client
builds from about 100 ticks/s to over 230 ticks/s. Each gained about 128
updates/s. These deliberately different settings show sensitivity to
cadence. They cannot tell us why particular runs at the 3 ms default
had different tick rates.

The 96-client check lost about 0.5% of updates/s with nearly identical
p95. These short loopback trials cannot establish equivalence at 56 or
96 clients or predict results on other CPUs, remote connections or Windows.

## Repeat the one-lane control

Use the updated release client and server in their default target directories
on Linux. Choose disjoint CPU sets available on the machine. From the
repository root, run each setting once in each order with a fresh output
directory. Keep all other tuning variables unset and leave the host idle.

```sh
run_delivery_window() {
    python3 -B scripts/perf/run-avatar-workload.py --profile unity \
        --clients 200 --additional-avatar-bytes 128 \
        --server-cpus 8-15 --client-cpus 16-21 --port 34696 --health-port 34697 \
        --warmup-seconds 4 --window-seconds 8 --max-pending-replacements 0 \
        --output "captures/delivery-$1"
}

unset BASIS_AVATAR_FLUSH_LANES
BASIS_AVATAR_FLUSH_LANES=1 run_delivery_window serial-first
run_delivery_window adaptive-second
run_delivery_window adaptive-first
BASIS_AVATAR_FLUSH_LANES=1 run_delivery_window serial-second
```

Check `valid`, `observer_items_per_second`, `observer.gap_p95_ms` and
`processes.server.cpu_core_equivalents` in each run's `summary.json`.
Inspect the server counters in `server-pairs.global.csv` for changes in
tick count, send time and room-wide logical sends.
