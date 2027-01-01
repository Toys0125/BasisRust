# Avatar bundle decoding

This report covers the decoder at `4083e53`. The [server delivery follow-up](avatar-delivery.md) measures the later change to packet sending separately.

The retained change reduces CPU time spent decoding delta bundles and reuses a
Zstd dictionary per thread. The encoder, wire format, compression choices,
patches and server scheduling policy are unchanged. The combined encoder and
decoder experiment lost delivery in two matched blocks and was set aside.

Tested against `6f60b1b5d865f2648ae60b083984d55c86b1974d` on a Linux x86-64
Intel Xeon E5-2620 v3 VM with Rust 1.99.0 release builds and no PGO.
These measurements cover a synthetic codec workload and one loopback observer.
They do not establish Windows performance or a change in server capacity.

## Retained decoder

The reader validates the lengths and takes a single slice for the group.
A 255-entry stack table holds the lengths. A single row is copied directly.
For multiple rows the decoder gathers each row at a fixed stride through
the shortest length, then reads only the unfinished rows. The final row's
suffix is contiguous. Each thread that decodes Zstd keeps a dictionary-loaded
decoder until the existing cleanup hook runs on that thread or the thread
exits. Zstd reported 139,728 bytes for this context on this build.

All 1,152 framed outputs matched the original bytes. The probe also checked
decoded channels, order, patched payloads and lengths outside the timed loops.
A separate seeded comparison checked 4,096 bundles against a scalar reference
with LZ4 and Zstd levels −2 and 3, including invalid empty rows. Regression
tests cover malformed lengths, 255-row splits, patch boundaries, truncated
frames, recovery after decode errors and context release.

### Time per decode

Positive percentages mean less time. Each sample measures decompression,
allocation, reconstruction and destruction of the returned items. Zstd timings
exclude the initial dictionary load on each thread. The full-pose and three-byte
controls use synthetic bodies. A bundle can exceed a real peer's MTU or be
sent with a different codec or grouping policy.

| Input | CPU | CPU repeat | Elapsed | Elapsed repeat |
|---|---:|---:|---:|---:|
| 8 deltas, 128 extra bytes each | +60.6% | +62.8% | +63.5% | +63.6% |
| 8 uneven deltas, 128 extra bytes each | +57.8% | +59.3% | +58.3% | +59.5% |
| 16 uneven deltas | +36.2% | +32.7% | +34.5% | +36.8% |
| 16 deltas, one 240-byte suffix | +79.3% | +78.0% | +75.8% | +74.5% |
| Single delta with 128 extra bytes | +74.8% | +83.4% | +83.1% | +82.5% |
| 8 Zstd deltas, 128 extra bytes each | +97.0% | +97.2% | +97.0% | +97.4% |
| 32 uneven Zstd deltas | +92.8% | +93.5% | +93.4% | +93.5% |
| 16 mixed-channel Zstd rows | +95.5% | +96.4% | +96.1% | +96.5% |
| 8 full poses | +14.2% | +15.9% | +19.4% | +31.5% |
| 2 short deltas | +2.1% | +22.2% | +24.4% | +30.2% |
| 3 rows of 3 bytes | +23.9% | −4.6% | −7.7% | +10.2% |

In each block we randomized the first pair's order and reversed it for the
second pair. We report the median of 100 × (1 − updated mean / original mean)
across blocks, without trimming. One pass visits 64 batches. Zstd uses a
third as many passes, rounded down. Thread CPU time used line tables and
a timing-only development dependency in a disposable copy.

The first CPU run used logical CPU 22, 16 blocks and 60 passes. Elapsed time
used CPU 15, 12 blocks and 55 passes. Some compilation and tests overlapped
these runs. The repeats used the same binaries sequentially on CPU 3 with
12 blocks and 75 passes, separately from our builds, tests and loopback runs.
The local verification archive includes every timing and the win count for
each of 18 shapes.

The two eight-row, 128-extra-byte LZ4 shapes won every paired CPU block in
both runs. The repeated CPU medians went from 4.81 to 1.75 µs and 5.38 to
2.17 µs. The warm eight-row Zstd median went from 68.80 to 2.01 µs. Smaller
effects are less reliable. Even the unchanged encode path varied across builds.

Seventeen of 18 shapes took less median decode CPU and elapsed time in both
series. The exception was three rows of three bytes. In the repeat this took
4.6% more CPU but 10.2% less elapsed time. The first run had the opposite
signs. These rows fit the bundle container but are too short for the client
observer's [delta header and body](../../BasisRustClient/crates/basis-client-core/src/observer.rs#L508).
A slowdown for that synthetic case cannot be excluded.

### Loopback with the baseline server

The Unity profile used 128 extra bytes, server CPUs 8–15 and client CPUs
16–21, with a four-second warmup after readiness. For the retained change
the server binary was fixed. A is the original client and B uses the
updated decoder. Each eight-second run measured one observer. Values are
means of the two run statistics per build, including any failed windows.
CPU is in process core equivalents. Gaps are between applied updates.
Logical sends and tick times come from server counters.

A monitor on CPU 23 recorded scheduling pauses of over two seconds roughly
once a minute, including during a failed baseline run in the earlier
experiment. We deferred **launches** for up to 25 seconds close to the next
expected pause, equally for both versions. After launch the full measurement
window ran unchanged. Only complete blocks that passed every check are useful
for comparing performance.

| Clients | Order | Passed | p50 ms | p95 ms | Observer items/s | Server CPU | Client CPU | Logical sends/s | µs/tick |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| 56 | ABBA | 3/4 | 20.24 → 20.20 | 33.14 → 32.95 | 2,275.9 → 2,610.4 | 0.997 → 0.736 | 0.705 → 0.240 | 127,265 → 145,762 | 5,028 → 3,642 |
| 56 | BAAB | 4/4 | 20.25 → 20.16 | 31.24 → 31.55 | 2,643.8 → 2,659.4 | 0.776 → 0.767 | 0.244 → 0.232 | 148,011 → 148,577 | 3,123 → 2,332 |
| 96 | ABBA | 4/4 | 20.30 → 20.21 | 34.83 → 33.34 | 4,491.4 → 4,497.2 | 0.963 → 0.976 | 0.327 → 0.314 | 430,609 → 431,203 | 4,249 → 4,136 |

The fourth run of the first 56-client block failed sender cadence on the
baseline and had 75 pending replacements. We kept the entire block above
and repeated all four runs in reverse order. The original block's apparent
throughput gain cannot be attributed to the decoder. The repeat paused
between runs three and four when its shell stopped. We completed the fourth
run with the same settings after the server test suite finished.

All four 56-client repeat windows passed. Relative to baseline, delivery
rose 0.6%, client CPU fell 5.1% and p50 fell 0.4%. **Mean p95 worsened by
0.305 ms (1.0%)**. The two pair differences were +0.65 ms and −0.04 ms.
Delta share also changed from 81% to 91% despite identical server code.
The result supports faster decoding but cannot rule out a latency regression
or establish an end-to-end speedup.

At 96 clients the observer received only full poses. Applied updates/s rose
0.13%, p95 gaps fell 4.3% and client CPU fell 4.2%. One adjacent pair went
the other way on both delivery and p95. The two runs per build at this size
support only a limited comparison.

Every valid decoder-comparison window covered all 55 or 95 peers and had
zero pending replacements, decode errors, malformed items, unapplied deltas
or sequence discontinuities. The harness reports p50 and p95 only. No p99
or per-peer latency distribution was collected.

## Rejected encoder experiment

Encoding four columns at a time saved 21.0% and 17.0% median paired thread
CPU time on eight similar and uneven deltas with 128 extra bytes each.
Both won 14 of 14 blocks. The unchanged full-pose control moved by 3.3%.
A separate variant that pre-sliced the output for each uneven column cost
1.0% on similar rows and saved 5.0% on uneven rows. These measurements
cannot isolate the cost of bounds checks.

We also tried a combined candidate with the decoder changes, four-column
encoding, and direct copies of single rows and final suffixes. This version
saved 18.2% and 17.9% of encode CPU time on the same two shapes over 16 blocks,
then 17.9% and 13.8% on a second core. The full-pose control took 4.5% and 7.7%
more CPU time. The expanded corpus gave mixed short-row results.

For this experiment B changed **both** endpoints. The eight-second comparison
covered two run orders at 56 clients and one at 96. All 12 windows passed the
workload checks.

| Clients | Order | p50 ms | p95 ms | Observer items/s | Server CPU | Client CPU | Logical sends/s | µs/tick |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 56 | ABBA | 20.17 → 20.20 | 30.94 → 31.75 | 2,672.6 → 2,635.5 | 0.777 → 0.728 | 0.245 → 0.226 | 149,484 → 147,237 | 3,015 → 3,564 |
| 56 | BAAB | 20.31 → 20.20 | 28.38 → 31.35 | 2,701.5 → 2,644.8 | 0.829 → 0.767 | 0.227 → 0.222 | 150,683 → 147,828 | 2,165 → 2,849 |
| 56 | Combined | 20.24 → 20.20 | 29.66 → 31.55 | 2,687.0 → 2,640.2 | 0.803 → 0.747 | 0.236 → 0.224 | 150,083 → 147,533 | 2,590 → 3,207 |
| 96 | ABBA | 20.15 → 20.17 | 33.04 → 32.91 | 4,518.1 → 4,530.2 | 0.982 → 0.932 | 0.333 → 0.297 | 433,395 → 434,907 | 4,211 → 4,037 |

The 56-client comparison delivered 1.7% fewer updates and raised p95 gaps
by 6.4% despite 7.0% lower server CPU. Both orders lost delivery. This
disqualifies the combined candidate. It does not establish that the supplied
four-column patch by itself caused the change. The 96-client control used
full poses and showed little change in delivery or p95.

Earlier 12-second blocks had four failed windows in 16 scheduled runs.
The 56-client failures affected both versions, with 342 unapplied deltas on
the combined candidate. Both 96-client failures affected the combined build.
An initial baseline attempt also missed sender cadence. Including all scheduled
windows shows 1.5% and 2.0% fewer items/s at 56 and 96 clients. Taking only
the two adjacent pairs per size that passed all checks reverses the direction
(+1.6% and +3.0%). Both valid 96-client pairs ran the baseline first.
These longer runs are inconclusive.

## Verification and reproduction

The server workspace passed 780 tests and the client workspace passed 223
on Rust 1.95.0, with seven and three ignored respectively. All 131 active
release protocol tests passed on Rust 1.99.0. Formatting and protocol Clippy
with warnings denied passed.

During the combined experiment a storage test intermittently accepted a
write it expected to rate-limit. Its byte budget refills with elapsed time.
Two of three isolated disk reruns passed. The week simulation timed out
during concurrent work on both builds and once during a separate decoder
workspace run. On the decoder runs the failure message reported zero
unapplied deltas, zero stale items and an empty error list. We repeated the
full workspace with a RAM-backed temporary directory just after a measured
host pause. A further full server run on a dedicated tmpfs passed all 780
active tests. With the same test binary in alternating order the storage test
passed 20/20 times on tmpfs and 14/20 on disk. Neither test, its timeout nor
the storage code changed.

```sh
cargo +1.95.0 fmt --manifest-path BasisRustServer/Cargo.toml --all -- --check
TMPDIR=/dev/shm cargo +1.95.0 test --locked --manifest-path BasisRustServer/Cargo.toml --workspace --no-fail-fast -j3
cargo +1.95.0 test --locked --manifest-path BasisRustClient/Cargo.toml --workspace -j4
cargo +1.99.0 test --release --locked --manifest-path BasisRustServer/Cargo.toml -p basis-protocol
cargo +1.95.0 clippy --locked --manifest-path BasisRustServer/Cargo.toml -p basis-protocol --all-targets -- -D warnings
```

Build both workspaces with `cargo +1.99.0 build --locked --release`,
selecting `-p basis-server-console` on the server. Use the baseline server
for both clients in the decoder comparison, and use a fresh output directory
for each run. Set `N` to 56 or 96 and `SECONDS_TO_MEASURE` to 8.

```sh
python3 scripts/perf/run-avatar-workload.py --server "$SERVER" --client "$CLIENT" \
  --clients "$N" --additional-avatar-bytes 128 --server-cpus 8-15 --client-cpus 16-21 \
  --port 34696 --health-port 34697 --warmup-seconds 4 --window-seconds "$SECONDS_TO_MEASURE" \
  --output "$OUTPUT"
```

The codec probes, seeded comparison, timing samples, per-run summaries and
interrupted attempts are in the local `captures/BasisRust-bundle-verification.zip`
archive. The archive and binaries are excluded from Git. The commands above
cover the repository tests and loopback workload.

| SHA-256 | Digest |
|---|---|
| Retained bundle module | `67ee5fd710019bc0f1cd45ee7c1fcd2bc91b8202112188755686e68d7b3dd066` |
| Retained client | `7b6f0cc3132f2073eebbaa289b63660adbb8a1ea1b690703a547b4795ec38cef` |
| Combined module | `e097d8a07170463b2158b6ce0ead7f0cc65664b912ead6d4398f851861d43792` |
| Baseline server | `a9e2e15910c0c428aa641f258151b0fbc7e013595868bf128ea7102b0f7b35cf` |
| Combined server | `cdb21cb181add49d08dee917ff43d52b9aa01bd2033ada45a819745dd2acd574` |
| Baseline client | `829748caf67fe716d845182a65ea6b478f72ab8a76e2b982a34a14df4a1a4ab4` |
| Combined client | `e13d1cc74092a961971cc5a8f8e6845a26307066dd711885eeee66a42e796e1a` |
| Server fixture | `ff0a0fed23e39b8b33c765dfc04ecb01e252bb3b77026e469e782079206c710f` |
| Client fixture | `608c21fa2b13eaacda79e96776f65791d204287b33b5517f2aad661e5436e5af` |
| 512 framed outputs | `75c35a206c5342a14862e3f1c87e3779960e21231bc4383803819f083dbf12f9` |
| 1,152 framed outputs | `44d060b1ef98852e36d017a3ae188328ac00b0ce1f9b5ab1e0de64a98b4f288c` |
