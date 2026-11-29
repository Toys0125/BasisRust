# Room-wide voice during avatar movement and image sharing

On a Ryzen 9 5900HX laptop, 100 speakers each sent one 20 ms Opus frame to the other 999 clients. Every client used the standard random walk and sent 128-byte Scene messages at 5 Hz. Eight clients also shared images. Each run started a fresh local server and 1,000 clients, enabled voice after all clients joined, warmed up for 45 seconds, and measured 60 seconds. Clients stayed connected while cached image deliveries finished.

| CPU or scheduling setting | Unique voice delivered | Lowest listener | Voice gap p95, ms¹ | Avatar gap p95, ms² | Scene rejects, window / end | CPU cores, server / clients |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Prior server, 6 Rayon threads | 99.838% | 99.703% | 39 | 125.3 | 0 / 0 | 9.73 / 3.99 |
| 6 server cores | 99.910% | 99.804% | 39 | 117.4 | 0 / 1,158,313 | 9.74 / 4.02 |
| All cores, run 1 | 99.851% | 99.676% | 43 | 119.9 | 0 / 0 | 10.11 / 3.86 |
| Two avatar slices | 99.335% | 98.939% | 38 | 166.6 | 40,922 / 40,922 | 9.16 / 3.98 |
| Thread affinity | 94.380% | 93.051% | 54 | 101.0 | 59,515 / 62,146 | 10.58 / 3.53 |
| All cores, run 2 | 99.863% | 99.749% | 40 | 112.3 | 0 / 0 | 10.10 / 3.86 |

¹ Observer interarrival histogram, rounded down to whole milliseconds. Delivery divides unique receipts on all clients by submitted frames × 999. Each listener's denominator excludes its own transmissions. Out-of-order frames count once. A sampled decode checks payload integrity separately.

² Gaps between applied updates for all 999 remote avatars at one headless observer. Movement ran every 20 ms with 10% jitter and 128 additional avatar bytes. The earlier image-only runs measured 92.9–93.7 ms. [Image-only benchmark](moving-avatar-image-1000.md)

The previous server was revision `a6a4012`. The updated server reuses recipient session checks within each voice batch. The Linux client timestamps each incoming datagram once and counts voice sequences on the shared receive workers. Four workers serviced non-observer load clients. Those clients filtered standalone unreliable traffic unrelated to voice. The avatar observer and image participants used their full receive paths. All runs used eight client Tokio workers, four server Tokio workers, 3 ms Scene batching and a per-recipient Scene queue limit of 1,024.

The six-core server used logical CPUs 0–11. The all-core runs allowed server and clients to use 0–15 with eight server Rayon threads and six voice send workers. The two-slice setting changed only the minimum number of avatar receiver slices on the six-core server. The thread-affinity trial restricted clients to CPUs 8–15, avatar tick workers to 0–9 and other server threads to 6–15. The server used the 250-client PGO profile trained on revision `d17ac78`, before the room-wide voice workload. The all-core runs used server binary SHA-256 `18935e5a106d126785f26db1a5b538954de028ca35f10f1f56ae01ce3702df08` and client binary SHA-256 `c173f7d8c16e79615f17db99e0902d684daf707286841a7a5350cb05023c2858`.

Both all-core runs cleared 99.5% for every listener. They delivered 299,257,501 of 299,702,997 expected frames and 299,114,349 of 299,525,175. Every one of the 99,900 expected speaker/listener pairs received audio. Neither run recorded duplicate, malformed or sequence-ambiguous voice frames. They recorded 43,956 and 45,954 out-of-order frames, respectively. In each run, 1,000 sampled frames from four speakers matched the source and decoded successfully. Linux recorded zero additional UDP receive- or send-buffer errors during both measured windows.

All 999 remote avatars moved at least one meter. The combined workload missed the 100 ms avatar p95 target. At the end of the window, 50 and 301 previously near avatars, respectively, had gone more than 500 ms since their last near update. The observer received 99.955% and 100.000% of its expected Scene messages. Scene admission recorded zero rejects through the cache replay in both runs. Image receivers verified 42.94 MiB during each measurement and completed all 12 live and nine cached deliveries, totaling 105 MiB per run with zero missing chunks or integrity errors.

### Earlier Linux C# comparison

Two v56 C# runs at revision `79aac88` used the same laptop and 100 speakers for 120 seconds. Clients were colocated and stationary. The generator submitted 3,804 frames/s in each run, about 76% of the 5,000 requested. C# delivered 99.60% and 99.40% of those submissions by raw packet count. Observer voice p95 was 159 and 158 ms. Sequence ambiguity prevented a unique-delivery result. The different movement, offered load, client build and image workload limit direct comparison with the runs above.
