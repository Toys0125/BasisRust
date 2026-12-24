# Sustained voice with 600 walking clients

**The server finishes building avatar packets before sending them.** The Linux overlap experiment let the tick thread send while all assigned builders were busy, exceeding the [automatic worker budget](avatar-tick-pacing.md#automatic-send-workers). We removed the experiment, its `BASIS_AVATAR_OVERLAP_SENDS` switch and the `overlapped_passes` diagnostic column. The server still sizes workers automatically and batches dense voice traffic.

## Why we removed overlap

On 21 December 2026, overlap raised mean avatar delivery from 92.71% to 96.84% over three 35-second runs per build. Both builds passed only one run. Overlap used more CPU and delivered fewer poses in both 90-second comparisons.

| 90-second trial | Server CPU | Poses applied | Voice received |
| --- | ---: | ---: | ---: |
| First, `904fcde` | 65.46% | 93.27% | 99.18% |
| First, overlap | 67.09% | 92.47% | 98.72% |
| Host saturated, `904fcde` | 78.07% | 60.81% | 87.13% |
| Host saturated, overlap | 80.83% | 53.58% | 85.52% |

The saturated overlap run ended with 149 stale peers and 3,834 unapplied deltas. We also discarded a lower UDP segmentation threshold and a shared voice round counter. Neither met the delivery targets.

## Final overload check

On 23 December the observer applied **64.38%** of poses overall and **55.64%** for the lowest peer, below the 98% and 90% targets. The simplified server used 78.91% of four logical CPUs. Clients received 92.33% of expected voice deliveries. The observer ended with zero stale peers and zero unapplied deltas. All 1,000 sampled voice packets matched the source and the sampled streams decoded successfully.

The default build at `f993e36` applied 52.76% of poses at 78.72% CPU. Each build ran once with a different random walk. Windows reported zero idle CPU during sampling, so the difference cannot establish a speedup. **Sustained overload remains unresolved.**

## Reproduce

Use the [walking and voice benchmark](voice-walk-600.md#reproduce) with `--window-seconds 90` and 110-second Opus clips. The Linux loopback test used WSL2 on a Ryzen 7 9800X3D, 600 walking Rust clients, 60 continuous speakers and one observer tracking the other 599 clients. Voice receipt assumes all 599 listeners hear each speaker. Hearing range and window boundaries affect that ratio.
