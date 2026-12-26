use super::{loopback_addr, test_peer_state};
use crate::reliable::dispatch::snapshot_active_peers;
use crate::{OrderedAdmissionConfig, TransportHandle};
use basis_protocol::channels;
use dashmap::DashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

#[tokio::test]
#[ignore = "microbenchmark; run explicitly for matched before/after samples"]
async fn ordered_admission_microbench() {
    let (handle, _events, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 4096,
            critical_capacity: 2,
            per_lane: 128,
            per_peer: 256,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let budget = handle
        .ordered_admission
        .read()
        .as_ref()
        .unwrap()
        .budget
        .clone();
    let peers: Vec<_> = (0..64).map(test_peer_state).collect();
    const ITERATIONS: usize = 1_000_000;
    for (label, peer_count) in [("one_peer", 1), ("sixty_four_peers", 64)] {
        for sample in 0..5 {
            let start = Instant::now();
            for index in 0..ITERATIONS {
                let peer = &peers[index % peer_count];
                let channel = (index % 64) as u8;
                drop(budget.reserve(peer, channel).expect("quota available"));
            }
            let ns_per_reservation = start.elapsed().as_nanos() as f64 / ITERATIONS as f64;
            eprintln!("ordered_admission_microbench case={label} sample={sample} ns_per_reservation={ns_per_reservation:.2}");
        }
    }
    handle.shutdown();
}

/// Manual microbenchmark for the peer enumeration cost only. Run with:
/// `cargo test -p basis-transport peer_snapshot_microbench -- --ignored --nocapture`.
/// It does not invoke network sends, callbacks, locks, or full dispatch work.
#[test]
#[ignore = "manual peer snapshot microbenchmark"]
fn peer_snapshot_microbench() {
    use std::hint::black_box;

    const PASSES: usize = 5000;
    const SAMPLES: usize = 6;
    let peers = DashMap::new();
    for id in 0..1000 {
        peers.insert(id, test_peer_state(id));
    }

    println!("{{\"benchmark\":\"peer_snapshot_only\",\"passes_per_sample\":{PASSES},\"samples\":{SAMPLES},\"peer_count\":1000}}");
    for active_count in [0usize, 100, 1000] {
        for peer in peers.iter() {
            peer.value()
                .reliable_active
                .store((*peer.key() as usize) < active_count, Ordering::Release);
        }
        let mut reusable = Vec::with_capacity(1000);
        let mut elapsed_ns = [
            Vec::with_capacity(SAMPLES),
            Vec::with_capacity(SAMPLES),
            Vec::with_capacity(SAMPLES),
        ];
        // Reverse order on alternating rounds to reduce systematic cache/thermal bias.
        for sample in 0..SAMPLES {
            let order = if sample % 2 == 0 {
                [0, 1, 2]
            } else {
                [2, 1, 0]
            };
            for strategy_index in order {
                let start = Instant::now();
                let mut visited = 0usize;
                for _ in 0..PASSES {
                    match strategy_index {
                        0 => {
                            for peer in peers.iter() {
                                if peer.reliable_active.load(Ordering::Acquire) {
                                    visited += 1;
                                }
                            }
                        }
                        1 => {
                            let snapshot = peers
                                .iter()
                                .map(|peer| (*peer.key(), Arc::clone(peer.value())))
                                .collect::<Vec<_>>();
                            visited += snapshot
                                .iter()
                                .filter(|(_, peer)| peer.reliable_active.load(Ordering::Acquire))
                                .count();
                            black_box(snapshot);
                        }
                        _ => {
                            snapshot_active_peers(&peers, &mut reusable);
                            visited += reusable
                                .iter()
                                .filter(|(_, peer)| peer.reliable_active.load(Ordering::Acquire))
                                .count();
                            black_box(&reusable);
                        }
                    }
                }
                assert_eq!(
                    visited,
                    active_count * PASSES,
                    "strategy {strategy_index} changed active-peer work"
                );
                black_box(visited);
                elapsed_ns[strategy_index].push(start.elapsed().as_nanos());
            }
        }
        print!("{{\"active_peers\":{active_count},\"strategies\":[");
        for (strategy_index, strategy) in [
            "main_guard_scan",
            "dc122ac_fresh_all_snapshot",
            "filtered_reused_snapshot",
        ]
        .iter()
        .enumerate()
        {
            if strategy_index > 0 {
                print!(",");
            }
            let clones_per_sample = if strategy_index == 1 {
                1000 * PASSES
            } else if strategy_index == 2 {
                active_count * PASSES
            } else {
                0
            };
            let fresh_vectors_per_sample = if strategy_index == 1 { PASSES } else { 0 };
            print!("{{\"name\":\"{strategy}\",\"passes_per_sample\":{PASSES},\"arc_clones_per_sample\":{clones_per_sample},\"fresh_vectors_per_sample\":{fresh_vectors_per_sample},\"elapsed_ns\":[");
            for (sample, elapsed) in elapsed_ns[strategy_index].iter().enumerate() {
                if sample > 0 {
                    print!(",");
                }
                print!("{elapsed}");
            }
            print!("]}}");
        }
        println!("]}}");
    }
}
