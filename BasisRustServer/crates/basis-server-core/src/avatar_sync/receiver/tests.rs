mod cohort;
mod distance;
mod membership;

use super::*;
use crate::avatar_sync::{
    reduction_policy,
    slicing::AVATAR_TICK_INTERVAL_MS,
    tests::{receiver_build_test_config, receiver_build_test_peers_from_ids, register_test_peers},
    AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
};
use basis_protocol::avatar::decode_avatar_bundle;
use basis_transport::UnreliablePacket;
use std::{sync::atomic::AtomicUsize, thread};

#[test]
fn worker_spread_preserves_cohort_boundaries_and_visits_each_receiver_once() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(8)
        .build()
        .unwrap();
    for size in [RECEIVER_BUILD_MIN_BATCH, RECEIVER_COHORT_SIZE] {
        for count in [1, 15, 16, 17, 129, 601] {
            let receivers = (0..count).collect::<Vec<_>>();
            for workers in [1, 2, 3, 5, 8] {
                let jobs = workers.min(receivers.len().div_ceil(size));
                let allocations = AtomicUsize::new(0);
                let active = AtomicUsize::new(0);
                let result = pool.install(|| {
                    let caller = thread::current().id();
                    build_receiver_groups(
                        &receivers,
                        size,
                        jobs,
                        |used: &mut bool, group, out: &mut Vec<usize>| {
                            if !*used {
                                *used = true;
                                allocations.fetch_add(1, Ordering::Relaxed);
                            }
                            if jobs == 1 {
                                assert_eq!(thread::current().id(), caller);
                            }
                            assert!(active.fetch_add(1, Ordering::SeqCst) < jobs);
                            assert_eq!(group[0] % size, 0);
                            assert_eq!(group.len(), size.min(count - group[0]));
                            thread::yield_now();
                            active.fetch_sub(1, Ordering::SeqCst);
                            out.extend_from_slice(group);
                        },
                    )
                });
                assert_eq!(result, receivers);
                assert_eq!(allocations.load(Ordering::Relaxed), jobs);
            }
        }
    }
}

impl AvatarSyncSystem {
    pub(in crate::avatar_sync) fn test_build_ctx<'tick, 'frames>(
        &'tick self,
        peers: &'frames [PeerFrame],
        config: &'tick AvatarSyncConfig,
        cache: &'tick AvatarBundleCache,
        now_ms: u64,
    ) -> ReceiverBuildCtx<'tick, 'frames> {
        ReceiverBuildCtx {
            system: self,
            peers,
            config,
            cache,
            policy: reduction_policy(config),
            now_ms,
            receiver_cycle: 1,
            effective_tick_interval_ms: AVATAR_TICK_INTERVAL_MS,
            offloaded_pairs: None,
            bypass_empty: true,
            sender_generations: None,
            live_snapshot: None,
            templates: None,
        }
    }
}

impl<'frames> ReceiverBuildCtx<'_, 'frames> {
    pub(in crate::avatar_sync) fn test_build(
        &self,
        id: PeerId,
        position: [f32; 3],
        distance_row: Option<DistanceRow<'_>>,
        scratch: &mut ReceiverBuildScratch<'frames>,
    ) -> Option<OutboundAvatarBatch<'frames>> {
        let state = &self.peers.iter().find(|(peer_id, _)| *peer_id == id)?.1;
        self.build(
            ReceiverTarget {
                id,
                position,
                incarnation: state.incarnation,
                wire_budget: AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                distance_row,
            },
            scratch,
        )
    }
}

fn receiver_build_test_peers(changed: &[(PeerId, u64)]) -> Vec<PeerFrame> {
    receiver_build_test_peers_from_ids((1..=8).map(|id| id as PeerId).chain([300]), changed)
}

type AvatarBatchSnapshot = (PeerId, Vec<(u8, Vec<u8>, Option<(usize, u8)>)>);

fn snapshot_avatar_batch(batch: Option<&OutboundAvatarBatch<'_>>) -> Option<AvatarBatchSnapshot> {
    batch.map(|batch| {
        (
            batch.receiver,
            batch
                .sends
                .iter()
                .map(|send| {
                    (
                        send.channel(),
                        send.payload().to_vec(),
                        send.interval_patch(),
                    )
                })
                .collect(),
        )
    })
}

fn build_fresh_and_reused<'a>(
    fresh_system: &AvatarSyncSystem,
    reused_system: &AvatarSyncSystem,
    scratch: &mut ReceiverBuildScratch<'a>,
    config: &AvatarSyncConfig,
    peers: &'a [PeerFrame],
    receiver: PeerId,
    now_ms: u64,
) -> (Option<AvatarBatchSnapshot>, Option<OutboundAvatarBatch<'a>>) {
    let receiver_position = peers
        .iter()
        .find(|(id, _)| *id == receiver)
        .unwrap()
        .1
        .position;
    let bundle_cache = AvatarBundleCache::default();
    let build = |system: &AvatarSyncSystem,
                 scratch: &mut ReceiverBuildScratch<'a>,
                 live_snapshot: Option<&LiveSenderSnapshot<'a>>| {
        ReceiverBuildCtx {
            receiver_cycle: 8,
            live_snapshot,
            ..system.test_build_ctx(peers, config, &bundle_cache, now_ms)
        }
        .test_build(receiver, receiver_position, None, scratch)
    };
    let mut fresh_scratch = ReceiverBuildScratch::default();
    let fresh = build(fresh_system, &mut fresh_scratch, None);
    let live_snapshot = reused_system.live_sender_snapshot(peers);
    let reused = build(reused_system, scratch, Some(&live_snapshot));
    let expected = snapshot_avatar_batch(fresh.as_ref());
    assert_eq!(expected, snapshot_avatar_batch(reused.as_ref()));
    assert!(fresh_scratch.bundle.is_empty());
    assert!(scratch.bundle.is_empty());
    (expected, reused)
}

fn logical_channels(snapshot: &Option<AvatarBatchSnapshot>) -> Vec<u8> {
    snapshot
        .as_ref()
        .into_iter()
        .flat_map(|(_, sends)| sends)
        .flat_map(|(channel, payload, _)| {
            if *channel == channels::COMPRESSED_AVATAR_BUNDLE {
                decode_avatar_bundle(payload)
                    .unwrap()
                    .into_iter()
                    .map(|item| item.original_channel)
                    .collect::<Vec<_>>()
            } else {
                vec![*channel]
            }
        })
        .collect()
}

#[test]
fn receiver_build_scratch_reuse_preserves_output_across_receivers_and_empty_builds() {
    let config = receiver_build_test_config();
    let fresh_system = AvatarSyncSystem::new(config.clone());
    let reused_system = AvatarSyncSystem::new(config.clone());
    let mut scratch = ReceiverBuildScratch::default();
    let base = receiver_build_test_peers(&[]);
    register_test_peers(&fresh_system, &base);
    register_test_peers(&reused_system, &base);

    // Populate for one receiver, then another. Keep the first owned result alive while
    // later calls clear and refill scratch; it must remain unchanged.
    let (initial, held_batch) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        1,
        1_000,
    );
    let held_batch = held_batch.expect("initial receiver sends keyframes");
    assert_eq!(logical_channels(&initial).len(), 8);
    assert!(initial
        .as_ref()
        .unwrap()
        .1
        .iter()
        .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));
    let scratch_ptr = scratch.bundle.as_ptr();

    let (alternate, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        300,
        1_001,
    );
    assert_eq!(logical_channels(&alternate).len(), 8);
    assert_eq!(scratch_ptr, scratch.bundle.as_ptr());

    // An unchanged receiver is empty; the next changed frame repopulates the same vector.
    let (empty, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        1,
        1_002,
    );
    assert!(empty.is_none());

    let four_changed = receiver_build_test_peers(&[(2, 2), (3, 2), (4, 2), (5, 2)]);
    let (boundary, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &four_changed,
        1,
        1_003,
    );
    assert_eq!(logical_channels(&boundary).len(), 4);
    assert!(boundary
        .as_ref()
        .unwrap()
        .1
        .iter()
        .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));

    let three_changed = receiver_build_test_peers(&[(2, 3), (3, 3), (4, 3), (5, 2)]);
    let (fallback, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &three_changed,
        1,
        1_004,
    );
    assert_eq!(logical_channels(&fallback).len(), 3);
    assert!(fallback
        .as_ref()
        .unwrap()
        .1
        .iter()
        .all(|(channel, _, _)| { *channel != channels::COMPRESSED_AVATAR_BUNDLE }));
    assert_eq!(scratch_ptr, scratch.bundle.as_ptr());
    assert_eq!(snapshot_avatar_batch(Some(&held_batch)), initial);
}
