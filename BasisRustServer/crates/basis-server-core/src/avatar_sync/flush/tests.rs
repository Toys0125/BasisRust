use super::*;
use std::{
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    thread,
};

#[test]
fn receiver_flush_visits_every_receiver_once_with_bounded_concurrency() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(8)
        .build()
        .unwrap();
    for lanes in [0, 1, 2, 4, 6, 8] {
        for count in [0, 1, 3, 17, 65] {
            let receivers = (0..count).collect::<Vec<_>>();
            let visits = (0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>();
            let active = AtomicUsize::new(0);
            let peak = AtomicUsize::new(0);
            pool.install(|| {
                try_for_each_receiver_flush(&receivers, lanes, |receiver| {
                    let concurrent = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(concurrent, Ordering::SeqCst);
                    visits[*receiver].fetch_add(1, Ordering::SeqCst);
                    thread::yield_now();
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                })
            })
            .unwrap();
            assert!(visits
                .iter()
                .all(|visits| visits.load(Ordering::SeqCst) == 1));
            assert_eq!(active.load(Ordering::SeqCst), 0);
            if lanes > 0 {
                assert!(peak.load(Ordering::SeqCst) <= lanes);
            }
        }
    }
}

#[test]
fn receiver_flush_propagates_transport_failure() {
    for lanes in [0, 1, 2, 4, 6, 8] {
        let visits = AtomicU64::new(0);
        let error = try_for_each_receiver_flush(&[1, 2, 3], lanes, |receiver| {
            visits.fetch_add(1, Ordering::Relaxed);
            if *receiver == 2 {
                anyhow::bail!("send failed");
            }
            Ok(())
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "send failed");
        assert_eq!(visits.load(Ordering::Relaxed), 3);
    }
}

#[tokio::test]
async fn failed_flush_invalidates_delta_baselines_without_replaying_the_sent_prefix() {
    use crate::avatar_sync::{
        tests::{
            connect_avatar_receiver, receiver_build_test_config,
            receiver_build_test_peers_from_ids, register_test_peers,
        },
        AvatarBundleCache, AvatarSyncConfig, ReceiverBuildScratch,
    };
    use basis_protocol::channels;
    use bytes::Bytes;
    use std::time::Duration;

    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (client, session) = connect_avatar_receiver(&transport, &mut events).await;
    let receiver = session.peer_id();
    let sender = receiver ^ 1;
    let config = AvatarSyncConfig {
        enable_delta_compression: true,
        enable_bundle_compression: false,
        ..receiver_build_test_config()
    };
    let system = AvatarSyncSystem::new(config.clone());
    let peers = receiver_build_test_peers_from_ids([receiver, sender], &[]);
    register_test_peers(&system, &peers);
    let cache = AvatarBundleCache::default();
    let ctx = system.test_build_ctx(&peers, &config, &cache, 1000);
    let mut scratch = ReceiverBuildScratch::default();
    let mut batch = ctx
        .test_build(receiver, [0.0; 3], None, &mut scratch)
        .unwrap();
    let row = Arc::clone(system.tracking.get(&receiver).unwrap().value());
    assert_eq!(
        row.lock()
            .senders
            .get(&sender)
            .unwrap()
            .baseline_keyframe_generation,
        1
    );
    let mut expected = batch.sends[0].payload().to_vec();
    if let Some((offset, byte)) = batch.sends[0].interval_patch() {
        expected[offset] = byte;
    }
    // The first frame fits. A second packet larger than any UDP datagram
    // forces an error after the prefix has already been dispatched.
    batch.sends.push(OutboundAvatarSend::Owned {
        sender_id: None,
        channel: channels::PLAYER_AVATAR_HIGH,
        payload: Bytes::from(vec![0; 65_536]),
        patch: None,
    });
    assert!(flush_receiver_groups_parallel(
        transport.dedicated_unreliable_sender().unwrap(),
        vec![(session, batch)],
        &system,
        1,
        #[cfg(target_os = "linux")]
        false,
    )
    .is_err());
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut buffer = [0u8; 2048];
        loop {
            let len = client.recv(&mut buffer).await.unwrap();
            if buffer[..len].ends_with(&expected) {
                break;
            }
        }
    })
    .await
    .expect("the prefix should reach the receiver");
    {
        let row = row.lock();
        let pair = row.senders.get(&sender).unwrap();
        assert_eq!(pair.baseline_keyframe_generation, 0);
        assert_eq!(pair.baseline_quality, u8::MAX);
        assert_eq!(pair.last_seen_generation, 1);
        assert!(row.senders.fast_seen_up_to(sender, 1));
    }
    assert!(ctx
        .test_build(receiver, [0.0; 3], None, &mut scratch)
        .is_none());
    transport.shutdown();
}
