use super::{observer_full_frame, test_client};
use crate::client::{BasisClient, OBSERVER_CANDIDATE_COUNT};
use crate::config::Config;
use crate::observer::AvatarObserver;
use crate::observer_sequence::{ObserverSequence, SequenceDecision};
use crate::observer_session::ObserverSession;
use crate::wire::ready_message;
use basis_protocol::avatar::{encode_avatar_bundle, AvatarBundleItem, BitQuality};
use basis_protocol::avatar_delta::build_delta;
use basis_protocol::channels;
#[cfg(target_os = "linux")]
use basis_transport::PacketProperty;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
#[cfg(target_os = "linux")]
use tokio::time;
use uuid::Uuid;

#[test]
fn avatar_observer_measures_applied_full_delta_and_bundle_gaps() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let mut baseline = vec![0u8; BitQuality::High.payload_len()];
    baseline[..4].copy_from_slice(&0.0f32.to_le_bytes());
    let mut full = vec![1, 0, 1];
    full.extend_from_slice(&baseline);
    observer.observe_channel(
        channels::PLAYER_AVATAR_HIGH,
        &full,
        observer_position,
        start,
    );

    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, BitQuality::High).unwrap();
    let mut delta = vec![3, 1, 0, 2, 1];
    delta.extend_from_slice(&delta_body);
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &delta,
        observer_position,
        start + Duration::from_millis(100),
    );

    let mut bundled_full = vec![1, 0, 3];
    bundled_full.extend_from_slice(&baseline);
    let bundle = encode_avatar_bundle(&[AvatarBundleItem {
        original_channel: channels::PLAYER_AVATAR_HIGH,
        payload: bundled_full,
    }])
    .unwrap();
    observer.observe_channel(
        channels::COMPRESSED_AVATAR_BUNDLE,
        &bundle,
        observer_position,
        start + Duration::from_millis(250),
    );

    let (summary, csv) = observer.summary_and_csv(start + Duration::from_millis(300));
    assert!(
        summary.contains(
            "window_started=true window_ms=300 near_peers=1 expected=1 missing=0 stale_500ms=0"
        ),
        "{summary}"
    );
    assert!(summary.contains("applied_gaps=2 p50_ms=100.00 p95_ms=150.00"));
    assert!(csv.contains("1,3,100.00,150.00"));
    assert!(summary.contains("decode_errors=0 unapplied_deltas=0"));
}

fn server_fanout_delta(peer_id: u16, sequence: u8, base_sequence: u8, body: &[u8]) -> Vec<u8> {
    // BasisServerCore::pre_serialize_delta layout: flags, ID, interval, sequence, base, body.
    let large = peer_id > u8::MAX as u16;
    let mut payload = vec![
        BitQuality::High as u8
            | if large {
                channels::DELTA_HEADER_LARGE_ID
            } else {
                0
            },
    ];
    if large {
        payload.extend_from_slice(&peer_id.to_le_bytes());
    } else {
        payload.push(peer_id as u8);
    }
    payload.extend_from_slice(&[0, sequence, base_sequence]);
    payload.extend_from_slice(body);
    payload
}

#[test]
fn avatar_observer_fanout_delta_handles_large_ids_wrap_bundles_and_reordering() {
    let mut observer = AvatarObserver::new(40.0, 2, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let baseline = vec![0u8; BitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, BitQuality::High).unwrap();

    let (channel, full) = observer_full_frame(7, u8::MAX, &baseline);
    observer.observe_channel(channel, &full, observer_position, start);
    let wrapped_delta = server_fanout_delta(7, 0, u8::MAX, &delta_body);
    let wrapped_bundle = encode_avatar_bundle(&[AvatarBundleItem {
        original_channel: channels::DELTA_AVATAR,
        payload: wrapped_delta,
    }])
    .unwrap();
    observer.observe_channel(
        channels::COMPRESSED_AVATAR_BUNDLE,
        &wrapped_bundle,
        observer_position,
        start + Duration::from_millis(100),
    );
    let old_delta = server_fanout_delta(7, 254, u8::MAX, &delta_body);
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &old_delta,
        observer_position,
        start + Duration::from_millis(150),
    );

    let (channel, large_full) = observer_full_frame(300, 40, &baseline);
    observer.observe_channel(
        channel,
        &large_full,
        observer_position,
        start + Duration::from_millis(200),
    );
    let large_delta = server_fanout_delta(300, 41, 40, &delta_body);
    let large_bundle = encode_avatar_bundle(&[AvatarBundleItem {
        original_channel: channels::DELTA_AVATAR,
        payload: large_delta,
    }])
    .unwrap();
    observer.observe_channel(
        channels::COMPRESSED_AVATAR_BUNDLE,
        &large_bundle,
        observer_position,
        start + Duration::from_millis(300),
    );

    let (summary, csv) = observer.summary_and_csv(start + Duration::from_millis(400));
    assert!(
        summary.contains("near_peers=2 expected=2 missing=0"),
        "{summary}"
    );
    assert!(summary.contains("applied_gaps=2"), "{summary}");
    assert!(
        summary.contains("decode_errors=0 unapplied_deltas=0"),
        "{summary}"
    );
    assert!(csv.contains("accepted_avatar_items,4"), "{csv}");
    assert!(csv.contains("non_newer_sequences,1"), "{csv}");
    assert!(csv.contains("decoded_delta_items,3"), "{csv}");
}

#[test]
fn avatar_observer_marks_missing_baseline_then_recovers_on_keyframe() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let baseline = vec![0u8; BitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, BitQuality::High).unwrap();

    let missing_delta = server_fanout_delta(9, 2, 1, &delta_body);
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &missing_delta,
        observer_position,
        start,
    );
    let (channel, full) = observer_full_frame(9, 1, &baseline);
    observer.observe_channel(
        channel,
        &full,
        observer_position,
        start + Duration::from_millis(50),
    );
    let recovered_delta = server_fanout_delta(9, 2, 1, &delta_body);
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &recovered_delta,
        observer_position,
        start + Duration::from_millis(100),
    );

    let (summary, csv) = observer.summary_and_csv(start + Duration::from_millis(150));
    assert!(
        summary.contains("near_peers=1 expected=1 missing=0"),
        "{summary}"
    );
    assert!(summary.contains("applied_gaps=1"), "{summary}");
    assert!(
        summary.contains("decode_errors=0 unapplied_deltas=1"),
        "{summary}"
    );
    assert!(csv.contains("accepted_avatar_items,2"), "{csv}");
}

#[test]
fn avatar_observer_recovers_across_loss_reordering_wrap_and_window_reset() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let baseline = vec![0u8; BitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, BitQuality::High).unwrap();

    // A delta before any keyframe is rejected as unapplied, then startup recovers on full.
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 2, 1, &delta_body),
        observer_position,
        start,
    );
    let (channel, full) = observer_full_frame(1481, 254, &baseline);
    observer.observe_channel(
        channel,
        &full,
        observer_position,
        start + Duration::from_millis(10),
    );

    // Sequence 255 is deliberately lost. The next keyframe-relative delta wraps to 0.
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 0, 254, &delta_body),
        observer_position,
        start + Duration::from_millis(100),
    );
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 255, 254, &delta_body),
        observer_position,
        start + Duration::from_millis(150),
    );

    // Reset cadence collection while retaining decode state, as the benchmark marker does.
    observer.begin_window(observer_position, start + Duration::from_millis(200));
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 1, 254, &delta_body),
        observer_position,
        start + Duration::from_millis(250),
    );

    // A delta naming a missing keyframe is unapplied; the next full frame restores baseline.
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 2, 77, &delta_body),
        observer_position,
        start + Duration::from_millis(300),
    );
    let (channel, recovered_full) = observer_full_frame(1481, 2, &changed);
    observer.observe_channel(
        channel,
        &recovered_full,
        observer_position,
        start + Duration::from_millis(350),
    );
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &server_fanout_delta(1481, 3, 2, &baseline),
        observer_position,
        start + Duration::from_millis(400),
    );

    let (summary, csv) = observer.summary_and_csv(start + Duration::from_millis(450));
    assert!(
        summary.contains("near_peers=1 expected=1 missing=0"),
        "{summary}"
    );
    assert!(
            summary.contains("applied_full=1 applied_delta=2 malformed=0 decode_errors=0 unapplied_deltas=1 non_newer_sequences=0"),
            "{summary}"
        );
    assert!(csv.contains("non_newer_sequences,0"), "{csv}");
    assert!(csv.contains("1481,3,"), "{csv}");
    assert!(csv.contains("accepted_avatar_items,3"), "{csv}");
    assert_eq!(observer.peers.get(&1481).unwrap().last_sequence, Some(3));
}

#[test]
fn poisoned_observer_disables_measurement_instead_of_exporting_corrupt_csv() {
    let session = ObserverSession::new(AvatarObserver::new(40.0, 1, None, Duration::from_secs(60)));
    // Panic while a collection guard is held, as a failed observer task could do.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _state = session.lock().unwrap();
        panic!("observer failure");
    }));
    assert!(session.lock().is_none());
    assert!(!session.could_own(0));
    assert!(session.lock().is_none());
}

#[tokio::test]
async fn observer_failover_survives_reconnect_without_mixing_cadence_gaps() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let session = Arc::new(ObserverSession::new(AvatarObserver::new(
        40.0,
        1,
        None,
        Duration::from_secs(60),
    )));
    let mut first = test_client(0, server.local_addr().unwrap()).await;
    let mut second = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut first).unwrap().hooks.avatar_observer = Some(session.clone());
    Arc::get_mut(&mut second).unwrap().hooks.avatar_observer = Some(session.clone());
    let baseline = vec![0; BitQuality::High.payload_len()];
    let (channel, full) = observer_full_frame(7, 1, &baseline);
    first.observe_avatar_channel(channel, &full).await;
    second.observe_avatar_channel(channel, &full).await;
    assert_eq!(session.lock().unwrap().observer.accepted_avatar_items, 1);
    first.deactivate();
    // A fresh owner may establish the same byte baseline without dropping it as a duplicate.
    second.observe_avatar_channel(channel, &full).await;
    first.observe_avatar_channel(channel, &full).await;
    let mut replacement = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut replacement)
        .unwrap()
        .transport
        .connect_time = 1;
    Arc::get_mut(&mut replacement)
        .unwrap()
        .hooks
        .avatar_observer = Some(session.clone());
    replacement.observe_avatar_channel(channel, &full).await;
    assert_eq!(session.lock().unwrap().observer.accepted_avatar_items, 2);
    second.deactivate();
    replacement.observe_avatar_channel(channel, &full).await;
    // A delayed deactivation from the old generation cannot release the replacement's lease.
    second.deactivate();
    let state = session.lock().unwrap();
    assert_eq!(state.owner, Some((1, 1)));
    assert_eq!(state.observer.accepted_avatar_items, 3);
    assert_eq!(state.observer.discontinuities, 2);
    assert!(state.observer.peers[&7].near_gaps_micros.is_empty());
    assert!(state
        .observer
        .summary_and_csv(std::time::Instant::now())
        .1
        .contains("discontinuities,2"));
}

#[test]
fn observer_ambiguous_half_range_and_complete_wrap_require_full_resync() {
    for next in [10u8, 138, 150] {
        let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(60));
        let start = std::time::Instant::now();
        let baseline = vec![0; BitQuality::High.payload_len()];
        let (channel, full) = observer_full_frame(7, 10, &baseline);
        observer.observe_channel(channel, &full, [0.0; 3], start);
        let (_, ambiguous) = observer_full_frame(7, 138, &baseline);
        observer.observe_channel(
            channel,
            &ambiguous,
            [0.0; 3],
            start + Duration::from_millis(20),
        );
        assert_eq!(observer.sequence_ambiguities, 1);
        assert_eq!(observer.peers[&7].last_sequence, Some(10));
        let silent = start + Duration::from_secs(3);
        let (_, candidate) = observer_full_frame(7, next, &baseline);
        observer.observe_channel(channel, &candidate, [0.0; 3], silent);
        assert_eq!(
            observer.applied_full_items, 1,
            "one stale/ambiguous full is not enough"
        );
        assert!(observer.peers[&7].baselines.iter().all(Option::is_none));
        let body = build_delta(&baseline, &baseline, BitQuality::High).unwrap();
        observer.observe_channel(
            channels::DELTA_AVATAR,
            &server_fanout_delta(7, next.wrapping_add(1), next, &body),
            [0.0; 3],
            silent + Duration::from_millis(20),
        );
        assert_eq!(observer.applied_delta_items, 0);
        let (_, confirmed) = observer_full_frame(7, next.wrapping_add(1), &baseline);
        observer.observe_channel(
            channel,
            &confirmed,
            [0.0; 3],
            silent + Duration::from_millis(40),
        );
        assert_eq!(observer.sequence_resyncs, 1);
        assert_eq!(observer.discontinuities, 1);
        assert_eq!(observer.peers[&7].last_sequence, Some(next.wrapping_add(1)));
        assert!(observer.peers[&7].near_gaps_micros.is_empty());
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn nonzero_observer_candidate_receives_unreliable_after_connect_accept() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client).unwrap().hooks.avatar_observer = Some(Arc::new(
        ObserverSession::new(AvatarObserver::new(40.0, 1, None, Duration::from_secs(60))),
    ));
    let mut accept = [0u8; 15];
    accept[0] = PacketProperty::ConnectAccept as u8;
    client.handle_packet(&accept).await.unwrap();
    let baseline = vec![0; BitQuality::High.payload_len()];
    let (channel, full) = observer_full_frame(7, 1, &baseline);
    let mut packet = vec![PacketProperty::Unreliable as u8, channel];
    packet.extend_from_slice(&full);
    server
        .send_to(&packet, client.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    let mut bytes = [0; 1024];
    let len = time::timeout(
        Duration::from_secs(1),
        client.transport.socket.recv(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    client.handle_packet(&bytes[..len]).await.unwrap();
    assert_eq!(
        client
            .hooks
            .avatar_observer
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .observer
            .accepted_avatar_items,
        1
    );
}

#[test]
fn observer_resync_accepts_idle_keyframe_confirmation_but_not_a_duplicate() {
    let mut sequence = ObserverSequence::default();
    let start = std::time::Instant::now();
    sequence.applied(start);
    assert_eq!(
        sequence.consider(5, Some(5), true, start + Duration::from_secs(5)),
        SequenceDecision::Pending { began: true }
    );
    assert_eq!(
        sequence.consider(5, Some(5), true, start + Duration::from_secs(6)),
        SequenceDecision::Pending { began: false }
    );
    assert_eq!(
        sequence.consider(6, Some(5), true, start + Duration::from_secs(10)),
        SequenceDecision::Resynced
    );
}

#[test]
fn observer_sequence_metrics_are_scoped_to_measurement_window() {
    let marker = std::env::temp_dir().join(format!("basis-missing-marker-{}", Uuid::new_v4()));
    let mut observer = AvatarObserver::new(40.0, 1, Some(marker), Duration::from_secs(1));
    let start = std::time::Instant::now();
    let baseline = vec![0; BitQuality::High.payload_len()];
    for (seconds, sequence) in [(0, 1), (3, 130), (4, 131)] {
        let (channel, full) = observer_full_frame(7, sequence, &baseline);
        observer.observe_channel(
            channel,
            &full,
            [0.0; 3],
            start + Duration::from_secs(seconds),
        );
    }
    assert_eq!(
        (observer.discontinuities, observer.sequence_resyncs),
        (0, 0)
    );
    observer.begin_window([0.0; 3], start + Duration::from_secs(5));
    observer.mark_discontinuity(start + Duration::from_millis(5500));
    assert_eq!(observer.discontinuities, 1);
    observer.mark_discontinuity(start + Duration::from_secs(7));
    assert_eq!(observer.discontinuities, 1);
    observer.begin_window([0.0; 3], start + Duration::from_secs(8));
    assert_eq!(
        (
            observer.discontinuities,
            observer.sequence_ambiguities,
            observer.sequence_resyncs
        ),
        (0, 0, 0)
    );
}

#[test]
fn observer_post_window_resync_and_handoff_preserve_finished_statistics() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let baseline = vec![0; BitQuality::High.payload_len()];
    for (millis, sequence) in [(0, 1), (900, 2)] {
        let (channel, full) = observer_full_frame(7, sequence, &baseline);
        observer.observe_channel(
            channel,
            &full,
            [0.0; 3],
            start + Duration::from_millis(millis),
        );
    }
    let completed = observer.summary_and_csv(start + Duration::from_secs(1));
    let (channel, full) = observer_full_frame(7, 140, &baseline);
    observer.observe_channel(channel, &full, [0.0; 3], start + Duration::from_secs(3));
    observer.mark_discontinuity(start + Duration::from_secs(4));
    assert_eq!(
        observer.summary_and_csv(start + Duration::from_secs(5)),
        completed
    );
}

#[tokio::test]
async fn observer_candidates_are_bounded_and_reconnect_uses_same_session() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let session = Arc::new(ObserverSession::new(AvatarObserver::new(
        40.0,
        1,
        None,
        Duration::from_secs(60),
    )));
    let config = Config {
        ip: "127.0.0.1".to_string(),
        port: server.local_addr().unwrap().port(),
        observer_session: Some(session.clone()),
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    for index in [0, 2, 3, 2] {
        let client = BasisClient::start(index, &config, ready.clone(), [0.0; 3], true)
            .await
            .unwrap();
        if index < OBSERVER_CANDIDATE_COUNT {
            assert!(Arc::ptr_eq(
                client.hooks.avatar_observer.as_ref().unwrap(),
                &session
            ));
        } else {
            assert!(client.hooks.avatar_observer.is_none());
        }
        assert_eq!(client.transport.local_peer_id, index as i32);
        assert_eq!(client.transport.connection_number, 0);
        client.deactivate();
    }
}

#[test]
fn observer_handoff_segments_nearby_peers_for_different_positions() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(60));
    let start = std::time::Instant::now();
    let baseline = vec![0; BitQuality::High.payload_len()];
    for sequence in [1, 2] {
        let (channel, full) = observer_full_frame(7, sequence, &baseline);
        observer.observe_channel(
            channel,
            &full,
            [0.0; 3],
            start + Duration::from_millis(sequence as u64 * 100),
        );
    }
    observer.mark_discontinuity(start + Duration::from_millis(300));
    let (channel, full) = observer_full_frame(7, 3, &baseline);
    observer.observe_channel(
        channel,
        &full,
        [1000.0, 0.0, 0.0],
        start + Duration::from_millis(400),
    );
    let (summary, csv) = observer.summary_and_csv(start + Duration::from_millis(500));
    assert!(
        summary.contains("near_peers=0 expected=1 missing=1"),
        "{summary}"
    );
    assert_eq!(observer.peers[&7].near_update_count, 0);
    assert!(!observer.peers[&7].was_near);
    assert!(observer.peers[&7].near_gaps_micros.is_empty());
    assert!(csv.contains("near_metrics_scope,current_segment"));
    assert!(csv.contains("near_segment,1"));
    assert!(csv.contains("completed_observer_segment,peer_id,updates"));
    assert!(csv.contains("0,7,2,100.00,100.00,100,false"), "{csv}");
}

#[test]
fn observer_applies_every_five_second_idle_full_heartbeat() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(60));
    let start = std::time::Instant::now();
    let baseline = vec![0; BitQuality::High.payload_len()];
    for sequence in 1..=5 {
        let (channel, full) = observer_full_frame(7, sequence, &baseline);
        observer.observe_channel(
            channel,
            &full,
            [0.0; 3],
            start + Duration::from_secs((sequence - 1) as u64 * 5),
        );
    }
    assert_eq!(observer.applied_full_items, 5);
    assert_eq!(observer.sequence_resyncs, 0);
    assert_eq!(observer.discontinuities, 0);
    assert_eq!(observer.sequence_order_unknown_gaps, 4);
    assert_eq!(observer.peers[&7].near_gaps_micros, vec![5_000_000; 4]);
    assert!(observer
        .summary_and_csv(start + Duration::from_secs(20))
        .1
        .contains("sequence_order_unknown_gaps,4"));
}

#[test]
fn full_frame_after_long_gap_invalidates_other_quality_delta_baselines() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(60));
    let start = std::time::Instant::now();
    let low = vec![0; BitQuality::VeryLow.payload_len()];
    let mut full = vec![7, 0, 1];
    full.extend_from_slice(&low);
    observer.observe_channel(channels::PLAYER_AVATAR_VERY_LOW, &full, [0.0; 3], start);
    assert!(observer.peers[&7].baselines[0].is_some());
    let high = vec![0; BitQuality::High.payload_len()];
    let (channel, full) = observer_full_frame(7, 2, &high);
    observer.observe_channel(channel, &full, [0.0; 3], start + Duration::from_secs(5));
    assert!(observer.peers[&7].baselines[0].is_none());
    let mut delta = vec![0, 7, 0, 3, 1];
    delta.extend_from_slice(&build_delta(&low, &low, BitQuality::VeryLow).unwrap());
    observer.observe_channel(
        channels::DELTA_AVATAR,
        &delta,
        [0.0; 3],
        start + Duration::from_millis(5100),
    );
    assert_eq!(observer.unapplied_deltas, 1);
    assert_eq!(observer.applied_delta_items, 0);
    assert_eq!(observer.peers[&7].last_sequence, Some(2));
}
