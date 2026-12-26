use super::{open_client_datagram, test_client};
use crate::avatar::{build_movement_packet, PoseState, ServerAvatarMetadata};
use crate::config::Config;
use crate::shutdown::Shutdown;
use crate::simulation::{cadence_seed, jittered_duration, worker_phase_offset, SpawnLayout};
use crate::transport::parse_packet;
use crate::wire::ready_message;
use basis_protocol::avatar::{read_position, WRITE_POSITION};
use basis_protocol::channels;
use basis_transport::PacketProperty;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time;

#[tokio::test]
async fn movement_waits_for_post_login_metadata_in_both_scheduling_modes() {
    for sync_batching in [false, true] {
        for authenticated in [false, true] {
            let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let client = test_client(0, server.local_addr().unwrap()).await;
            let shutdown = Shutdown::new();
            crate::simulation::movement_workers(
                Arc::new(Mutex::new(vec![client.clone()])),
                shutdown.clone(),
                crate::simulation::CadenceOptions {
                    mixed_avatar_cadence: false,
                    sync_batching,
                    unity_avatar_policy: false,
                    unity_frame_rate: 60,
                    unity_pose_amplitude_radians: 0.0,
                    movement_interval: Duration::from_millis(5),
                    movement_jitter_percent: 0,
                    voice_jitter_percent: 0,
                    allow_position_drift: false,
                    additional_avatar_bytes: 0,
                },
            )
            .await;
            let mut packet = [0u8; 2048];
            assert!(
                time::timeout(Duration::from_millis(50), server.recv(&mut packet))
                    .await
                    .is_err(),
                "movement started before admission: sync_batching={sync_batching}"
            );
            assert_eq!(client.avatar.movement_sequence.load(Ordering::Relaxed), 0);

            // Identity authentication is optional; metadata admits both kinds of server.
            let key = [9u8; 32];
            if authenticated {
                *client.auth.sealed_outbound.lock().unwrap() =
                    Some(basis_transport::OutboundSeal::new(&key));
            }
            *client.metadata_state() = Some(ServerAvatarMetadata {
                sync_interval_ms: 20,
                base_multiplier: 1.0,
                increase_rate: 0.0,
                slowest_send_rate_secs: 2.5,
                uplink_delta_enabled: false,
            });
            let received = time::timeout(Duration::from_secs(1), server.recv(&mut packet)).await;
            shutdown.request();
            let len = received.expect("admitted movement did not start").unwrap();
            let plaintext = if authenticated {
                open_client_datagram(&key, &packet[..len])
            } else {
                packet[..len].to_vec()
            };
            assert_eq!(plaintext[0] & 31, PacketProperty::Unreliable as u8);
            assert_eq!(plaintext[1], channels::PLAYER_AVATAR_HIGH);
            assert_eq!(
                plaintext[2], 0,
                "pre-admission ticks consumed sequence numbers"
            );
        }
    }
}

#[tokio::test]
async fn scene_waits_for_admission_without_delaying_first_send_by_workload_interval() {
    for reliable in [false, true] {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = test_client(0, server.local_addr().unwrap()).await;
        let late_server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let late_client = test_client(1, late_server.local_addr().unwrap()).await;
        let clients = Arc::new(Mutex::new(vec![client.clone(), late_client.clone()]));
        let stop = Shutdown::new();
        let task = tokio::spawn(crate::scene::run(
            clients.clone(),
            stop.clone(),
            Arc::new(crate::scene::SceneSession::new(32, None, 2)),
            Duration::from_secs(60),
            reliable,
        ));
        let mut packet = [0u8; 512];
        assert!(
            time::timeout(Duration::from_millis(30), server.recv(&mut packet))
                .await
                .is_err()
        );

        // Admission without a DID challenge is valid too: metadata is the ready signal,
        // rather than requiring a sealing key from an optional identity exchange.
        *client.metadata_state() = Some(ServerAvatarMetadata {
            sync_interval_ms: 20,
            base_multiplier: 1.0,
            increase_rate: 0.0,
            slowest_send_rate_secs: 2.5,
            uplink_delta_enabled: false,
        });
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut packet))
            .await
            .expect("first scene send waited for the 60-second interval")
            .unwrap();
        let decoded = parse_packet(&packet[..len]).unwrap();
        if reliable {
            assert_eq!(decoded.property, PacketProperty::Channeled);
            assert_eq!(decoded.channel_id, Some(channels::SCENE * 4 + 2));
        } else {
            assert_eq!(decoded.property, PacketProperty::Unreliable);
            assert_eq!(packet[1], channels::SCENE);
        }

        assert!(
            time::timeout(Duration::from_millis(30), late_server.recv(&mut packet))
                .await
                .is_err()
        );
        *late_client.metadata_state() = *client.metadata_state();
        time::timeout(Duration::from_secs(1), late_server.recv(&mut packet))
            .await
            .expect("second admitted client waited for the workload interval")
            .unwrap();

        // A new connection at the same population index gets its own first send,
        // even after the previously observed connections have all sent once.
        let replacement_server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut replacement = test_client(1, replacement_server.local_addr().unwrap()).await;
        Arc::get_mut(&mut replacement)
            .unwrap()
            .transport
            .connect_time = 1;
        *replacement.metadata_state() = *client.metadata_state();
        clients.lock().await[1] = replacement;
        time::timeout(Duration::from_secs(1), replacement_server.recv(&mut packet))
            .await
            .expect("replacement connection waited for the workload interval")
            .unwrap();
        assert!(
            time::timeout(Duration::from_millis(30), server.recv(&mut packet))
                .await
                .is_err(),
            "admission polls advanced the first client's regular send cadence"
        );
        stop.request();
        time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }
}

#[test]
fn colocated_layout_keeps_all_spawn_positions_at_origin() {
    let layout = SpawnLayout::new(10, 100.0).with_no_spread(true);
    for index in [0, 1, 9, 10, 1499] {
        assert_eq!(layout.base_for_client(index), [0.0; 3]);
    }
}

#[test]
fn synchronized_worker_phases_are_evenly_spaced_within_the_interval() {
    let interval = Duration::from_millis(20);
    let offsets: Vec<_> = (0..4)
        .map(|worker| worker_phase_offset(interval, worker, 4))
        .collect();
    assert_eq!(
        offsets,
        [
            Duration::ZERO,
            Duration::from_millis(5),
            Duration::from_millis(10),
            Duration::from_millis(15),
        ]
    );
    assert!(offsets.iter().all(|offset| *offset < interval));
}

#[test]
fn no_spread_movement_suppresses_positional_random_walk() {
    let mut pose = PoseState::new_at([0.0; 3]);
    let start = SystemTime::now();
    for sequence in 0..100 {
        pose.write_movement_datagram(sequence, start, false);
    }
    assert_eq!(pose.position(), [0.0; 3]);
}

#[test]
fn cadence_jitter_is_bounded_and_preserves_long_run_mean() {
    let base = Duration::from_millis(50);
    let mut state = cadence_seed(42, 0x4d4f_5645_4d45_4e54);
    let mut total_us = 0u128;
    for _ in 0..100_000 {
        let interval = jittered_duration(base, 10, &mut state);
        let us = interval.as_micros();
        assert!((45_000..=55_000).contains(&us));
        total_us += us;
    }
    let mean_us = total_us as f64 / 100_000.0;
    assert!((49_900.0..=50_100.0).contains(&mean_us));
}

#[test]
fn high_quality_payload_and_movement_packet_sizes_match() {
    let mut pose = PoseState::new_random();
    let payload = pose.high_quality_payload(0.0);
    assert_eq!(payload.len(), 159);
    assert_eq!(u16::from_le_bytes([payload[103], payload[104]]), 0x4000);
    assert_eq!(&payload[112..117], &[0, 0, 0, 0, 0]);
    assert_eq!(&payload[124..159], &[0; 35]);
    let packet = build_movement_packet(7, &mut pose, SystemTime::now());
    assert_eq!(packet.len(), 160);
    assert_eq!(packet[0], 7);
}

#[test]
fn spawn_layout_offsets_groups_by_spacing() {
    let layout = SpawnLayout::new(3, 1000.0);
    let first = layout.base_for_client(0);
    let same_group = layout.base_for_client(2);
    let next_group = layout.base_for_client(3);
    let later_group = layout.base_for_client(8);

    assert!(first[0].abs() <= 0.25);
    assert!(same_group[0].abs() <= 0.25);
    assert!((999.75..=1000.25).contains(&next_group[0]));
    assert!((1999.75..=2000.25).contains(&later_group[0]));
}

#[test]
fn fixed_spawn_layout_places_exact_groups_in_distance_bands() {
    let layout = SpawnLayout::new(150, 15.0).with_fixed_positions(true);
    for group in 0..4 {
        let first = group * 150;
        assert_eq!(
            layout.base_for_client(first),
            [group as f32 * 15.0, 0.0, 0.0]
        );
        assert_eq!(
            layout.base_for_client(first + 149),
            [group as f32 * 15.0, 0.0, 0.0]
        );
    }
}

#[test]
fn ready_and_unity_poses_use_spawn_base_and_movement_only_offsets_height() {
    let base = [1000.0, 2.0, -3.0];
    let ready = ready_message(&Config::default(), base).unwrap();
    let payload = &ready.local_avatar_sync_message.array;
    let mut pose = PoseState::new_at(base);
    assert_eq!(&pose.unity.current_payload, payload);
    for (actual, expected) in read_position(payload).unwrap().into_iter().zip(base) {
        assert!((actual - expected).abs() < 0.0005);
    }

    let moved = pose.high_quality_payload(std::f32::consts::FRAC_PI_2);
    // Signed 24-bit millimetres for (1000, 2.015, -3).
    assert_eq!(
        &moved[..WRITE_POSITION],
        &[0x40, 0x42, 0x0f, 0xdf, 7, 0, 0x48, 0xf4, 0xff]
    );
    assert_eq!(&moved[WRITE_POSITION..], &payload[WRITE_POSITION..]);
    assert_eq!(pose.position(), base);
}

#[test]
fn sequence_wraps_from_255_to_0() {
    let seq = AtomicU8::new(255);
    assert_eq!(seq.fetch_add(1, Ordering::SeqCst), 255);
    assert_eq!(seq.fetch_add(1, Ordering::SeqCst), 0);
}
