use crate::avatar::{
    build_movement_packet, parse_server_avatar_metadata, shared_receive_handoff_ready,
    unity_interval_tick_due, PoseState, ServerAvatarMetadata,
};
use crate::client::BasisClient;
use crate::config::{
    resolve_relative_to_config, Config, RawConfig, DEFAULT_VOICE_AUDIO_FOLDER,
    DEFAULT_VOICE_FRAME_DURATION_MS, DEFAULT_VOICE_HEARING_DISTANCE,
};
use crate::identity::Identity;
use crate::net::mtu_probe_reply;
use crate::net::{any_local_addr, bind_udp_socket};
use crate::observer::AvatarObserver;
use crate::observer_session::ObserverSession;
use crate::population::{publish_client_batch, replace_client_if_current};
#[cfg(target_os = "linux")]
use crate::receiver::shared_receive_registration_matches;
#[cfg(target_os = "linux")]
use crate::receiver::shared_receiver_mark_reliable;
#[cfg(target_os = "linux")]
use crate::receiver::shared_receiver_process_compact;
#[cfg(target_os = "linux")]
use crate::receiver::shared_receiver_process_merged;
#[cfg(target_os = "linux")]
use crate::receiver::shared_receiver_send_mtu_ok;
use crate::receiver::{ping_bucket_matches, shared_maintenance_loop};
use crate::shutdown::Shutdown;
use crate::simulation::{cadence_seed, jittered_duration, worker_phase_offset, SpawnLayout};
#[cfg(target_os = "linux")]
use crate::transport::LITENETLIB_MAX_MTU;
use crate::transport::{
    parse_packet, MaintenanceOptions, ReliableReceiveState, ReliableSend, PING_INTERVAL_TICKS,
};
#[cfg(unix)]
use crate::voice::VoiceLibrary;
use crate::voice::{
    choose_next_speaker, distance_within, opus_packet_duration_ms, serialize_audio_segment,
    serialize_voice_recipients_large, serialize_voice_recipients_small, voice_speaker_target,
    OggOpusPackets,
};
use crate::wire::{
    avatar_change, build_connection_payload, build_connection_payload_for_version,
    is_v55_version_rejection, ready_message,
};
use basis_protocol::application::NetworkApplication;
use basis_protocol::avatar::{
    encode_avatar_bundle, encode_avatar_network_load_with_version, AvatarBundleItem, BitQuality,
    BitQuality as ProtocolBitQuality,
};
use basis_protocol::avatar_delta::{apply_delta, build_delta};
use basis_protocol::channels;
use basis_protocol::io::{
    NetReader as ProtocolNetReader, NetWriter, NetWriter as ProtocolNetWriter,
};
use basis_protocol::messages::{
    AdditionalAvatarData, BasisDeserialize, BasisSerialize, ClientMetaDataMessage,
    ClientMetaDataMessage as ProtocolClientMetaDataMessage,
};
use basis_protocol::version::{LEGACY_SERVER_VERSION, SERVER_VERSION};
use basis_transport::{
    DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_FRAGMENT_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
    MAX_SEQUENCE, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce, Tag,
};
use ed25519_dalek::Verifier;
use std::collections::{HashMap, HashSet, VecDeque};
#[cfg(unix)]
use std::io::Write;
use std::net::SocketAddr;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};
use tokio::time;
use uuid::Uuid;

use ed25519_dalek::Signature;
use flate2::read::DeflateDecoder;
use std::io::Read;

#[test]
fn connection_payload_propagates_oversized_login_password() {
    let config = Config {
        password: "p".repeat(65536),
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let error = build_connection_payload(&config, &ready, &[7; 32]).unwrap_err();
    assert_eq!(
        error.downcast_ref::<basis_protocol::io::NetWriteError>(),
        Some(&basis_protocol::io::NetWriteError::LengthOverflow {
            length: 65536,
            max: 65535
        })
    );
}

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
                *client.auth.sealed_outbound.lock().unwrap() = Some((key, 0));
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
fn connection_payload_propagates_oversized_avatar_buffer() {
    let config = Config::default();
    let mut ready = ready_message(&config, [0.0; 3]).unwrap();
    ready.client_avatar_change_message.byte_array = vec![0; 65536];
    let error = build_connection_payload(&config, &ready, &[7; 32]).unwrap_err();
    assert_eq!(
        error.downcast_ref::<basis_protocol::io::NetWriteError>(),
        Some(&basis_protocol::io::NetWriteError::LengthOverflow {
            length: 65536,
            max: 65535,
        })
    );
}

#[test]
fn avatar_network_load_propagates_oversized_utf8_fields() {
    let oversized = "é".repeat(32768);
    for (url, password) in [(oversized.as_str(), ""), ("", oversized.as_str())] {
        let error = encode_avatar_network_load_with_version(url, password, "").unwrap_err();
        assert_eq!(
            error.downcast_ref::<basis_protocol::io::NetWriteError>(),
            Some(&basis_protocol::io::NetWriteError::LengthOverflow {
                length: 65536,
                max: 65535
            })
        );
    }
}

#[test]
fn shared_receive_handoff_waits_for_valid_avatar_metadata() {
    // Other reliable channels may arrive before META_DATA. They must not enable the shared
    // receiver, which acknowledges but intentionally discards application payloads.
    assert!(!shared_receive_handoff_ready(false, false));
    assert!(!shared_receive_handoff_ready(true, false));

    // The metadata handler publishes readiness only after successful parsing. A malformed or
    // truncated packet therefore leaves the dedicated handler responsible for retries.
    assert!(parse_server_avatar_metadata(&[]).is_err());
    assert!(!shared_receive_handoff_ready(true, false));

    let mut writer = ProtocolNetWriter::new();
    ProtocolClientMetaDataMessage {
        player_uuid: "test-uuid".to_string(),
        player_display_name: "test".to_string(),
        player_platform: "Headless".to_string(),
    }
    .serialize(&mut writer)
    .unwrap();
    writer.put_i32(20);
    writer.put_i32(1);
    writer.put_f32(0.0);
    writer.put_f32(2.5);
    writer.put_i32(1500);
    writer.put_bytes_with_length(&[]).unwrap();
    writer.put_u16(0);
    writer.put_u8(1);
    assert!(parse_server_avatar_metadata(writer.as_slice()).is_ok());
    assert!(shared_receive_handoff_ready(true, true));
    // Repeated valid META_DATA is harmless and retains eligibility.
    assert!(shared_receive_handoff_ready(true, true));
}

#[test]
fn avatar_observer_measures_applied_full_delta_and_bundle_gaps() {
    let mut observer = AvatarObserver::new(40.0, 1, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let mut baseline = vec![0u8; ProtocolBitQuality::High.payload_len()];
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
    let delta_body = build_delta(&baseline, &changed, ProtocolBitQuality::High).unwrap();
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

pub(super) fn server_fanout_delta(
    peer_id: u16,
    sequence: u8,
    base_sequence: u8,
    body: &[u8],
) -> Vec<u8> {
    // BasisServerCore::pre_serialize_delta layout: flags, ID, interval, sequence, base, body.
    let large = peer_id > u8::MAX as u16;
    let mut payload = vec![
        ProtocolBitQuality::High as u8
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

pub(super) fn observer_full_frame(peer_id: u16, sequence: u8, payload: &[u8]) -> (u8, Vec<u8>) {
    let large = peer_id > u8::MAX as u16;
    let mut full = Vec::with_capacity(payload.len() + if large { 5 } else { 4 });
    if large {
        full.extend_from_slice(&peer_id.to_le_bytes());
    } else {
        full.push(peer_id as u8);
    }
    full.push(0); // server-to-client interval byte
    full.push(sequence);
    full.extend_from_slice(payload);
    (
        if large {
            channels::PLAYER_AVATAR_HIGH_LARGE
        } else {
            channels::PLAYER_AVATAR_HIGH
        },
        full,
    )
}

#[test]
fn avatar_observer_fanout_delta_handles_large_ids_wrap_bundles_and_reordering() {
    let mut observer = AvatarObserver::new(40.0, 2, None, Duration::from_secs(1));
    let start = std::time::Instant::now();
    let observer_position = [0.0; 3];
    let baseline = vec![0u8; ProtocolBitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, ProtocolBitQuality::High).unwrap();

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
    let baseline = vec![0u8; ProtocolBitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, ProtocolBitQuality::High).unwrap();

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
    let baseline = vec![0u8; ProtocolBitQuality::High.payload_len()];
    let mut changed = baseline.clone();
    changed[20] = 1;
    let delta_body = build_delta(&baseline, &changed, ProtocolBitQuality::High).unwrap();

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
fn rust_delta_roundtrips_the_unity_shared_csharp_codec_fixture() {
    // Golden generated by BasisNetworkCore's pure C# High payload and delta codec; see
    // BasisRustClient/testdata/unity-shared-codec-fixture.json and the ignored generator in
    // artifacts/perf-1500/csharp-fixture. This validates codec parity, not a captured Unity pose.
    let fixture = include_str!("../../../testdata/unity-shared-codec-fixture.json");
    let decode_hex = |name: &str| {
        let prefix = format!("\"{name}\": \"");
        let text = fixture
            .lines()
            .find_map(|line| {
                line.trim()
                    .strip_prefix(&prefix)
                    .and_then(|value| value.strip_suffix("\","))
            })
            .expect("fixture hex string");
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect::<Vec<_>>()
    };
    let baseline = decode_hex("keyframe_hex");
    let current = decode_hex("current_hex");
    let csharp_delta = decode_hex("delta_hex");

    let (decoded, body_len) =
        apply_delta(&baseline, &csharp_delta, ProtocolBitQuality::High).unwrap();
    assert_eq!(decoded, current);
    assert_eq!(body_len, csharp_delta.len());
    assert_eq!(
        build_delta(&baseline, &current, ProtocolBitQuality::High).unwrap(),
        csharp_delta,
        "Rust and shared C# sources should emit the same High delta bytes"
    );
}

pub(super) async fn test_client(index: usize, server_addr: SocketAddr) -> Arc<BasisClient> {
    test_client_with_voice_diagnostics(index, server_addr, false).await
}

async fn test_client_with_voice_diagnostics(
    index: usize,
    server_addr: SocketAddr,
    enable_voice_diagnostics: bool,
) -> Arc<BasisClient> {
    let socket = bind_udp_socket(any_local_addr(server_addr)).unwrap();
    socket.connect(server_addr).await.unwrap();
    let mut config = Config::default();
    config.client_settings.voice_window =
        enable_voice_diagnostics.then(|| Arc::new(AtomicBool::new(true)));
    let client = BasisClient::new(
        index,
        &config,
        socket,
        server_addr,
        0,
        [0.0; 3],
        crate::auth::AuthSession::new(x25519_dalek::StaticSecret::from([13u8; 32])),
    );
    client.transport.connected.store(true, Ordering::Release);
    client.transport.in_use.store(true, Ordering::Release);
    Arc::new(client)
}

#[tokio::test]
async fn receive_policy_respects_observers_voice_and_filter_opt_out() {
    use crate::net::ReceivePolicy::{Dedicated, SharedFiltered, SharedUnfiltered};
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    assert_eq!(test_client(0, addr).await.receive_policy(), Dedicated);
    let mut sink = test_client(1, addr).await;
    assert_eq!(
        sink.receive_policy(),
        SharedFiltered {
            receive_voice: false
        }
    );
    let mut voice = test_client_with_voice_diagnostics(2, addr, true).await;
    assert_eq!(
        voice.receive_policy(),
        SharedFiltered {
            receive_voice: true
        }
    );
    for client in [&mut sink, &mut voice] {
        let hooks = &mut Arc::get_mut(client).unwrap().hooks;
        hooks.disable_sink_filter = true;
        assert_eq!(client.receive_policy(), SharedUnfiltered);
        let hooks = &mut Arc::get_mut(client).unwrap().hooks;
        hooks.disable_sink_filter = false;
        hooks.avatar_observer = Some(Arc::new(ObserverSession::new(AvatarObserver::new(
            40.0,
            3,
            None,
            Duration::from_secs(1),
        ))));
        assert_eq!(client.receive_policy(), Dedicated);
    }
}

#[tokio::test]
async fn client_debug_redacts_connection_secrets() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(7, server.local_addr().unwrap()).await;
    *client.auth.sealed_outbound.lock().unwrap() = Some(([237; 32], 19));
    *client.auth.legacy_retry_payload.lock().unwrap() = Some(vec![251; 40]);
    let _held = client.auth.sealed_outbound.lock().unwrap();
    for debug in [format!("{client:?}"), format!("{client:#?}")] {
        assert!(debug.contains("identity: \"<redacted>\""));
        assert!(debug.contains("index: 7"));
        assert!(debug.contains("connection_secret: \"<redacted>\""));
        assert!(debug.contains("sealed_outbound: \"<redacted>\""));
        assert!(debug.contains("legacy_retry_payload: \"<redacted>\""));
        assert!(!debug.contains("13, 13, 13"));
        assert!(!debug.contains("237, 237, 237"));
        assert!(!debug.contains("251, 251, 251"));
    }
}

#[tokio::test]
async fn duplicate_start_preserves_active_connection_state() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    for version in [SERVER_VERSION, LEGACY_SERVER_VERSION] {
        let client = test_client(0, server.local_addr().unwrap()).await;
        let key = [9; 32];
        *client.auth.connection_payload_hash.lock().unwrap() = [71; 32];
        *client.auth.sealed_outbound.lock().unwrap() = Some((key, 19));
        client
            .auth
            .protocol_version
            .store(version, Ordering::Release);
        *client.auth.legacy_retry_payload.lock().unwrap() = Some(vec![42]);
        let error = client
            .start_client(&config, &ready, true)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Call Shutdown First!"));
        assert_eq!(
            *client.auth.connection_payload_hash.lock().unwrap(),
            [71; 32]
        );
        assert_eq!(
            *client.auth.sealed_outbound.lock().unwrap(),
            Some((key, 19))
        );
        assert_eq!(
            client.auth.protocol_version.load(Ordering::Acquire),
            version
        );
        assert_eq!(
            *client.auth.legacy_retry_payload.lock().unwrap(),
            Some(vec![42])
        );
        assert!(client.transport.connected.load(Ordering::Acquire));
        assert!(client.transport.in_use.load(Ordering::Acquire));
        let packet = [PacketProperty::Ping as u8, 0, 0];
        let sealed = client.auth.seal_connected(&packet).unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(sealed[sealed.len() - 8..].try_into().unwrap()),
            20
        );
        assert_eq!(open_client_datagram(&key, &sealed), packet);
        let mut buffer = [0; 32];
        assert!(
            time::timeout(Duration::from_millis(20), server.recv(&mut buffer))
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn reliable_voice_diagnostics_skip_duplicates_on_direct_merged_and_compact_merged() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client_with_voice_diagnostics(0, server_addr, true).await;

    let cases = [
        (DeliveryMethod::ReliableOrdered, 20u16, 1u8),
        (DeliveryMethod::ReliableUnordered, 21u16, 2u8),
        (DeliveryMethod::ReliableOrdered, 22u16, 3u8),
    ];
    for (index, (delivery, transport_sequence, voice_sequence)) in cases.into_iter().enumerate() {
        let channel_id = DeliveryMethod::channel_id(channels::VOICE, delivery);
        let payload = [7, voice_sequence, 0, 0xf8, 0];
        let mut raw = vec![PacketProperty::Channeled as u8];
        raw.extend_from_slice(&transport_sequence.to_le_bytes());
        raw.push(channel_id);
        raw.extend_from_slice(&payload);

        let ingress = match index {
            0 => raw.clone(),
            1 => {
                let mut merged = vec![PacketProperty::Merged as u8];
                merged.extend_from_slice(&(raw.len() as u16).to_le_bytes());
                merged.extend_from_slice(&raw);
                merged
            }
            _ => {
                let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, raw.len() as u8];
                compact.extend_from_slice(&raw);
                compact
            }
        };

        client.handle_packet(&ingress).await.unwrap();
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (index as u64 + 1, 0),
            "new reliable packet should be counted once"
        );

        // Simulate the ACK flush taking the current dirty channel, then replay
        // the exact raw packet. Duplicate rejection must still schedule an ACK.
        client
            .reliable_receive_state()
            .unwrap()
            .take_dirty_channels();
        client.transport.ack_pending.store(false, Ordering::Relaxed);
        client.handle_packet(&ingress).await.unwrap();
        assert!(client.transport.ack_pending.load(Ordering::Relaxed));
        assert_eq!(
            client
                .reliable_receive_state()
                .unwrap()
                .take_dirty_channels(),
            vec![channel_id]
        );
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (index as u64 + 1, 0),
            "transport retransmission should not be counted as another voice receive"
        );
    }
}

#[tokio::test]
async fn reliable_sequenced_acks_latest_once_per_flush_across_direct_and_merged_paths() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client_with_voice_diagnostics(0, server.local_addr().unwrap(), true).await;
    let channel = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
    let frame = |sequence: u8| {
        [
            PacketProperty::Channeled as u8,
            sequence,
            0,
            channel,
            7,
            sequence,
            0,
            0xf8,
            0,
        ]
    };
    client.handle_packet(&frame(1)).await.unwrap();
    let mut classic = vec![PacketProperty::Merged as u8, 9, 0];
    classic.extend_from_slice(&frame(3));
    client.handle_packet(&classic).await.unwrap();
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, 9];
    compact.extend_from_slice(&frame(2));

    for ingress in [None, Some(classic.as_slice()), Some(compact.as_slice())] {
        if let Some(ingress) = ingress {
            client.handle_packet(ingress).await.unwrap();
        }
        assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
        client.flush_acks().await.unwrap();
        let mut buffer = [0; 32];
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buffer[..len], &[PacketProperty::Ack as u8, 3, 0, channel]);
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (2, 0)
        );
    }
}

#[test]
fn reliable_sequenced_wrap_and_independent_channels_match_litenetlib() {
    let mut state = ReliableReceiveState::default();
    let channel = DeliveryMethod::channel_id(4, DeliveryMethod::ReliableSequenced);
    for sequence in [1, MAX_SEQUENCE / 2, MAX_SEQUENCE - 1, 0] {
        assert!(state.mark_reliable(channel, sequence));
    }
    assert!(!state.mark_reliable(channel, MAX_SEQUENCE - 1));
    assert_eq!(state.ack_for_channel(channel), Some((0, vec![])));
    assert!(state.mark_reliable(channel + 4, 5));
    assert_eq!(state.ack_for_channel(channel), Some((0, vec![])));
    assert_eq!(state.ack_for_channel(channel + 4), Some((5, vec![])));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_sink_reliable_sequenced_acks_through_receive_handoff() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let channel = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
    let packet = [PacketProperty::Channeled as u8, 4, 0, channel];
    client.handle_packet(&packet).await.unwrap();
    client
        .reliable_receive_state()
        .unwrap()
        .take_dirty_channels();
    client.transport.ack_pending.store(false, Ordering::Relaxed);

    let mut classic = vec![PacketProperty::Merged as u8, 4, 0];
    classic.extend_from_slice(&packet);
    assert!(
        shared_receiver_process_merged(&client, client.transport.socket.as_raw_fd(), &classic)
            .is_empty()
    );
    assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, 4];
    compact.extend_from_slice(&[PacketProperty::Channeled as u8, 3, 0, channel]);
    assert!(shared_receiver_process_compact(&client, &compact).is_empty());
    assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
    client.flush_acks().await.unwrap();
    let mut buffer = [0; 32];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buffer[..len], &[PacketProperty::Ack as u8, 4, 0, channel]);

    let plain = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::Sequenced);
    shared_receiver_mark_reliable(&client, &[PacketProperty::Channeled as u8, 4, 0, plain]);
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[tokio::test]
async fn ordinary_receive_rejects_nested_merged_containers_before_dispatch() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let initial_drops = client.hooks.packet_diagnostics.snapshot()[4];

    for property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
        // Header connection bits are valid LiteNetLib flags and must not hide
        // the nested property from the container check.
        let nested = [property as u8 | 0x60, 0];
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(nested.len() as u16).to_le_bytes());
        outer.extend_from_slice(&nested);
        client.handle_packet(&outer).await.unwrap();
    }

    // A maliciously deep chain is rejected at its first nested boundary,
    // without recursively walking the packet.
    let mut deep = vec![PacketProperty::Channeled as u8, 0, 0, 0, 0];
    for _ in 0..1000 {
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(deep.len() as u16).to_le_bytes());
        outer.extend_from_slice(&deep);
        deep = outer;
    }
    client.handle_packet(&deep).await.unwrap();
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot()[4] - initial_drops,
        3
    );
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_rejects_nested_merged_containers() {
    use std::os::fd::AsRawFd;

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let initial_drops = client.hooks.packet_diagnostics.snapshot()[4];

    for property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
        let nested = [property as u8 | 0x20, 0];
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(nested.len() as u16).to_le_bytes());
        outer.extend_from_slice(&nested);
        assert!(shared_receiver_process_merged(
            &client,
            client.transport.socket.as_raw_fd(),
            &outer
        )
        .is_empty());
    }
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot()[4] - initial_drops,
        2
    );
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_voice_sink_preserves_standalone_and_merged_voice() {
    use crate::receiver::{shared_receiver_process_compact, shared_receiver_process_merged};
    use std::os::fd::AsRawFd;

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client_with_voice_diagnostics(4, server.local_addr().unwrap(), true).await;
    let addr = (
        "127.0.0.1",
        client.transport.socket.local_addr().unwrap().port(),
    );
    crate::net::configure_load_sink_socket(&client.transport.socket, client.receive_policy())
        .unwrap();
    let bare = [
        PacketProperty::Unreliable as u8,
        channels::VOICE,
        7,
        1,
        0,
        0xf8,
        0,
    ];
    let mut classic = vec![PacketProperty::Merged as u8, bare.len() as u8, 0];
    classic.extend_from_slice(&bare);
    let compact = [
        PacketProperty::CompactMerged as u8,
        channels::VOICE_LARGE,
        6,
        7,
        0,
        2,
        0,
        0xf8,
        0,
    ];
    server
        .send_to(
            &[PacketProperty::Unreliable as u8, channels::AVATAR, 1],
            addr,
        )
        .await
        .unwrap();
    for frame in [bare.as_slice(), classic.as_slice(), compact.as_slice()] {
        server.send_to(frame, addr).await.unwrap();
        let mut buf = [0u8; 32];
        let len = time::timeout(
            Duration::from_secs(1),
            client.transport.socket.recv(&mut buf),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&buf[..len], frame);
        match PacketProperty::from_byte(frame[0]).unwrap() {
            PacketProperty::Merged => {
                assert!(shared_receiver_process_merged(
                    &client,
                    client.transport.socket.as_raw_fd(),
                    frame
                )
                .is_empty())
            }
            PacketProperty::CompactMerged => {
                assert!(shared_receiver_process_compact(&client, frame).is_empty())
            }
            _ => client.handle_packet(frame).await.unwrap(),
        }
    }
    assert_eq!(
        client
            .hooks
            .voice_diagnostics
            .as_ref()
            .unwrap()
            .receive_counts_for_test(7),
        (3, 1)
    );
}

#[tokio::test]
async fn unreliable_voice_repeats_remain_counted() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client_with_voice_diagnostics(0, server_addr, true).await;
    let packet = [
        PacketProperty::Unreliable as u8,
        channels::VOICE,
        7,
        4,
        0,
        0xf8,
        0,
    ];

    client.handle_packet(&packet).await.unwrap();
    client.handle_packet(&packet).await.unwrap();

    assert_eq!(
        client
            .hooks
            .voice_diagnostics
            .as_ref()
            .unwrap()
            .receive_counts_for_test(7),
        (2, 1),
        "unreliable repeats have no transport deduplication and remain observable"
    );
}

#[test]
fn connection_payload_starts_with_v56_application_auth_key_and_ready() {
    let config = Config::default();
    let ready = ready_message(&config, [0.0, 0.0, 0.0]).unwrap();
    let payload = build_connection_payload(&config, &ready, &[7; 32]).unwrap();
    assert_eq!(SERVER_VERSION, 56);
    assert_eq!(&payload[0..2], &SERVER_VERSION.to_le_bytes());
    assert_eq!(payload[2], 1);
    let auth_len = u16::from_le_bytes([payload[3], payload[4]]) as usize;
    assert_eq!(&payload[5..5 + auth_len], b"default_password");
    assert_eq!(
        u16::from_le_bytes([payload[5 + auth_len], payload[6 + auth_len]]),
        32
    );
    assert_eq!(&payload[7 + auth_len..39 + auth_len], &[7; 32]);
    assert!(payload.len() > 39 + auth_len);
}

#[test]
fn v55_connection_payload_omits_ephemeral_key() {
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let payload =
        build_connection_payload_for_version(&config, &ready, &[7; 32], LEGACY_SERVER_VERSION)
            .unwrap();
    let mut reader = ProtocolNetReader::new(&payload);
    assert_eq!(reader.get_u16().unwrap(), 55);
    let application = NetworkApplication::try_read(&mut reader).unwrap();
    assert!(application.matches(&config.company_name, &config.product_name));
    assert_eq!(
        reader.get_bytes_with_length().unwrap(),
        config.password.as_bytes()
    );
    let decoded =
        <basis_protocol::messages::ReadyMessage as BasisDeserialize>::deserialize(&mut reader)
            .unwrap();
    assert_eq!(
        decoded.player_meta_data_message,
        ready.player_meta_data_message
    );
    assert_eq!(
        decoded.client_avatar_change_message.byte_array,
        ready.client_avatar_change_message.byte_array
    );
    assert_eq!(
        decoded.local_avatar_sync_message,
        ready.local_avatar_sync_message
    );
    assert_eq!(reader.remaining(), 0);
}

fn version_rejection(server: u16, client: u16, kind: u8, timestamp: i64) -> Vec<u8> {
    let mut packet = ProtocolNetWriter::new();
    packet.put_u8(PacketProperty::Disconnect as u8);
    packet.put_i64(timestamp);
    packet.put_u32(channels::REJECT_MAGIC);
    packet.put_u8(kind);
    packet.put_u16(server);
    packet.put_u16(client);
    packet.put_string("protocol version mismatch").unwrap();
    packet.into_vec()
}

#[tokio::test]
async fn v56_client_retries_v55_only_on_matching_structured_version_rejection() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.connected.store(false, Ordering::Release);
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    *client.auth.legacy_retry_payload.lock().unwrap() = Some(
        build_connection_payload_for_version(
            &config,
            &ready,
            &client.auth.connection_public,
            LEGACY_SERVER_VERSION,
        )
        .unwrap(),
    );
    let rejection = version_rejection(
        LEGACY_SERVER_VERSION,
        SERVER_VERSION,
        channels::REJECT_KIND_VERSION_MISMATCH,
        client.transport.connect_time,
    );
    assert!(is_v55_version_rejection(&rejection[9..]));
    client.handle_packet(&rejection).await.unwrap();
    assert_eq!(client.auth.protocol_version.load(Ordering::Acquire), 55);
    assert!(client.transport.in_use.load(Ordering::Acquire));
    assert!(client.auth.legacy_retry_payload.lock().unwrap().is_none());
    let mut buffer = [0; 4096];
    let length = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        PacketProperty::from_byte(buffer[0]),
        Some(PacketProperty::ConnectRequest)
    );
    let offset = 18 + buffer[17] as usize;
    let mut reader = ProtocolNetReader::new(&buffer[offset..length]);
    assert_eq!(reader.get_u16().unwrap(), LEGACY_SERVER_VERSION);
    NetworkApplication::try_read(&mut reader).unwrap();
    assert_eq!(
        reader.get_bytes_with_length().unwrap(),
        config.password.as_bytes()
    );
    assert!(
        <basis_protocol::messages::ReadyMessage as BasisDeserialize>::deserialize(&mut reader)
            .is_ok()
    );
    assert_eq!(reader.remaining(), 0);
    // A delayed duplicate rejection cannot send a second request or abort the retry.
    client.handle_packet(&rejection).await.unwrap();
    assert!(client.transport.in_use.load(Ordering::Acquire));
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut buffer))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn v55_fallback_rejects_unrelated_or_malformed_reasons() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.connected.store(false, Ordering::Release);
    let mismatches = [
        version_rejection(
            54,
            SERVER_VERSION,
            channels::REJECT_KIND_VERSION_MISMATCH,
            0,
        ),
        version_rejection(55, 55, channels::REJECT_KIND_VERSION_MISMATCH, 0),
        version_rejection(55, 56, channels::REJECT_KIND_PASSWORD_REJECTED, 0),
        version_rejection(55, 56, channels::REJECT_KIND_VERSION_MISMATCH, 999),
    ];
    for packet in &mismatches {
        assert!(
            !is_v55_version_rejection(&packet[9..])
                || packet[1..9] != client.transport.connect_time.to_le_bytes()
        );
    }
    assert!(!is_v55_version_rejection(&[0, 0, 0]));
    let invalid = version_rejection(55, 56, channels::REJECT_KIND_PASSWORD_REJECTED, 0);
    client.handle_packet(&invalid).await.unwrap();
    assert_eq!(
        client.auth.protocol_version.load(Ordering::Acquire),
        SERVER_VERSION
    );
    assert!(!client.transport.in_use.load(Ordering::Acquire));
}

#[tokio::test]
async fn v55_did_challenge_uses_plaintext_nonce_signature() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client
        .auth
        .protocol_version
        .store(LEGACY_SERVER_VERSION, Ordering::Release);
    let challenge = [21u8; 32];
    let mut payload = NetWriter::new();
    payload.put_bytes_with_length(&challenge).unwrap();
    client
        .handle_channeled(
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered),
            0,
            payload.as_slice(),
        )
        .await
        .unwrap();
    let mut buffer = [0; 256];
    let length = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer[0] & 0x1f, PacketProperty::Channeled as u8);
    assert_eq!(
        buffer[3],
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered)
    );
    let mut reader = ProtocolNetReader::new(&buffer[4..length]);
    let response = basis_protocol::did::DidResponse::deserialize(&mut reader).unwrap();
    assert_eq!(reader.remaining(), 0);
    response
        .verify(&challenge, &client.auth.identity.verifying_key)
        .unwrap();
    assert!(client.auth.sealed_outbound.lock().unwrap().is_none());
}

fn open_client_datagram(key: &[u8; 32], packet: &[u8]) -> Vec<u8> {
    let tag_start = packet.len() - 24;
    let mut nonce = [0u8; 12];
    nonce[..8].copy_from_slice(&packet[packet.len() - 8..]);
    let mut plaintext = packet[..tag_start].to_vec();
    ChaCha20Poly1305::new(key.into())
        .decrypt_in_place_detached(
            Nonce::from_slice(&nonce),
            &packet[..1],
            &mut plaintext[1..],
            Tag::from_slice(&packet[tag_start..tag_start + 16]),
        )
        .unwrap();
    plaintext
}

#[tokio::test]
async fn repeated_v56_challenges_cannot_restart_the_encryption_counter() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let secret = x25519_dalek::StaticSecret::from([42u8; 32]);
    let server_public = x25519_dalek::PublicKey::from(&secret).to_bytes();
    let challenge = |nonce: u8| {
        let mut payload = NetWriter::new();
        payload.put_bytes_with_length(&[nonce; 32]).unwrap();
        payload.put_bytes_with_length(&server_public).unwrap();
        payload.put_bytes_with_length(b"test-server").unwrap();
        payload.into_vec()
    };
    let channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    client
        .handle_channeled(channel, 0, &challenge(21))
        .await
        .unwrap();
    let mut packet = [0u8; 512];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut packet))
        .await
        .unwrap()
        .unwrap();
    let (key, first_counter) = client.auth.sealed_outbound.lock().unwrap().unwrap();
    assert_eq!(first_counter, 1);
    let response = open_client_datagram(&key, &packet[..len]);
    assert_eq!(response[3], channel);
    let pending = client.transport.pending_reliable.lock().await.len();

    // New reliable sequence, same server key, changed nonce: the reported attack.
    client
        .handle_channeled(channel, 1, &challenge(22))
        .await
        .unwrap();
    // Malformed later challenges must also leave the established stream untouched.
    client
        .handle_channeled(channel, 2, b"invalid")
        .await
        .unwrap();
    assert_eq!(
        *client.auth.sealed_outbound.lock().unwrap(),
        Some((key, first_counter))
    );
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        pending
    );
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut packet))
            .await
            .is_err()
    );
    let next = [PacketProperty::Unreliable as u8, channels::SCENE, 9];
    client.send_connected(&next).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        i64::from_le_bytes(packet[len - 8..len].try_into().unwrap()),
        2
    );
    assert_eq!(open_client_datagram(&key, &packet[..len]), next);
}

#[tokio::test]
async fn exhausted_encryption_counter_does_not_fall_back_to_plaintext() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    *client.auth.sealed_outbound.lock().unwrap() = Some(([9; 32], i64::MAX as u64));
    assert!(client
        .send_connected(&[PacketProperty::Ping as u8, 0, 0])
        .await
        .is_err());
    let mut packet = [0; 64];
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut packet))
            .await
            .is_err()
    );
}

#[test]
fn ready_message_includes_configured_additional_avatar_data() {
    let config = Config {
        additional_avatar_bytes: 2,
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let additional = &ready.local_avatar_sync_message.additional_avatar_datas;
    assert_eq!(additional.len(), 1);
    assert_eq!(additional[0].message_index, 0);
    assert_eq!(additional[0].data.len(), 2);
}

#[test]
fn connection_payload_supports_raw_application_names() {
    let config = Config {
        company_name: "Custom Company".to_string(),
        product_name: "Custom Product".to_string(),
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0, 0.0, 0.0]).unwrap();
    let payload = build_connection_payload(&config, &ready, &[7; 32]).unwrap();

    let mut reader = ProtocolNetReader::new(&payload);
    assert_eq!(reader.get_u16().unwrap(), SERVER_VERSION);
    let application = NetworkApplication::try_read(&mut reader).unwrap();
    assert_eq!(application.company_name, "Custom Company");
    assert_eq!(application.product_name, "Custom Product");
    assert_eq!(reader.get_bytes_with_length().unwrap(), b"default_password");
    assert_eq!(reader.get_bytes_with_length().unwrap(), &[7; 32]);
}

#[test]
fn voice_config_defaults_are_disabled_and_conservative() {
    let config = Config::default();
    assert!(!config.voice_enabled);
    assert_eq!(config.voice_audio_folder, "audio");
    assert_eq!(config.voice_speaker_percent, 10);
    assert_eq!(config.voice_hearing_distance, 25.0);
    assert_eq!(config.voice_frame_duration_ms, 20);
}

#[test]
fn config_debug_redacts_passwords_in_parsed_and_runtime_config() {
    let raw = RawConfig {
        password: Some("server-secret".to_string()),
        avatar_password: Some("avatar-secret".to_string()),
        ..RawConfig::default()
    };
    let raw_debug = format!("{raw:?}");
    assert!(raw_debug.contains("<redacted>"));
    assert!(!raw_debug.contains("server-secret"));
    assert!(!raw_debug.contains("avatar-secret"));

    let config = Config {
        password: "server-secret".to_string(),
        avatar_password: "avatar-secret".to_string(),
        ..Config::default()
    };
    let config_debug = format!("{config:?}");
    assert!(config_debug.contains("<redacted>"));
    assert!(!config_debug.contains("server-secret"));
    assert!(!config_debug.contains("avatar-secret"));
}

#[test]
fn voice_config_parses_xml_fields() {
    let raw = quick_xml::de::from_str::<RawConfig>(
        r#"<Configuration>
                <VoiceEnabled>true</VoiceEnabled>
                <VoiceAudioFolder>samples</VoiceAudioFolder>
                <VoiceSpeakerPercent>35</VoiceSpeakerPercent>
                <VoiceHearingDistance>12.5</VoiceHearingDistance>
                <VoiceFrameDurationMs>40</VoiceFrameDurationMs>
            </Configuration>"#,
    )
    .unwrap();
    let config = Config::from_raw(raw, None).unwrap();
    assert!(config.voice_enabled);
    assert_eq!(config.voice_audio_folder, "samples");
    assert_eq!(config.voice_speaker_percent, 35);
    assert_eq!(config.voice_hearing_distance, 12.5);
    assert_eq!(config.voice_frame_duration_ms, 40);
}

#[test]
fn invalid_voice_config_values_fall_back_or_clamp() {
    let config = Config::from_raw(
        RawConfig {
            voice_speaker_percent: Some("250".to_string()),
            voice_hearing_distance: Some("NaN".to_string()),
            voice_frame_duration_ms: Some("0".to_string()),
            ..RawConfig::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(config.voice_speaker_percent, 100);
    assert_eq!(
        config.voice_hearing_distance,
        DEFAULT_VOICE_HEARING_DISTANCE
    );
    assert_eq!(
        config.voice_frame_duration_ms,
        DEFAULT_VOICE_FRAME_DURATION_MS
    );
}

#[test]
fn relative_voice_audio_folder_resolves_from_config_directory() {
    let config_path = if cfg!(windows) {
        Path::new(r"C:\work\BasisRustClient\Config.xml")
    } else {
        Path::new("/work/BasisRustClient/Config.xml")
    };
    let resolved = resolve_relative_to_config(config_path, DEFAULT_VOICE_AUDIO_FOLDER);
    assert!(Path::new(&resolved).ends_with(Path::new("BasisRustClient").join("audio")));

    let voice_path = if cfg!(windows) {
        r"C:\samples\voice"
    } else {
        "/samples/voice"
    };
    let absolute = resolve_relative_to_config(config_path, voice_path);
    assert_eq!(absolute, voice_path);
}

#[test]
fn voice_recipient_serialization_uses_expected_wire_formats() {
    assert_eq!(
        serialize_voice_recipients_small(&[7, 300]),
        vec![2, 7, 0, 44, 1]
    );

    let large = serialize_voice_recipients_large(&[7, 300]);
    assert_eq!(large, vec![2, 0, 7, 0, 44, 1]);
}

#[test]
fn audio_segment_serialization_matches_unity_wire_header() {
    assert_eq!(
        serialize_audio_segment(9, &[0xaa, 0xbb, 0xcc]),
        vec![9, 0, 0xaa, 0xbb, 0xcc]
    );
}

#[test]
fn voice_distance_filter_includes_boundary() {
    assert!(distance_within([0.0, 0.0, 0.0], [25.0, 0.0, 0.0], 25.0));
    assert!(!distance_within([0.0, 0.0, 0.0], [25.01, 0.0, 0.0], 25.0));
}

#[test]
fn ogg_opus_parser_skips_headers_and_extracts_audio_packets() {
    let mut bytes = Vec::new();
    bytes.extend(build_ogg_page(&[
        b"OpusHead".as_slice(),
        b"OpusTags".as_slice(),
        b"abc".as_slice(),
    ]));
    let packets = OggOpusPackets::parse(&bytes).unwrap();
    assert_eq!(packets.packets[0].data, b"abc".to_vec());
}

#[cfg(unix)]
struct FakeVoiceEncoder {
    root: PathBuf,
    audio: PathBuf,
    executable: PathBuf,
    inputs: Vec<PathBuf>,
}

#[cfg(unix)]
impl FakeVoiceEncoder {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("basis-voice-test-{}", Uuid::new_v4()));
        let audio = root.join("audio");
        std::fs::create_dir_all(&audio).unwrap();
        let executable = root.join("ffmpeg");
        // Record each process and output for cancellation checks, and gate completion.
        std::fs::write(
            &executable,
            r#"#!/bin/sh
want_input=0
for argument do
    if [ "$want_input" = 1 ]; then input="$argument"; want_input=0; fi
    if [ "$argument" = '-i' ]; then want_input=1; fi
    output="$argument"
done
: > "$output"
printf '%s\n%s\n' "$$" "$output" > "$input.started"
printf 'out_time=00:00:01.000000\nspeed=1x\nprogress=continue\n'
while [ ! -f "$input.release" ]; do sleep 0.01; done
cat "$input" > "$output"
printf 'out_time=00:00:02.000000\nspeed=2x\nprogress=end\n'
"#,
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
        let inputs = (0..5)
            .map(|index| {
                let input = audio.join(format!("{index}.opus"));
                std::fs::write(&input, build_ogg_page(&[&[0x08, index]])).unwrap();
                input
            })
            .collect();
        Self {
            root,
            audio,
            executable,
            inputs,
        }
    }

    fn started(&self) -> Vec<(i32, PathBuf)> {
        self.inputs
            .iter()
            .filter_map(|input| {
                let marker = std::fs::read_to_string(input.with_extension("opus.started")).ok()?;
                let mut lines = marker.lines();
                Some((lines.next()?.parse().ok()?, PathBuf::from(lines.next()?)))
            })
            .collect()
    }

    async fn wait_for_parallel_jobs(&self) {
        time::timeout(Duration::from_secs(3), async {
            while self.started().len() < 2 {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("two encoders should start before either finishes");
        assert_eq!(
            self.started().len(),
            2,
            "parallel job limit must be respected"
        );
    }
}

#[cfg(unix)]
impl Drop for FakeVoiceEncoder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_runs_in_parallel_and_loads_all_clips() {
    let encoder = FakeVoiceEncoder::new();
    let shutdown = Shutdown::new();
    let load = VoiceLibrary::load_with_options(
        encoder.audio.to_str().unwrap(),
        true,
        20,
        &shutdown,
        &encoder.executable,
        2,
    );
    let release = async {
        encoder.wait_for_parallel_jobs().await;
        for input in &encoder.inputs {
            std::fs::write(input.with_extension("opus.release"), b"").unwrap();
        }
    };
    let (library, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(load, release)
    })
    .await
    .unwrap();
    let library = library.unwrap().unwrap();
    assert_eq!(library.clips.len(), encoder.inputs.len());
    for (clip, input) in library.clips.iter().zip(&encoder.inputs) {
        assert_eq!(&clip.path, input);
        assert_eq!(clip.packets.packets.len(), 1);
    }
    assert_eq!(encoder.started().len(), encoder.inputs.len());
    assert!(encoder.started().iter().all(|(_, output)| !output.exists()));
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_cancellation_kills_active_jobs_and_skips_queue() {
    let encoder = FakeVoiceEncoder::new();
    let shutdown = Shutdown::new();
    let load = VoiceLibrary::load_with_options(
        encoder.audio.to_str().unwrap(),
        true,
        20,
        &shutdown,
        &encoder.executable,
        2,
    );
    let cancel = async {
        encoder.wait_for_parallel_jobs().await;
        shutdown.request();
    };
    let (library, ()) = time::timeout(Duration::from_secs(5), async { tokio::join!(load, cancel) })
        .await
        .unwrap();
    assert!(library.unwrap().is_none());
    let started = encoder.started();
    assert_eq!(
        started.len(),
        2,
        "queued files must not start after cancellation"
    );
    for (pid, output) in started {
        assert!(!output.exists(), "cancelled output should be removed");
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "encoder must be reaped");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn voice_file_loading_keeps_shutdown_responsive_on_one_worker() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let encoder = FakeVoiceEncoder::new();
    let fifo = encoder.root.join("blocked.opus");
    let fifo_path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_path.as_ptr(), 0o600) }, 0);
    let shutdown = Shutdown::new();
    let writer_shutdown = shutdown.clone();
    let ready = Arc::new(Notify::new());
    let writer_ready = ready.clone();
    let writer = std::thread::spawn(move || {
        let mut file = std::fs::OpenOptions::new().write(true).open(&fifo).unwrap();
        writer_ready.notify_one();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !writer_shutdown.is_requested() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        // Always release the reader, including if a regression blocks the async worker.
        file.write_all(&build_ogg_page(&[&[0x08]])).unwrap();
    });
    let fifo = encoder.root.join("blocked.opus");
    let load = OggOpusPackets::load(&fifo, &shutdown);
    let cancel = async {
        ready.notified().await;
        shutdown.request();
    };
    let (result, ()) = tokio::join!(load, cancel);
    writer.join().unwrap();
    assert!(format!("{:#}", result.unwrap_err()).contains("voice audio loading cancelled"));
    assert!(shutdown.is_requested());
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_reports_final_progress_for_short_clips() {
    // Tracing callsite registration in concurrent tests can suppress captured events.
    // Isolate this logging assertion while keeping the subscriber scoped to the test.
    const ISOLATED: &str = "BASIS_VOICE_PROGRESS_TEST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::voice_reencode_reports_final_progress_for_short_clips",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    #[derive(Clone)]
    struct CapturedLog(Arc<StdMutex<Vec<u8>>>);

    impl Write for CapturedLog {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let encoder = FakeVoiceEncoder::new();
    let input = &encoder.inputs[0];
    std::fs::write(input.with_extension("opus.release"), b"").unwrap();
    let captured = CapturedLog(Arc::new(StdMutex::new(Vec::new())));
    let log_writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(move || log_writer.clone())
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    // Other tests may register these callsites without a subscriber before this test runs.
    tracing::callsite::rebuild_interest_cache();
    let shutdown = Shutdown::new();
    let packets = OggOpusPackets::load_reencoded(input, 20, &shutdown, &encoder.executable)
        .await
        .unwrap();
    assert_eq!(packets.packets.len(), 1);
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let expected = format!(
        "voice re-encoding progress {}: audio_time=00:00:02.000000 speed=2x",
        input.display()
    );
    assert!(log.contains(&expected), "{log}");
}

#[test]
fn ogg_opus_parser_reconstructs_packet_across_pages() {
    let mut bytes = Vec::new();
    bytes.extend(build_ogg_page_from_segments(&[255], &[1; 255]));
    bytes.extend(build_ogg_page_from_segments(&[3], &[2, 3, 4]));
    let packets = OggOpusPackets::parse(&bytes).unwrap();
    let mut expected = vec![1; 255];
    expected.extend_from_slice(&[2, 3, 4]);
    assert_eq!(packets.packets[0].data, expected);
}

#[test]
fn ogg_opus_parser_rejects_malformed_pages() {
    assert!(OggOpusPackets::parse(b"not ogg").is_err());
}

#[test]
fn opus_packet_duration_parses_common_frame_sizes() {
    assert_eq!(opus_packet_duration_ms(&[0x08]), Some(20));
    assert_eq!(opus_packet_duration_ms(&[0x10]), Some(40));
    assert_eq!(opus_packet_duration_ms(&[0x18]), Some(60));
    assert_eq!(opus_packet_duration_ms(&[0x09]), Some(40));
    assert_eq!(opus_packet_duration_ms(&[0x0b, 0x03]), Some(60));
    assert_eq!(opus_packet_duration_ms(&[0xf8]), Some(20));
}

#[test]
fn voice_speaker_target_uses_ceil_and_clamping() {
    assert_eq!(voice_speaker_target(250, 10), 25);
    assert_eq!(voice_speaker_target(1, 10), 1);
    assert_eq!(voice_speaker_target(250, 0), 0);
    assert_eq!(voice_speaker_target(3, 250), 3);
}

#[test]
fn eof_replacement_prefers_another_peer_when_available() {
    let connected = [1, 2, 3];
    let active = HashSet::new();
    let avoid = HashSet::from([1]);
    let replacement = choose_next_speaker(&connected, &active, &avoid).unwrap();
    assert_ne!(replacement, 1);
}

#[test]
fn metadata_empty_fields_serialize_as_failure() {
    let mut writer = NetWriter::default();
    ClientMetaDataMessage {
        player_uuid: String::new(),
        player_display_name: String::new(),
        player_platform: String::new(),
    }
    .serialize(&mut writer)
    .unwrap();
    let bytes = writer.into_vec();
    let mut reader = ProtocolNetReader::new(&bytes);
    let decoded = ProtocolClientMetaDataMessage::deserialize(&mut reader).unwrap();
    assert_eq!(decoded.player_uuid, "Failure");
    assert_eq!(decoded.player_display_name, "Failure");
    assert_eq!(decoded.player_platform, "Failure");
}

#[test]
fn avatar_network_load_deflates_raw_len_strings() {
    let encoded =
        encode_avatar_network_load_with_version("http://localhost/avatar", "pw", "").unwrap();
    let mut decoder = DeflateDecoder::new(encoded.as_slice());
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw).unwrap();
    let (url, next) = read_raw_len_string(&raw, 0);
    let (pw, next) = read_raw_len_string(&raw, next);
    let (version_tag, _) = read_raw_len_string(&raw, next);
    assert_eq!(url, "http://localhost/avatar");
    assert_eq!(pw, "pw");
    assert_eq!(version_tag, "");
}

#[test]
fn default_avatar_is_basis_loading_avatar() {
    let config = Config::default();
    let message = avatar_change(&config).unwrap();
    assert_eq!(message.load_mode, 1);

    let mut decoder = DeflateDecoder::new(message.byte_array.as_slice());
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw).unwrap();
    let (url, next) = read_raw_len_string(&raw, 0);
    let (unlock_password, next) = read_raw_len_string(&raw, next);
    let (version_tag, _) = read_raw_len_string(&raw, next);
    assert_eq!(url, "LoadingAvatar");
    assert_eq!(unlock_password, "N/A");
    assert_eq!(version_tag, "");
}

#[test]
fn avatar_change_uses_avatar_password_not_login_password() {
    let config = Config {
        password: "server-login-password".to_string(),
        avatar_password: "avatar-unlock-password".to_string(),
        ..Config::default()
    };
    let message = avatar_change(&config).unwrap();
    let mut decoder = DeflateDecoder::new(message.byte_array.as_slice());
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw).unwrap();
    let (_, next) = read_raw_len_string(&raw, 0);
    let (unlock_password, _) = read_raw_len_string(&raw, next);
    assert_eq!(unlock_password, "avatar-unlock-password");
    assert_ne!(unlock_password, "server-login-password");
}

#[test]
fn unity_frame_accumulator_quantizes_20ms_to_about_50hz_at_60fps() {
    let mut accumulator = 0.0;
    let mut due_frames = Vec::new();
    for frame in 0..300 {
        if unity_interval_tick_due(&mut accumulator, 1.0 / 60.0, 0.020) {
            due_frames.push(frame);
        }
    }
    assert!(
        (249..=250).contains(&due_frames.len()),
        "{} ticks",
        due_frames.len()
    );
    assert!(due_frames
        .windows(2)
        .all(|pair| pair[1] - pair[0] == 1 || pair[1] - pair[0] == 2));
    assert!(due_frames.windows(2).any(|pair| pair[1] - pair[0] == 2));
}

#[test]
fn unity_server_metadata_parser_reads_interval_and_delta_negotiation() {
    let mut writer = ProtocolNetWriter::new();
    ProtocolClientMetaDataMessage {
        player_uuid: "test-uuid".to_string(),
        player_display_name: "test".to_string(),
        player_platform: "Headless".to_string(),
    }
    .serialize(&mut writer)
    .unwrap();
    writer.put_i32(20);
    writer.put_i32(1);
    writer.put_f32(0.0);
    writer.put_f32(2.5);
    writer.put_i32(1500);
    writer.put_bytes_with_length(&[]).unwrap();
    writer.put_u16(0);
    writer.put_u8(1);
    let metadata = parse_server_avatar_metadata(writer.as_slice()).unwrap();
    assert_eq!(metadata.sync_interval_ms, 20);
    assert_eq!(metadata.base_multiplier, 1.0);
    assert_eq!(metadata.increase_rate, 0.0);
    assert_eq!(metadata.slowest_send_rate_secs, 2.5);
    assert!(metadata.uplink_delta_enabled);
}

#[test]
fn unity_policy_emits_high_keyframe_then_decodable_delta_and_periodic_keyframe() {
    let metadata = ServerAvatarMetadata {
        sync_interval_ms: 20,
        base_multiplier: 1.0,
        increase_rate: 0.0,
        slowest_send_rate_secs: 2.5,
        uplink_delta_enabled: true,
    };
    let frame_delta = 1.0 / 60.0;
    let mut pose = PoseState::new_at([0.0; 3]);
    let mut packets = Vec::new();
    for frame in 0..60 {
        let elapsed = (frame + 1) as f64 * frame_delta;
        if let Some(datagram) = pose.write_unity_avatar_datagram(
            frame_delta,
            elapsed,
            metadata,
            false,
            20.0_f32.to_radians(),
        ) {
            packets.push((
                elapsed,
                datagram.to_vec(),
                pose.unity.current_payload.clone(),
            ));
        }
    }
    assert!(packets.len() >= 25, "sent {} packets", packets.len());
    assert_eq!(packets[0].1[1], channels::PLAYER_AVATAR_HIGH);
    assert_eq!(packets[0].1.len(), 3 + BitQuality::High.payload_len());
    let mut baseline = packets[0].1[3..].to_vec();
    let mut baseline_sequence = packets[0].1[2];
    assert!(packets
        .iter()
        .any(|(_, packet, _)| packet[1] == channels::DELTA_AVATAR));
    for (_, packet, expected) in packets.iter().skip(1) {
        if packet[1] == channels::PLAYER_AVATAR_HIGH {
            baseline = packet[3..].to_vec();
            baseline_sequence = packet[2];
            assert_eq!(&baseline, expected);
            continue;
        }
        assert_eq!(packet[1], channels::DELTA_AVATAR);
        assert_eq!(packet[2], ProtocolBitQuality::High as u8);
        assert_eq!(packet[4], baseline_sequence);
        let (reconstructed, _) =
            apply_delta(&baseline, &packet[5..], ProtocolBitQuality::High).unwrap();
        assert_eq!(&reconstructed, expected);
    }
    let later_keyframe = packets
        .iter()
        .find(|(elapsed, packet, _)| packet[1] == channels::PLAYER_AVATAR_HIGH && *elapsed >= 0.53)
        .expect("500ms keyframe deadline should emit a new keyframe");
    assert!(later_keyframe.0 >= 0.53);
}

fn write_packed_bits_reference(
    destination: &mut [u8],
    bit_offset: usize,
    value: u64,
    bit_count: usize,
) {
    for bit in 0..bit_count {
        let offset = bit_offset + bit;
        let mask = 1u8 << (offset & 7);
        if value & (1u64 << bit) == 0 {
            destination[offset >> 3] &= !mask;
        } else {
            destination[offset >> 3] |= mask;
        }
    }
}

#[test]
fn packed_pose_bits_match_reference_at_boundaries_and_preserve_neighbors() {
    let mut state = 0x735a_0f1e_9a63_142b_u64;
    for offset in 0usize..32 {
        for count in 0usize..=64 {
            for pattern in 0..8 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let value = match pattern {
                    0 => 0,
                    1 => u64::MAX,
                    2 => 0xaaaa_aaaa_aaaa_aaaa,
                    3 => 0x5555_5555_5555_5555,
                    _ => state,
                };
                // Exact-end buffers catch writes beyond the requested bit span.
                // Extra bytes and patterned contents catch damaged neighboring fields.
                for extra in [0, 3] {
                    let len = (offset + count).div_ceil(8) + extra;
                    let initial = (0..len)
                        .map(|i| (i as u8).wrapping_mul(37) ^ (pattern as u8).wrapping_mul(53))
                        .collect::<Vec<_>>();
                    let mut expected = initial.clone();
                    let mut actual = initial;
                    write_packed_bits_reference(&mut expected, offset, value, count);
                    crate::avatar::write_packed_bits_lsb(&mut actual, offset, value, count);
                    assert_eq!(
                        actual, expected,
                        "offset={offset} count={count} pattern={pattern}"
                    );
                }
            }
        }
    }
}

/// Isolate the nine unaligned High-quality quaternion writes from pose trigonometry.
/// The old bit loop and production writer receive identical precomputed pose channels.
#[test]
#[ignore]
fn profile_quaternion_packing_cpu() {
    use std::hint::black_box;
    use std::time::Instant;

    type Writer = fn(&mut [u8], usize, u64, usize);
    const PASSES: usize = 512;
    let frames = (0..256)
        .map(|frame| {
            let angles = crate::avatar::unity_synthetic_angles(
                (frame + 1) as f64 / 60.0,
                20.0_f32.to_radians(),
            );
            std::array::from_fn::<_, 9, _>(|slot| {
                let mut q = [0.0; 4];
                q[slot % 3] = (angles[slot + 1] * 0.5).sin();
                q[3] = (angles[slot + 1] * 0.5).cos();
                crate::avatar::encode_high_three_dof_quaternion(q)
            })
        })
        .collect::<Vec<_>>();
    let writers: [(&str, Writer); 2] = [
        ("production", crate::avatar::write_packed_bits_lsb),
        ("bit_loop", write_packed_bits_reference),
    ];
    for frame in &frames {
        let mut expected = vec![0xa5; BitQuality::High.payload_len()];
        let mut actual = expected.clone();
        for (slot, value) in frame.iter().copied().enumerate() {
            write_packed_bits_reference(&mut expected, 72 + slot * 38, value, 38);
            crate::avatar::write_packed_bits_lsb(&mut actual, 72 + slot * 38, value, 38);
        }
        assert_eq!(actual, expected);
    }
    let run = |writer: Writer, passes: usize| {
        // Opaque function pointers give both writers the same call overhead.
        let writer = black_box(writer);
        let mut payload = vec![0xa5; BitQuality::High.payload_len()];
        let started = Instant::now();
        for _ in 0..passes {
            for frame in black_box(&frames) {
                for (slot, value) in frame.iter().copied().enumerate() {
                    writer(&mut payload, 72 + slot * 38, value, 38);
                }
                black_box(payload.as_slice());
            }
        }
        let elapsed_ns = started.elapsed().as_nanos();
        let checksum = payload.iter().fold(0u64, |sum, byte| {
            sum.wrapping_mul(257).wrapping_add(u64::from(*byte))
        });
        (elapsed_ns, checksum)
    };
    for (_, writer) in writers {
        run(writer, 16);
    }
    let mut expected_checksum = None;
    for round in 0..8 {
        let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
        for index in order {
            let (label, writer) = writers[index];
            let (elapsed_ns, checksum) = run(writer, PASSES);
            assert_eq!(*expected_checksum.get_or_insert(checksum), checksum);
            println!("pose_pack variant={label} round={round} poses={} elapsed_ns={elapsed_ns} checksum={checksum}", PASSES * frames.len());
        }
    }
}

#[test]
fn additional_avatar_data_is_sent_on_full_and_delta_avatar_channels() {
    let byte_count = 3;
    let mut ordinary = PoseState::new_at([0.0; 3]);
    let full = ordinary
        .write_movement_datagram_with_additional(7, SystemTime::now(), false, byte_count)
        .to_vec();
    assert_eq!(full[1], channels::PLAYER_AVATAR_HIGH_ADDITIONAL);
    assert_additional_avatar_tail(&full[3 + BitQuality::High.payload_len()..], 7, byte_count);

    let metadata = ServerAvatarMetadata {
        sync_interval_ms: 20,
        base_multiplier: 1.0,
        increase_rate: 0.0,
        slowest_send_rate_secs: 2.5,
        uplink_delta_enabled: true,
    };
    let mut pose = PoseState::new_at([0.0; 3]);
    let mut keyframe = None;
    let mut delta = None;
    for frame in 0..30 {
        let elapsed = (frame + 1) as f64 / 60.0;
        if let Some(packet) = pose.write_unity_avatar_datagram_with_additional(
            1.0 / 60.0,
            elapsed,
            metadata,
            false,
            20.0_f32.to_radians(),
            byte_count,
        ) {
            if packet[1] == channels::PLAYER_AVATAR_HIGH_ADDITIONAL {
                keyframe = Some(packet.to_vec());
            } else if packet[1] == channels::DELTA_AVATAR {
                delta = Some(packet.to_vec());
                break;
            }
        }
    }
    let keyframe = keyframe.expect("Unity policy should begin with an additional-data keyframe");
    assert_additional_avatar_tail(
        &keyframe[3 + BitQuality::High.payload_len()..],
        keyframe[2],
        byte_count,
    );
    let delta = delta.expect("Unity policy should follow its keyframe with a delta");
    assert_ne!(delta[2] & channels::DELTA_HEADER_ADDITIONAL_DATA, 0);
    let (decoded, delta_len) = apply_delta(
        &keyframe[3..3 + BitQuality::High.payload_len()],
        &delta[5..],
        BitQuality::High,
    )
    .unwrap();
    assert_eq!(decoded.len(), BitQuality::High.payload_len());
    assert_additional_avatar_tail(&delta[5 + delta_len..], delta[3], byte_count);
}

fn assert_additional_avatar_tail(bytes: &[u8], sequence: u8, byte_count: u8) {
    let mut reader = ProtocolNetReader::new(bytes);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_u8().unwrap(), 0);
    let data = AdditionalAvatarData::deserialize(&mut reader).unwrap();
    assert_eq!(data.message_index, 0);
    assert_eq!(data.data.len(), byte_count as usize);
    assert_eq!(
        data.data,
        (0..byte_count)
            .map(|offset| sequence.wrapping_add(offset.wrapping_mul(37)))
            .collect::<Vec<_>>()
    );
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn unity_policy_falls_back_to_keyframes_and_honors_forced_rekey() {
    let mut metadata = ServerAvatarMetadata {
        sync_interval_ms: 20,
        base_multiplier: 1.0,
        increase_rate: 0.0,
        slowest_send_rate_secs: 2.5,
        uplink_delta_enabled: false,
    };
    let mut pose = PoseState::new_at([0.0; 3]);
    for frame in 0..8 {
        if let Some(packet) = pose.write_unity_avatar_datagram(
            1.0 / 60.0,
            (frame + 1) as f64 / 60.0,
            metadata,
            false,
            20.0_f32.to_radians(),
        ) {
            assert_eq!(packet[1], channels::PLAYER_AVATAR_HIGH);
        }
    }
    metadata.uplink_delta_enabled = true;
    pose = PoseState::new_at([0.0; 3]);
    let mut first_keyframe = None;
    for frame in 0..4 {
        if let Some(packet) = pose.write_unity_avatar_datagram(
            1.0 / 60.0,
            (frame + 1) as f64 / 60.0,
            metadata,
            false,
            20.0_f32.to_radians(),
        ) {
            first_keyframe = Some(packet.to_vec());
            break;
        }
    }
    assert_eq!(first_keyframe.unwrap()[1], channels::PLAYER_AVATAR_HIGH);
    for frame in 4..7 {
        let packet = pose.write_unity_avatar_datagram(
            1.0 / 60.0,
            (frame + 1) as f64 / 60.0,
            metadata,
            true,
            20.0_f32.to_radians(),
        );
        if let Some(packet) = packet {
            assert_eq!(packet[1], channels::PLAYER_AVATAR_HIGH);
            return;
        }
    }
    panic!("forced rekey did not produce an eligible keyframe");
}

#[test]
fn unity_policy_suppresses_idle_pose_until_five_second_heartbeat() {
    let metadata = ServerAvatarMetadata {
        sync_interval_ms: 20,
        base_multiplier: 1.0,
        increase_rate: 0.0,
        slowest_send_rate_secs: 2.5,
        uplink_delta_enabled: true,
    };
    let mut pose = PoseState::new_at([0.0; 3]);
    let mut send_times = Vec::new();
    for frame in 0..360 {
        let elapsed = (frame + 1) as f64 / 60.0;
        if let Some(datagram) =
            pose.write_unity_avatar_datagram(1.0 / 60.0, elapsed, metadata, false, 0.0)
        {
            send_times.push(elapsed);
            assert_eq!(datagram[1], channels::PLAYER_AVATAR_HIGH);
        }
    }
    assert_eq!(send_times.len(), 2, "heartbeat sends at {:?}", send_times);
    assert!(send_times[1] >= 5.0);
    assert!(send_times[1] - send_times[0] <= 5.1);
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
fn initial_ready_pose_uses_spawn_base() {
    let ready = ready_message(&Config::default(), [1000.0, 2.0, -3.0]).unwrap();
    let payload = &ready.local_avatar_sync_message.array;
    let decode_axis = |bytes: &[u8]| {
        let raw = (bytes[0] as i32) | ((bytes[1] as i32) << 8) | ((bytes[2] as i32) << 16);
        ((raw << 8) >> 8) as f32 * 0.001
    };
    let x = decode_axis(&payload[0..3]);
    let y = decode_axis(&payload[3..6]);
    let z = decode_axis(&payload[6..9]);

    assert!((999.75..=1000.25).contains(&x));
    assert!((1.75..=2.25).contains(&y));
    assert!((-3.25..=-2.75).contains(&z));
}

#[test]
fn sequence_wraps_from_255_to_0() {
    let seq = AtomicU8::new(255);
    assert_eq!(seq.fetch_add(1, Ordering::SeqCst), 255);
    assert_eq!(seq.fetch_add(1, Ordering::SeqCst), 0);
}

#[test]
fn shared_ping_buckets_visit_each_population_once_per_interval() {
    for population in [1, 14, 15, 1000] {
        let mut visits = vec![0usize; population];
        let mut bucket_total = 0;
        for tick in 0..PING_INTERVAL_TICKS {
            let bucket_count = (0..population)
                .filter(|slot| ping_bucket_matches(*slot, tick))
                .count();
            assert!(bucket_count <= population.div_ceil(PING_INTERVAL_TICKS));
            bucket_total += bucket_count;
            for (slot, visits) in visits.iter_mut().enumerate() {
                if ping_bucket_matches(slot, tick) {
                    *visits += 1;
                }
            }
        }
        assert_eq!(bucket_total, population);
        assert!(visits.iter().all(|visits| *visits == 1));
    }
}

#[test]
fn reliable_receive_suppresses_duplicate_sequences() {
    let mut state = ReliableReceiveState::default();
    assert!(!state.mark_new(7, MAX_SEQUENCE));
    assert!(state.take_dirty_channels().is_empty());
    assert!(state.ack_window(7).is_none());
    assert!(state.mark_new(7, 10));
    assert!(!state.mark_new(7, 10));
    assert!(state.mark_new(7, 11));
    assert!(!state.mark_new(7, 11));
}

#[test]
fn reliable_receive_first_packet_after_lost_zero_matches_csharp_window() {
    const CHANNEL: u8 = 74;
    let hex_bytes = |text: &str| {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect::<Vec<_>>()
    };
    let mut state = ReliableReceiveState::default();

    // The Basis C# channel begins with `_remoteWindowStart = 0`. If sequence 0 is lost,
    // the first packet at sequence 1 is still accepted and ACKed with header window 0 and
    // absolute bit 1 set. A sender whose oldest unacknowledged sequence is 0 accepts it.
    assert!(state.mark_new(CHANNEL, 1));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 0);
    assert_eq!(bits[0] & 0b10, 0b10);
    let mut first_ack = vec![PacketProperty::Ack as u8, 0, 0, CHANNEL, 2];
    first_ack.resize(21, 0);
    assert_eq!(
        first_ack,
        hex_bytes("0200004a0200000000000000000000000000000000")
    );

    // Receiving the retransmission of the missing packet must preserve the same window and
    // report both sequences, so both ACK loss and data loss can recover normally.
    assert!(state.mark_new(CHANNEL, 0));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 0);
    assert_eq!(bits[0] & 0b11, 0b11);
    let mut recovered_ack = vec![PacketProperty::Ack as u8, 0, 0, CHANNEL, 3];
    recovered_ack.resize(21, 0);
    assert_eq!(
        recovered_ack,
        hex_bytes("0200004a0300000000000000000000000000000000")
    );

    // A far packet advances the window by one. Sequence 128 aliases bit zero, which is
    // cleared as sequence zero leaves the window and then set again for the newcomer.
    assert!(state.mark_new(CHANNEL, 128));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 1);
    assert_eq!(bits[0] & 0b11, 0b11);
}

#[test]
fn reliable_receive_accepts_32767_to_0_wrap() {
    let mut state = ReliableReceiveState::default();
    // Walk the real initial window through to the sequence-space boundary. LiteNetLib
    // starts at zero; it does not accept 32767 as an isolated first arrival.
    for sequence in 0..MAX_SEQUENCE {
        assert!(state.mark_new(7, sequence));
    }
    assert!(state.mark_new(7, 0));
    assert!(!state.mark_new(7, 0));
    assert_eq!(state.ack_window(7).unwrap().0, MAX_SEQUENCE - 127);
}

#[test]
fn ack_dirty_flag_batches_a_burst_into_one_datagram() {
    const CHANNEL: u8 = 9;
    let mut state = ReliableReceiveState::default();

    // Nothing is owed before anything arrives.
    assert!(state.take_dirty_channels().is_empty());

    for sequence in 0..40u16 {
        assert!(state.mark_new(CHANNEL, sequence));
    }
    // Forty received packets owe exactly one ACK, not forty.
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);
    // And the flag is cleared, so a clean pass sends nothing.
    assert!(state.take_dirty_channels().is_empty());
}

#[test]
fn ack_dirty_flag_rearms_on_retransmit_but_not_on_too_old() {
    const CHANNEL: u8 = 9;
    let mut state = ReliableReceiveState::default();
    for sequence in 0..8u16 {
        state.mark_new(CHANNEL, sequence);
    }
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);

    // A duplicate must re-arm: the sender only stops resending once it hears about that
    // packet, so swallowing the ACK here would strand it.
    assert!(!state.mark_new(CHANNEL, 3));
    assert_eq!(
        state.take_dirty_channels(),
        vec![CHANNEL],
        "a retransmit owes an ACK even though nothing new was recorded"
    );

    // A packet from beyond the window slides it, as the C# does, and is acknowledged.
    assert!(state.mark_new(CHANNEL, 200));
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);
    assert_eq!(
        state
            .ack_window(CHANNEL)
            .expect("channel has seen packets")
            .0,
        73,
        "200 slides the window to 200 - 128 + 1"
    );

    // Now a packet below that window is too old. LiteNetLib drops it *without*
    // acknowledging, and it must not re-arm either -- acking here would alias an in-window
    // sequence and falsely release it at the sender.
    assert!(!state.mark_new(CHANNEL, 10));
    assert!(
        state.take_dirty_channels().is_empty(),
        "a too-old packet owes no ACK"
    );
    let (window_start, bits) = state.ack_window(CHANNEL).expect("channel has seen packets");
    assert_eq!(window_start, 73);
    let acked: Vec<u16> = (0..DEFAULT_WINDOW_SIZE as u16)
        .filter(|s| {
            let index = *s as usize % DEFAULT_WINDOW_SIZE;
            bits[index / 8] & (1 << (index % 8)) != 0
        })
        .collect();
    let newcomer = 200u16 % DEFAULT_WINDOW_SIZE as u16;
    assert!(
        acked.contains(&72) && acked.contains(&newcomer),
        "bits stay absolute: the newcomer is acknowledged at its own index (acked={acked:?})"
    );
    assert!(
        !acked.contains(&10),
        "the rejected too-old packet must have set no bit"
    );
}

#[test]
fn batching_does_not_change_the_bytes_on_the_wire() {
    const CHANNEL: u8 = 4;
    // What the pre-batching client sent: one full window per received packet, built from the
    // state as it stood at that moment.
    let mut eager = ReliableReceiveState::default();
    let mut eager_acks = Vec::new();
    for sequence in 0..12u16 {
        eager.mark_new(CHANNEL, sequence);
        if let Some(window) = eager.ack_window(CHANNEL) {
            eager_acks.push(window);
        }
    }

    // What the batched client sends: one window for the whole burst.
    let mut batched = ReliableReceiveState::default();
    for sequence in 0..12u16 {
        batched.mark_new(CHANNEL, sequence);
    }
    let batched_acks: Vec<_> = batched
        .take_dirty_channels()
        .into_iter()
        .filter_map(|channel| batched.ack_window(channel))
        .collect();

    assert_eq!(batched_acks.len(), 1, "a burst owes a single ACK");
    assert_eq!(
        &batched_acks[0],
        eager_acks.last().expect("at least one eager ack"),
        "batching must not change the final window; only how many datagrams carry it \
             ({} eager vs {} batched)",
        eager_acks.len(),
        batched_acks.len()
    );
}

#[tokio::test]
async fn reliable_sequences_are_independent_per_channel() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let first_channel = 1;
    let second_channel = 2;
    client
        .send_reliable_ordered(first_channel, b"first")
        .await
        .unwrap();
    client
        .send_reliable_ordered(second_channel, b"second")
        .await
        .unwrap();

    let mut datagrams = Vec::new();
    for _ in 0..2 {
        let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        datagrams.push(buffer[..len].to_vec());
    }
    let mut sequences = HashMap::new();
    for datagram in datagrams {
        let packet = parse_packet(&datagram).unwrap();
        sequences.insert(packet.channel_id.unwrap(), packet.sequence.unwrap());
    }
    assert_eq!(
        sequences.get(&DeliveryMethod::channel_id(
            first_channel,
            DeliveryMethod::ReliableOrdered,
        )),
        Some(&0)
    );
    assert_eq!(
        sequences.get(&DeliveryMethod::channel_id(
            second_channel,
            DeliveryMethod::ReliableOrdered,
        )),
        Some(&0)
    );
}

#[tokio::test]
async fn reliable_packets_are_enqueued_before_first_datagram() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let pending_guard = client.transport.pending_reliable.lock().await;
    let sending = {
        let client = client.clone();
        tokio::spawn(async move { client.send_reliable_ordered(1, b"queued").await })
    };
    tokio::task::yield_now().await;

    let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut buffer))
            .await
            .is_err()
    );

    drop(pending_guard);
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    sending.await.unwrap().unwrap();
    assert_eq!(parse_packet(&buffer[..len]).unwrap().payload, b"queued");
}

#[tokio::test]
async fn shared_maintenance_loop_actually_flushes_pending_acks() {
    // Regression test for a batching change that passed every unit test while being entirely
    // dead: the flush was added to the per-client `maintenance_loop`, but shared maintenance
    // defaults on, so that loop never spawns and nothing was ever sent. The symptom was a
    // server that queued 32M reliable messages with 915 peers attached and `acks_in=37`.
    //
    // This drives the loop that actually runs, so a flush added to the wrong one fails here.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.in_use.store(true, Ordering::Relaxed);

    // A received reliable packet arms its channel, exactly as `handle_channeled` does.
    assert!(client
        .transport
        .received_reliable
        .lock()
        .expect("receive state mutex poisoned")
        .mark_new(9, 0));
    client.transport.ack_pending.store(true, Ordering::Relaxed);

    let clients = Arc::new(Mutex::new(vec![Arc::clone(&client)]));
    let refresh = Arc::new(Notify::new());
    let shutdown = Shutdown::new();
    let task = tokio::spawn({
        let clients = Arc::clone(&clients);
        let refresh = Arc::clone(&refresh);
        let shutdown = shutdown.clone();
        async move { shared_maintenance_loop(clients, refresh, shutdown).await }
    });

    let mut buffer = [0u8; 2048];
    let len = time::timeout(Duration::from_secs(2), server.recv(&mut buffer))
        .await
        .expect("shared maintenance must flush the armed ACK")
        .unwrap();
    assert_eq!(
        buffer[0] & 0x1f,
        PacketProperty::Ack as u8,
        "an ACK, not something else"
    );
    assert_eq!(
        len,
        LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2,
        "a full LiteNetLib ACK window: 4-byte header plus 17 bytes of bits"
    );
    assert_eq!(buffer[3], 9, "the armed channel's id");
    assert_eq!(
        u16::from_le_bytes([buffer[1], buffer[2]]),
        0,
        "window start"
    );
    assert_eq!(
        buffer[4] & 1,
        1,
        "sequence 0 acknowledged at its absolute bit"
    );

    // The flag is cleared, so an unchanged window is not re-sent. That is the whole point of
    // batching: one datagram per change, not one per tick.
    assert!(
        time::timeout(Duration::from_millis(120), server.recv(&mut buffer))
            .await
            .is_err(),
        "an unchanged ACK window must not be re-sent"
    );

    shutdown.request();
    refresh.notify_one();
    let _ = time::timeout(Duration::from_secs(1), task).await;
}

fn mtu_probe_fixture(mtu: usize, connection_number: u8) -> Vec<u8> {
    let mut packet = vec![0u8; mtu];
    packet[0] = PacketProperty::MtuCheck as u8 | (connection_number << 5);
    packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
    packet[5..13].copy_from_slice(&0x0123_4567_89ab_cdefu64.to_le_bytes());
    packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
    packet
}

#[test]
fn windows_mtu_reply_validates_probe_and_preserves_all_bytes_except_property() {
    for mtu in [1024, 1164, 1392, 1404, 1424, 1432] {
        let probe = mtu_probe_fixture(mtu, 2);
        let mut expected = probe.clone();
        expected[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        assert_eq!(mtu_probe_reply(&probe, 2), Some(expected));
        assert_eq!(probe[0], PacketProperty::MtuCheck as u8 | (2 << 5));
    }
    let probe = mtu_probe_fixture(1164, 2);
    for offset in [1, 13, probe.len() - 1] {
        let mut invalid = probe.clone();
        invalid[offset] ^= 1;
        assert!(mtu_probe_reply(&invalid, 2).is_none());
    }
    assert!(mtu_probe_reply(&probe, 1).is_none());
    for length in [0, 1, 13, 1023, 1433] {
        assert!(mtu_probe_reply(&vec![0; length], 2).is_none());
    }
    for mtu in [1023, 1433] {
        assert!(mtu_probe_reply(&mtu_probe_fixture(mtu, 2), 2).is_none());
    }
    for property in [
        PacketProperty::MtuOk as u8,
        PacketProperty::MtuCheck as u8 | 0x80,
    ] {
        let mut invalid = probe.clone();
        invalid[0] = property | (2 << 5);
        assert!(mtu_probe_reply(&invalid, 2).is_none());
    }
}

#[tokio::test]
async fn receive_handler_echoes_valid_mtu_probe_to_connected_server() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let mut received = [0u8; 2048];
    let mut invalid = mtu_probe_fixture(1164, 2);
    invalid[13] = 1;
    client.handle_packet(&invalid).await.unwrap();
    client
        .handle_packet(&mtu_probe_fixture(1164, 1))
        .await
        .unwrap();
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut received))
            .await
            .is_err()
    );
    for mtu in [1024, 1164, 1392, 1404, 1424, 1432] {
        let probe = mtu_probe_fixture(mtu, 2);
        client.handle_packet(&probe).await.unwrap();
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, mtu);
        assert_eq!(&received[..len], mtu_probe_reply(&probe, 2).unwrap());
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receiver_echoes_only_valid_mtu_probe() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let fd = client.transport.socket.as_raw_fd();
    let make_probe = |mtu: usize| {
        let mut packet = vec![0u8; mtu];
        packet[0] = PacketProperty::MtuCheck as u8 | (2 << 5);
        packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet[5..13].copy_from_slice(&0x0123_4567_89ab_cdefu64.to_le_bytes());
        packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet
    };
    let probe = make_probe(1164);

    let mut bad_size = probe.clone();
    bad_size[1] ^= 1;
    let mut bad_trailer = probe.clone();
    bad_trailer[probe.len() - 1] ^= 1;
    let mut bad_padding = probe.clone();
    bad_padding[13] = 1;
    let mut bad_connection = probe.clone();
    bad_connection[0] = PacketProperty::MtuCheck as u8 | (1 << 5);
    for mut invalid in [
        bad_size,
        bad_trailer,
        bad_padding,
        bad_connection,
        make_probe(LITENETLIB_INITIAL_MTU - 1),
        make_probe(LITENETLIB_MAX_MTU + 1),
    ] {
        shared_receiver_send_mtu_ok(&client, fd, &mut invalid);
    }
    let mut received = [0u8; 2048];
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut received))
            .await
            .is_err()
    );

    for mtu in [LITENETLIB_INITIAL_MTU, 1164, LITENETLIB_MAX_MTU] {
        let mut probe = make_probe(mtu);
        let mut expected = probe.clone();
        expected[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        shared_receiver_send_mtu_ok(&client, fd, &mut probe);
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, mtu);
        assert_eq!(&received[..len], expected);
    }
}

#[tokio::test]
async fn post_login_control_replies_share_the_encrypted_counter_stream() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let key = [9u8; 32];
    *client.auth.sealed_outbound.lock().unwrap() = Some((key, 7));
    let probe = mtu_probe_fixture(1392, 2);
    let expected = mtu_probe_reply(&probe, 2).unwrap();
    let mut received = [0u8; 2048];

    // The async handler used on Windows and by per-client receive loops.
    client.handle_packet(&probe).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(len, probe.len() + 24);
    assert_eq!(
        i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
        8
    );
    assert_eq!(open_client_datagram(&key, &received[..len]), expected);

    #[cfg(target_os = "linux")]
    {
        let fd = client.transport.socket.as_raw_fd();
        shared_receiver_send_mtu_ok(&client, fd, &mut probe.clone());
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, probe.len() + 24);
        assert_eq!(
            i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
            9
        );
        assert_eq!(open_client_datagram(&key, &received[..len]), expected);

        crate::receiver::shared_receiver_send_pong(
            &client,
            fd,
            PacketProperty::Ping as u8 | (2 << 5),
            3,
        );
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
            10
        );
        let pong = open_client_datagram(&key, &received[..len]);
        assert_eq!(pong.len(), 11);
        assert_eq!(&pong[..3], &[PacketProperty::Pong as u8 | (2 << 5), 3, 0]);
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_keeps_one_reliable_window_across_merged_and_compact_packets() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    // The shared epoll fast path handles Merged and CompactMerged reliably, updating
    // the same persistent window while discarding application payload for load sinks.
    let seq1 = vec![PacketProperty::Channeled as u8, 1, 0, channel_id, 0];
    shared_receiver_mark_reliable(&client, &seq1);
    let seq2 = vec![PacketProperty::Channeled as u8, 2, 0, channel_id, 0];
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(seq2.len() as u16).to_le_bytes());
    merged.extend_from_slice(&seq2);
    assert!(
        shared_receiver_process_merged(&client, client.transport.socket.as_raw_fd(), &merged)
            .is_empty()
    );
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));

    // Compact unreliable-only traffic remains allocation-free and produces no handoff.
    let compact_unreliable = [
        PacketProperty::CompactMerged as u8,
        channels::PLAYER_AVATAR_HIGH,
        1,
        7,
    ];
    assert!(shared_receiver_process_compact(&client, &compact_unreliable).is_empty());

    // A CompactMerged raw SCENE packet participates in the same ACK bitmap.
    let scene_channel =
        DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    let seq3 = vec![PacketProperty::Channeled as u8, 3, 0, scene_channel, 0];
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, seq3.len() as u8];
    compact.extend_from_slice(&seq3);
    assert!(shared_receiver_process_compact(&client, &compact).is_empty());

    let clients = Arc::new(Mutex::new(vec![Arc::clone(&client)]));
    let refresh = Arc::new(Notify::new());
    let shutdown = Shutdown::new();
    let task = tokio::spawn({
        let clients = Arc::clone(&clients);
        let refresh = Arc::clone(&refresh);
        let shutdown = shutdown.clone();
        async move { shared_maintenance_loop(clients, refresh, shutdown).await }
    });

    // The persistent window flushes header 0 with bits 1, 2 and 3 after the shared
    // maintenance tick, even though sequence zero has not arrived yet.
    let mut buffer = [0u8; 2048];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert_eq!(
        u16::from_le_bytes([buffer[1], buffer[2]]),
        0,
        "the C# receive window remains anchored at zero after losing sequence zero"
    );
    assert_eq!(buffer[3], channel_id);
    assert_eq!(buffer[4] & 0b110, 0b110);

    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert_eq!(buffer[3], scene_channel);
    assert_eq!(buffer[4] & 0b1000, 0b1000);

    // A duplicate CompactMerged packet is ACKed from the accumulated window.
    assert!(shared_receiver_process_compact(&client, &compact).is_empty());
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));
    client.transport.ack_pending.store(false, Ordering::Relaxed);
    client.flush_acks().await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut buffer))
            .await
            .is_err(),
        "discardable reliable payloads must never reach application dispatch"
    );

    shutdown.request();
    refresh.notify_one();
    let _ = time::timeout(Duration::from_secs(1), task).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_hands_critical_reliable_packets_to_normal_dispatch() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;

    let mut metadata = ProtocolNetWriter::new();
    ProtocolClientMetaDataMessage {
        player_uuid: "test-uuid".to_string(),
        player_display_name: "test".to_string(),
        player_platform: "Headless".to_string(),
    }
    .serialize(&mut metadata)
    .unwrap();
    metadata.put_i32(20);
    metadata.put_i32(1);
    metadata.put_f32(0.0);
    metadata.put_f32(2.5);
    metadata.put_i32(1500);
    metadata.put_bytes_with_length(&[]).unwrap();
    metadata.put_u16(0);
    metadata.put_u8(1);

    let auth_channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    let metadata_channel =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let delta_channel =
        DeliveryMethod::channel_id(channels::DELTA_AVATAR, DeliveryMethod::ReliableOrdered);

    client
        .send_reliable_ordered(channels::AUTH_IDENTITY, b"pending-ack")
        .await
        .unwrap();

    let mut auth_payload = NetWriter::default();
    auth_payload.put_bytes_with_length(&[7u8; 32]).unwrap();
    auth_payload.put_bytes_with_length(&[8u8; 32]).unwrap();
    auth_payload.put_bytes_with_length(b"server-uuid").unwrap();
    let auth = [
        vec![PacketProperty::Channeled as u8, 0, 0, auth_channel],
        auth_payload.into_vec(),
    ]
    .concat();
    let metadata_packet = [
        vec![PacketProperty::Channeled as u8, 0, 0, metadata_channel],
        metadata.into_vec(),
    ]
    .concat();
    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, auth_channel];
    let mut ack_bits = vec![0; (basis_transport::DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    ack_bits[0] = 1;
    ack.extend_from_slice(&ack_bits);

    let mut merged = vec![PacketProperty::Merged as u8];
    for packet in [&ack[..], &auth[..], &metadata_packet[..]] {
        merged.extend_from_slice(&(packet.len() as u16).to_le_bytes());
        merged.extend_from_slice(packet);
    }
    let handoff =
        shared_receiver_process_merged(&client, client.transport.socket.as_raw_fd(), &merged);
    assert_eq!(handoff, vec![&ack[..], &auth[..], &metadata_packet[..]]);
    assert!(client.metadata_state().is_none());
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
    client.handle_packet(handoff[0]).await.unwrap();
    assert!(
        client.transport.pending_reliable.lock().await.is_empty(),
        "the ACK handed out of Merged must release the matching send-window packet"
    );
    for packet in handoff.into_iter().skip(1) {
        client.handle_packet(packet).await.unwrap();
    }
    assert!(client.metadata_state().is_some());
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));

    let delta = [
        PacketProperty::Channeled as u8,
        0,
        0,
        delta_channel,
        channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST,
    ];
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, delta.len() as u8];
    compact.extend_from_slice(&delta);
    let handoff = shared_receiver_process_compact(&client, &compact);
    assert_eq!(handoff, vec![&delta[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[delta_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert!(client.avatar.force_avatar_keyframe.load(Ordering::Acquire));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_dispatches_single_and_batched_net_id_assignments() {
    use basis_protocol::messages::{
        NetIdMessage, ServerNetIdMessage, ServerUniqueIdMessages, UshortUniqueIdMessage,
    };

    fn channel_packet(channel_id: u8, sequence: u16, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![PacketProperty::Channeled as u8];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(payload);
        packet
    }

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let manager_id = |id| ServerNetIdMessage {
        net_id_message: NetIdMessage {
            player_id: crate::image_benchmark::IMAGE_MANAGER_IDENTIFIER.to_owned(),
        },
        ushort_unique_id_message: UshortUniqueIdMessage {
            unique_id_ushort: id,
        },
    };

    let mut single_payload = ProtocolNetWriter::new();
    manager_id(42).serialize(&mut single_payload).unwrap();
    let single_channel =
        DeliveryMethod::channel_id(channels::NET_ID_ASSIGN, DeliveryMethod::ReliableOrdered);
    let single = channel_packet(single_channel, 1, single_payload.as_slice());
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(single.len() as u16).to_le_bytes());
    merged.extend_from_slice(&single);
    let handoff =
        shared_receiver_process_merged(&client, client.transport.socket.as_raw_fd(), &merged);
    assert_eq!(handoff, vec![&single[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[single_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert_eq!(client.hooks.image_network_id.load(Ordering::Acquire), 42);
    assert!(client.reliable_receive_state().unwrap().started[single_channel as usize]);

    let mut batch_payload = ProtocolNetWriter::new();
    ServerUniqueIdMessages {
        messages: vec![
            manager_id(43),
            ServerNetIdMessage {
                net_id_message: NetIdMessage {
                    player_id: "another-manager".into(),
                },
                ushort_unique_id_message: UshortUniqueIdMessage {
                    unique_id_ushort: 99,
                },
            },
        ],
    }
    .serialize(&mut batch_payload)
    .unwrap();
    let batch_channel =
        DeliveryMethod::channel_id(channels::NET_ID_ASSIGNS, DeliveryMethod::ReliableOrdered);
    let batch = channel_packet(batch_channel, 1, batch_payload.as_slice());
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, batch.len() as u8];
    compact.extend_from_slice(&batch);
    let handoff = shared_receiver_process_compact(&client, &compact);
    assert_eq!(handoff, vec![&batch[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[batch_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert_eq!(client.hooks.image_network_id.load(Ordering::Acquire), 43);
    assert!(client.reliable_receive_state().unwrap().started[batch_channel as usize]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_keeps_scene_reliable_only_for_scene_observers() {
    fn scene_packet(sequence: u16) -> Vec<u8> {
        let channel_id =
            DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
        let timestamp = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        let mut packet = vec![PacketProperty::Channeled as u8];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(&7u16.to_le_bytes());
        packet.extend_from_slice(&60000u16.to_le_bytes());
        packet.extend_from_slice(b"BSCR");
        packet.extend_from_slice(&1u32.to_le_bytes());
        packet.extend_from_slice(&1u64.to_le_bytes());
        packet.extend_from_slice(&timestamp.to_le_bytes());
        packet
    }

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut observer = test_client(1, server.local_addr().unwrap()).await;
    let session = Arc::new(crate::scene::SceneSession::new(24, None, 2));
    Arc::get_mut(&mut observer).unwrap().hooks.scene_session = Some(session.clone());
    let wire = scene_packet(1);
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, wire.len() as u8];
    compact.extend_from_slice(&wire);
    let handoff = shared_receiver_process_compact(&observer, &compact);
    assert_eq!(handoff, vec![&wire[..]]);
    let scene_channel =
        DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    assert!(!observer.reliable_receive_state().unwrap().started[scene_channel as usize]);
    observer.handle_packet(handoff[0]).await.unwrap();

    let csv = std::env::temp_dir().join(format!("basis-shared-scene-{}.csv", Uuid::new_v4()));
    session.write_csv(&csv).unwrap();
    let report = std::fs::read_to_string(&csv).unwrap();
    let _ = std::fs::remove_file(csv);
    assert!(
        report.lines().any(|line| line == "received_messages,1"),
        "{report}"
    );

    let cache_channel = DeliveryMethod::channel_id(
        channels::DIRECT_SCENE_SERVER,
        DeliveryMethod::ReliableOrdered,
    );
    let mut cache_wire = scene_packet(1);
    cache_wire[3] = cache_channel;
    let mut cache_container = vec![
        PacketProperty::CompactMerged as u8,
        0x40,
        cache_wire.len() as u8,
    ];
    cache_container.extend_from_slice(&cache_wire);
    assert!(shared_receiver_process_compact(&observer, &cache_container).is_empty());
    assert!(observer.reliable_receive_state().unwrap().started[cache_channel as usize]);

    // Ordinary load sinks still ACK the reliable scene packet without handing its body
    // to the async scene parser.
    let sink = test_client(2, server.local_addr().unwrap()).await;
    let wire = scene_packet(2);
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(wire.len() as u16).to_le_bytes());
    merged.extend_from_slice(&wire);
    assert!(
        shared_receiver_process_merged(&sink, sink.transport.socket.as_raw_fd(), &merged)
            .is_empty()
    );
    assert!(sink.reliable_receive_state().unwrap().started[scene_channel as usize]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_receive_hands_fragmented_scene_and_cache_to_image_benchmark_client() {
    fn merged(packet: &[u8]) -> Vec<u8> {
        let mut bytes = vec![PacketProperty::Merged as u8];
        bytes.extend_from_slice(&(packet.len() as u16).to_le_bytes());
        bytes.extend_from_slice(packet);
        bytes
    }

    let dir = std::env::temp_dir().join(format!("basis-shared-image-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let image_path = dir.join("fixture.jpg");
    let mut image = vec![0x55; 5 * 1024 * 1024];
    image[..2].copy_from_slice(&[0xff, 0xd8]);
    image[2..21].copy_from_slice(&[
        0xff, 0xc0, 0x00, 0x11, 0x08, 0x08, 0x00, 0x08, 0x00, 0x08, 0x03, 0x01, 0x11, 0x00, 0x02,
        0x11, 0x00, 0x03, 0x11,
    ]);
    let last = image.len();
    image[last - 2..].copy_from_slice(&[0xff, 0xd9]);
    std::fs::write(&image_path, image).unwrap();
    let session = crate::image_benchmark::ImageBenchmarkSession::new(
        crate::image_benchmark::ImageBenchmarkOptions {
            config_path: std::path::PathBuf::new(),
            ip: "127.0.0.1".into(),
            port: 4296,
            image_path,
            output_path: dir.join("image.jsonl"),
            live_start_file: dir.join("live.marker"),
            cache_start_file: dir.join("cache.marker"),
            clients: 4,
            sharers: 3,
            cache_recipients: 1,
            egress_megabits_per_second: 200,
        },
    )
    .unwrap();
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(3, server.local_addr().unwrap()).await;
    let mut with_voice =
        test_client_with_voice_diagnostics(3, server.local_addr().unwrap(), true).await;
    Arc::get_mut(&mut with_voice).unwrap().hooks.image_benchmark = Some(session.clone());
    assert_eq!(
        with_voice.receive_policy(),
        crate::net::ReceivePolicy::Dedicated
    );
    Arc::get_mut(&mut client).unwrap().hooks.image_benchmark = Some(session);
    assert_eq!(
        client.receive_policy(),
        crate::net::ReceivePolicy::SharedUnfiltered
    );
    client.hooks.image_network_id.store(42, Ordering::Release);

    for channel in [channels::SCENE, channels::DIRECT_SCENE_SERVER] {
        let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
        let mut scene = Vec::with_capacity(3000);
        scene.extend_from_slice(&100u16.to_le_bytes());
        scene.extend_from_slice(&42u16.to_le_bytes());
        scene.push(2); // image chunk operation; unknown image id is ignored by the observer.
        scene.extend_from_slice(&[0x5a; 2995]);
        client.send_reliable_ordered(channel, &scene).await.unwrap();

        let fragment_count = scene.len().div_ceil(RELIABLE_FRAGMENT_PAYLOAD_SIZE);
        let mut received = vec![0u8; LITENETLIB_INITIAL_MTU];
        for index in 0..fragment_count {
            let length = time::timeout(Duration::from_secs(1), server.recv(&mut received))
                .await
                .unwrap()
                .unwrap();
            let packet = received[..length].to_vec();
            assert_eq!(parse_packet(&packet).unwrap().channel_id, Some(channel_id));
            let container = if index % 2 == 0 {
                merged(&packet)
            } else {
                let mut compact = vec![PacketProperty::CompactMerged as u8, 0xc0];
                compact.extend_from_slice(&(packet.len() as u16).to_le_bytes());
                compact.extend_from_slice(&packet);
                compact
            };
            let handoff = if index % 2 == 0 {
                shared_receiver_process_merged(
                    &client,
                    client.transport.socket.as_raw_fd(),
                    &container,
                )
            } else {
                shared_receiver_process_compact(&client, &container)
            };
            assert_eq!(
                handoff.len(),
                1,
                "fragment {index} must reach normal dispatch"
            );
            client.handle_packet(handoff[0]).await.unwrap();
        }
    }
    assert!(client.transport.in_use.load(Ordering::Acquire));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn fragmented_reliable_matches_litenetlib_wire_and_ack_lifecycle() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;

    let boundary_channel = 2;
    let boundary = vec![0x5a; LITENETLIB_INITIAL_MTU - LITENETLIB_CHANNELED_HEADER_SIZE];
    client
        .send_reliable_ordered(boundary_channel, &boundary)
        .await
        .unwrap();
    let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(len, LITENETLIB_INITIAL_MTU);
    assert_eq!(buffer[0] & 0x80, 0);
    assert_eq!(parse_packet(&buffer[..len]).unwrap().payload, boundary);
    let boundary_channel_id =
        DeliveryMethod::channel_id(boundary_channel, DeliveryMethod::ReliableOrdered);
    let mut boundary_ack = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    boundary_ack[0] = 1;
    client
        .process_ack(boundary_channel_id, 0, &boundary_ack)
        .await
        .unwrap();

    let channel = 1;
    let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
    let payload_len = RELIABLE_FRAGMENT_PAYLOAD_SIZE * 2 + 1;
    let payload = (0..payload_len)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    client
        .send_reliable_ordered(channel, &payload)
        .await
        .unwrap();

    assert_eq!(
        LITENETLIB_FRAGMENTED_HEADER_SIZE + RELIABLE_FRAGMENT_PAYLOAD_SIZE,
        LITENETLIB_INITIAL_MTU
    );
    let mut fragments = Vec::new();
    for _ in 0..3 {
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert!(len <= LITENETLIB_INITIAL_MTU);
        let packet = parse_packet(&buffer[..len]).unwrap();
        assert_eq!(packet.property, PacketProperty::Channeled);
        assert_eq!(packet.channel_id, Some(channel_id));
        assert_eq!(buffer[0] & 0x80, 0x80);
        assert!(packet.payload.len() >= LITENETLIB_FRAGMENT_HEADER_SIZE);
        let fragment_id = u16::from_le_bytes([packet.payload[0], packet.payload[1]]);
        let part = u16::from_le_bytes([packet.payload[2], packet.payload[3]]);
        let total = u16::from_le_bytes([packet.payload[4], packet.payload[5]]);
        fragments.push((
            part,
            total,
            fragment_id,
            packet.sequence.unwrap(),
            packet.payload[6..].to_vec(),
        ));
    }
    fragments.sort_by_key(|fragment| fragment.0);
    assert_eq!(fragments.len(), 3);
    let fragment_id = fragments[0].2;
    let mut reassembled = Vec::new();
    for (part, total, id, sequence, bytes) in &fragments {
        assert_eq!(*id, fragment_id);
        assert_eq!(*total, 3);
        assert_eq!(
            *part as usize,
            reassembled.len() / RELIABLE_FRAGMENT_PAYLOAD_SIZE
        );
        assert_eq!(*sequence, *part);
        reassembled.extend_from_slice(bytes);
    }
    assert_eq!(reassembled, payload);

    // ACK bits are absolute, and the window start is the oldest sequence still in the
    // window -- here 0, since nothing has been acknowledged yet. A window start ahead of
    // the sender's own would be rejected outright, exactly as LiteNetLib rejects it.
    let mut middle_ack = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    middle_ack[0] |= 1 << 1;
    client
        .process_ack(channel_id, 0, &middle_ack)
        .await
        .unwrap();
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 2);
    assert!(client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));

    let mut final_ack = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    final_ack[0] |= 1;
    final_ack[0] |= 1 << 2;
    client.process_ack(channel_id, 0, &final_ack).await.unwrap();
    assert!(client.transport.pending_reliable.lock().await.is_empty());
    assert!(!client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
}

#[tokio::test]
async fn batch_publish_preserves_dense_indices_and_notifies_complete_snapshot() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let managed = Arc::new(Mutex::new(Vec::new()));
    let refresh = Arc::new(Notify::new());
    let maintenance = MaintenanceOptions {
        shared: true,
        refresh: refresh.clone(),
    };
    let scene_session = crate::scene::SceneSession::new(24, None, 1);
    let batch = vec![
        test_client(0, server_addr).await,
        test_client(1, server_addr).await,
        test_client(2, server_addr).await,
    ];
    let notified = refresh.notified();
    publish_client_batch(&managed, 0, &batch, &maintenance, Some(&scene_session))
        .await
        .unwrap();
    time::timeout(Duration::from_secs(1), notified)
        .await
        .unwrap();
    assert_eq!(scene_session.sender_capacity(), 3);
    let partial_addition = vec![test_client(3, server_addr).await];
    publish_client_batch(
        &managed,
        3,
        &partial_addition,
        &maintenance,
        Some(&scene_session),
    )
    .await
    .unwrap();
    assert_eq!(scene_session.sender_capacity(), 4);
    let snapshot = managed.lock().await;
    assert_eq!(
        snapshot
            .iter()
            .map(|client| client.index)
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
}

#[tokio::test]
async fn stale_reconnect_cannot_replace_or_notify() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let old = test_client(0, server_addr).await;
    let current = test_client(0, server_addr).await;
    let replacement = test_client(0, server_addr).await;
    let managed = Arc::new(Mutex::new(vec![current.clone()]));
    let refresh = Arc::new(Notify::new());
    let maintenance = MaintenanceOptions {
        shared: true,
        refresh: refresh.clone(),
    };
    let notified = refresh.notified();

    assert!(!replace_client_if_current(&managed, 0, &old, &replacement, &maintenance).await);
    assert!(time::timeout(Duration::from_millis(50), notified)
        .await
        .is_err());
    assert!(Arc::ptr_eq(&managed.lock().await[0], &current));
}

#[tokio::test]
async fn replacement_releases_the_old_blocked_receive_task() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let old = test_client(0, server_addr).await;
    let replacement = test_client(0, server_addr).await;
    let managed = Arc::new(Mutex::new(vec![old.clone()]));
    let maintenance = MaintenanceOptions {
        shared: false,
        refresh: Arc::new(Notify::new()),
    };
    let weak = Arc::downgrade(&old);
    let receiver = tokio::spawn(old.clone().receive_loop());
    tokio::task::yield_now().await;

    assert!(replace_client_if_current(&managed, 0, &old, &replacement, &maintenance).await);
    time::timeout(Duration::from_secs(1), receiver)
        .await
        .expect("old receive task remained blocked")
        .unwrap()
        .unwrap();
    assert!(!old.transport.in_use.load(Ordering::Relaxed));
    assert!(!old.transport.connected.load(Ordering::Relaxed));
    assert!(Arc::ptr_eq(&managed.lock().await[0], &replacement));

    drop(old);
    assert!(weak.upgrade().is_none());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn shared_registration_replaces_reused_fd_without_retaining_old_client() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let old_client = test_client(1, server.local_addr().unwrap()).await;
    let old_weak = Arc::downgrade(&old_client);
    assert!(shared_receive_registration_matches(
        42,
        42,
        &old_weak,
        &old_client
    ));

    let replacement = test_client(1, server.local_addr().unwrap()).await;
    assert!(
        !shared_receive_registration_matches(42, 42, &old_weak, &replacement),
        "a recycled descriptor must register the new receive window"
    );
    drop(old_client);
    assert!(
        old_weak.upgrade().is_none(),
        "the epoll registry stores only Weak"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn connect_accept_filters_non_observers_only() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let observer = test_client(0, server_addr).await;
    let load_sink = test_client(1, server_addr).await;
    let mut accept = vec![0u8; 15];
    accept[0] = PacketProperty::ConnectAccept as u8;
    accept[1..9].copy_from_slice(&0i64.to_le_bytes());
    accept[11..15].copy_from_slice(&1i32.to_le_bytes());
    observer.handle_packet(&accept).await.unwrap();
    load_sink.handle_packet(&accept).await.unwrap();

    let unreliable = vec![
        PacketProperty::Unreliable as u8,
        channels::PLAYER_AVATAR_HIGH,
        1,
        2,
        3,
    ];
    server
        .send_to(&unreliable, observer.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    server
        .send_to(
            &unreliable,
            load_sink.transport.socket.local_addr().unwrap(),
        )
        .await
        .unwrap();
    let mut buffer = [0u8; 64];
    let observer_len = time::timeout(
        Duration::from_secs(1),
        observer.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&buffer[..observer_len], unreliable);
    assert!(time::timeout(
        Duration::from_millis(50),
        load_sink.transport.socket.recv(&mut buffer)
    )
    .await
    .is_err());

    let channel_id =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let nested = vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 42];
    let mut merged = vec![PacketProperty::Merged as u8, nested.len() as u8, 0];
    merged.extend_from_slice(&nested);
    server
        .send_to(&merged, observer.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    server
        .send_to(&merged, load_sink.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    let observer_len = time::timeout(
        Duration::from_secs(1),
        observer.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&buffer[..observer_len], merged);
    let load_sink_len = time::timeout(
        Duration::from_secs(1),
        load_sink.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&buffer[..load_sink_len], merged);

    // CompactMerged can contain raw Channeled and Ack entries alongside
    // compact Unreliable avatar entries. Load sinks need those reliable
    // control packets for metadata and reliable-window progress.
    let raw_metadata = [PacketProperty::Channeled as u8, 0, 0, channel_id, 42];
    let raw_ack = [PacketProperty::Ack as u8, 0, 0, channel_id, 1];
    let compact = [
        vec![
            PacketProperty::CompactMerged as u8,
            channels::PLAYER_AVATAR_HIGH,
            1,
            7,
        ],
        vec![0x40, raw_metadata.len() as u8],
        raw_metadata.to_vec(),
        vec![0x40, raw_ack.len() as u8],
        raw_ack.to_vec(),
    ]
    .concat();
    server
        .send_to(&compact, load_sink.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    let load_sink_len = time::timeout(
        Duration::from_secs(1),
        load_sink.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        &buffer[..load_sink_len],
        compact,
        "the load-sink kernel filter must admit CompactMerged raw control entries"
    );
}

#[tokio::test]
async fn pending_reliable_flag_tracks_enqueue_and_final_ack() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client(0, server_addr).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);

    client.send_reliable_ordered(1, b"pending").await.unwrap();
    assert!(client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 1);

    let mut short_ack = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 1];
    short_ack[0] = 1;
    client.process_ack(channel_id, 0, &short_ack).await.unwrap();
    let mut long_ack = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 3];
    long_ack[0] = 1;
    client.process_ack(channel_id, 0, &long_ack).await.unwrap();
    let mut invalid_sequence_ack = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    invalid_sequence_ack[0] = 1;
    client
        .process_ack(channel_id, MAX_SEQUENCE, &invalid_sequence_ack)
        .await
        .unwrap();
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        1,
        "reject wrong ACK sizes and sequence values outside 0..32768"
    );

    let mut ack = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    ack[0] = 1;
    client.process_ack(channel_id, 0, &ack).await.unwrap();
    assert!(!client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
    assert!(client.transport.pending_reliable.lock().await.is_empty());
}

#[tokio::test]
async fn reliable_window_promotion_bounds_large_queues_per_channel_and_wraps() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    let mut pending = (0..=32_769)
        .map(|_| ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        })
        .collect::<VecDeque<_>>();

    let promoted = client.promote_reliable_window(&mut pending);
    assert_eq!(promoted.len(), DEFAULT_WINDOW_SIZE);
    assert_eq!(promoted.first().unwrap().sequence, Some(0));
    assert_eq!(promoted.last().unwrap().sequence, Some(127));
    assert_eq!(pending.len(), 32_770);
    assert_eq!(
        pending
            .iter()
            .filter(|item| item.sequence.is_some())
            .count(),
        DEFAULT_WINDOW_SIZE
    );
    assert_eq!(
        client.transport.reliable_sequences[channel as usize].load(Ordering::Relaxed),
        128
    );

    let mut wrapped = VecDeque::from([
        ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        },
        ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        },
    ]);
    client.transport.reliable_sequences[channel as usize]
        .store(MAX_SEQUENCE - 1, Ordering::Relaxed);
    let promoted = client.promote_reliable_window(&mut wrapped);
    assert_eq!(
        promoted
            .iter()
            .map(|item| item.sequence)
            .collect::<Vec<_>>(),
        vec![Some(MAX_SEQUENCE - 1), Some(0)]
    );
    assert!(wrapped.iter().all(|item| item.sequence.is_some()));
}

#[tokio::test]
async fn reliable_sender_holds_seq128_until_missing_zero_is_acked() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel = 3;
    let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
    for _ in 0..=DEFAULT_WINDOW_SIZE {
        client
            .send_reliable_ordered(channel, b"queued")
            .await
            .unwrap();
    }

    let mut received = [0u8; 64];
    for expected in 0..DEFAULT_WINDOW_SIZE as u16 {
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for initial sequence {expected}"))
            .unwrap();
        let packet = parse_packet(&received[..len]).unwrap();
        assert_eq!(packet.sequence, Some(expected));
        assert_eq!(packet.channel_id, Some(channel_id));
    }
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        DEFAULT_WINDOW_SIZE + 1
    );

    let mut ack = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    for sequence in 1..DEFAULT_WINDOW_SIZE {
        ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client.process_ack(channel_id, 0, &ack).await.unwrap();
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 2);
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut received))
            .await
            .is_err(),
        "the missing sequence zero keeps the 128-sequence span full"
    );

    ack.fill(0);
    for sequence in 0..DEFAULT_WINDOW_SIZE {
        ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client.process_ack(channel_id, 0, &ack).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    let packet = parse_packet(&received[..len]).unwrap();
    assert_eq!(packet.sequence, Some(DEFAULT_WINDOW_SIZE as u16));
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 1);
}

#[tokio::test]
async fn delayed_ack_window_cannot_alias_newer_client_sequences() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    {
        let mut pending = client.transport.pending_reliable.lock().await;
        for sequence in 10..=137u16 {
            pending.push_back(ReliableSend {
                channel_id,
                sequence: Some(sequence),
                bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id],
                last_sent: Some(SystemTime::now()),
            });
        }
    }
    let mut old_ack = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    for sequence in 0..10 {
        old_ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client.process_ack(channel_id, 0, &old_ack).await.unwrap();
    let pending = client.transport.pending_reliable.lock().await;
    assert!((128..=137).all(|sequence| pending
        .iter()
        .any(|item| { item.channel_id == channel_id && item.sequence == Some(sequence) })));
}

#[tokio::test]
async fn reliable_resend_skips_unassigned_records_and_retries_reserved_slots() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    {
        let mut pending = client.transport.pending_reliable.lock().await;
        pending.push_back(ReliableSend {
            channel_id,
            sequence: Some(0),
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 7],
            last_sent: None, // reserved into the window, but its first send failed
        });
        pending.push_back(ReliableSend {
            channel_id,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 8],
            last_sent: None, // still queued beyond the window
        });
    }

    client.resend_reliable().await.unwrap();
    let mut received = [0u8; 64];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parse_packet(&received[..len]).unwrap().sequence, Some(0));
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut received))
            .await
            .is_err(),
        "the unsent record has no sequence and must not be retried"
    );
}

#[test]
fn did_response_contains_signature_and_na_fragment() {
    let identity = Identity::random();
    let response = identity.response_payload(b"challenge").unwrap();
    let sig_len = u16::from_le_bytes([response[0], response[1]]) as usize;
    assert_eq!(sig_len, 64);
    let frag_start = 2 + sig_len;
    let frag_len = u16::from_le_bytes([response[frag_start], response[frag_start + 1]]) as usize;
    assert_eq!(&response[frag_start + 2..frag_start + 2 + frag_len], b"N/A");
    let sig = Signature::from_slice(&response[2..2 + sig_len]).unwrap();
    identity.verifying_key.verify(b"challenge", &sig).unwrap();
}

#[test]
fn duplicate_start_is_rejected_statefully() {
    let flag = AtomicBool::new(false);
    assert!(!flag.swap(true, Ordering::SeqCst));
    assert!(flag.swap(true, Ordering::SeqCst));
}

#[test]
fn transport_mappings_are_shared_with_server_transport() {
    assert_eq!(
        PacketProperty::from_byte(PacketProperty::ConnectRequest as u8 | (2 << 5)),
        Some(PacketProperty::ConnectRequest)
    );
    assert_eq!(
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered),
        2
    );
    assert_eq!(
        DeliveryMethod::from_channel_id(DeliveryMethod::channel_id(
            channels::PLAYER_AVATAR_HIGH,
            DeliveryMethod::ReliableUnordered
        )),
        DeliveryMethod::ReliableUnordered
    );
    assert_eq!(
        DeliveryMethod::from_channel_id(DeliveryMethod::channel_id(
            channels::PLAYER_AVATAR_HIGH,
            DeliveryMethod::Sequenced
        )),
        DeliveryMethod::Sequenced
    );
}

fn build_ogg_page(packets: &[&[u8]]) -> Vec<u8> {
    let mut segments = Vec::new();
    let mut data = Vec::new();
    for packet in packets {
        assert!(packet.len() < 255);
        segments.push(packet.len() as u8);
        data.extend_from_slice(packet);
    }
    build_ogg_page_from_segments(&segments, &data)
}

fn build_ogg_page_from_segments(segments: &[u8], data: &[u8]) -> Vec<u8> {
    let mut page = vec![0; 27];
    page[0..4].copy_from_slice(b"OggS");
    page[26] = segments.len() as u8;
    page.extend_from_slice(segments);
    page.extend_from_slice(data);
    page
}

fn read_raw_len_string(bytes: &[u8], offset: usize) -> (String, usize) {
    let len = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize;
    (
        String::from_utf8(bytes[offset + 2..offset + 2 + len].to_vec()).unwrap(),
        offset + 2 + len,
    )
}

#[path = "resilience_tests.rs"]
mod resilience_tests;

fn profile_full_unreliable(channel: u8, payload: &[u8]) -> Vec<u8> {
    let mut packet = Vec::with_capacity(payload.len() + 2);
    packet.push(PacketProperty::Unreliable as u8);
    packet.push(channel);
    packet.extend_from_slice(payload);
    packet
}

/// MTU cap the server packers use. Profiling at the same cap reproduces the
/// datagram splits of a real tick instead of one oversized datagram.
const PROFILE_MTU: usize = 1200;

fn profile_build_merged(entries: &[Vec<u8>]) -> Vec<Vec<u8>> {
    // Mirrors build_merged_datagrams: u16 length + full packet per entry,
    // sealed at the MTU cap with single-entry datagrams unwrapped to bare
    // packets.
    let mut datagrams = Vec::new();
    let mut current = vec![PacketProperty::Merged as u8];
    let mut count = 0usize;
    for entry in entries {
        let framed = 2 + entry.len();
        if framed + 1 > PROFILE_MTU {
            if count > 0 {
                if count == 1 {
                    datagrams.push(current[3..].to_vec());
                } else {
                    datagrams.push(std::mem::replace(
                        &mut current,
                        vec![PacketProperty::Merged as u8],
                    ));
                }
                count = 0;
            }
            datagrams.push(entry.clone());
            continue;
        }
        if count > 0 && current.len() + framed > PROFILE_MTU {
            if count == 1 {
                datagrams.push(current[3..].to_vec());
                current = vec![PacketProperty::Merged as u8];
            } else {
                datagrams.push(std::mem::replace(
                    &mut current,
                    vec![PacketProperty::Merged as u8],
                ));
            }
            count = 0;
        }
        current.extend_from_slice(&(entry.len() as u16).to_le_bytes());
        current.extend_from_slice(entry);
        count += 1;
    }
    if count == 1 {
        datagrams.push(current[3..].to_vec());
    } else if count > 1 {
        datagrams.push(current);
    }
    datagrams
}

fn profile_compact_framed_len(payload_len: usize) -> usize {
    if payload_len <= u8::MAX as usize {
        2 + payload_len
    } else {
        3 + payload_len
    }
}

fn profile_build_compact(entries: &[Vec<u8>]) -> Vec<Vec<u8>> {
    // Mirrors the server encoder: strip the 2-byte Unreliable header,
    // tag + u8 len for payloads <= 255, tag + LONG + u16 len above, sealed
    // at the MTU cap with single-entry datagrams unwrapped to bare packets.
    let mut datagrams = Vec::new();
    let mut current = vec![PacketProperty::CompactMerged as u8];
    let mut count = 0usize;
    for entry in entries {
        let channel = entry[1];
        let payload = &entry[2..];
        let framed = profile_compact_framed_len(payload.len());
        if framed + 1 > PROFILE_MTU {
            if count > 0 {
                if count == 1 {
                    datagrams.push(profile_compact_unwrap(&current));
                } else {
                    datagrams.push(std::mem::replace(
                        &mut current,
                        vec![PacketProperty::CompactMerged as u8],
                    ));
                }
                count = 0;
            }
            datagrams.push(entry.clone());
            continue;
        }
        if count > 0 && current.len() + framed > PROFILE_MTU {
            if count == 1 {
                datagrams.push(profile_compact_unwrap(&current));
                current = vec![PacketProperty::CompactMerged as u8];
            } else {
                datagrams.push(std::mem::replace(
                    &mut current,
                    vec![PacketProperty::CompactMerged as u8],
                ));
            }
            count = 0;
        }
        if payload.len() <= u8::MAX as usize {
            current.push(channel);
            current.push(payload.len() as u8);
        } else {
            current.push(channel | 0x80);
            current.extend_from_slice(&(payload.len() as u16).to_le_bytes());
        }
        current.extend_from_slice(payload);
        count += 1;
    }
    if count == 1 {
        datagrams.push(profile_compact_unwrap(&current));
    } else if count > 1 {
        datagrams.push(current);
    }
    datagrams
}

/// Rebuild the bare Unreliable packet from a single-entry compact datagram
/// (outer header + tag + length + payload), mirroring the server unwrap.
fn profile_compact_unwrap(datagram: &[u8]) -> Vec<u8> {
    let tag = datagram[1];
    let (channel, payload) = if tag & 0x80 != 0 {
        (tag & 0x3f, &datagram[4..])
    } else {
        (tag & 0x3f, &datagram[3..])
    };
    let mut packet = Vec::with_capacity(payload.len() + 2);
    packet.push(PacketProperty::Unreliable as u8);
    packet.push(channel);
    packet.extend_from_slice(payload);
    packet
}

/// Epoll/receive-path profiler: measures `handle_packet` throughput for wire
/// datagrams shaped like a real avatar tick, comparing classic Merged against
/// the CompactMerged framing the server now sends.
///
/// Run explicitly (ignored by default, release mode for representative
/// numbers):
///   cargo test -p basis-client-core --release profile_receive_framing -- --ignored --nocapture
///
/// Context: the Linux-only shared epoll fast path consumes Merged inline
/// (`shared_receiver_process_merged`: no allocation, no Tokio handoff), while
/// CompactMerged falls through to this `handle_packet` path on every
/// platform. Load-sink clients additionally drop CompactMerged in kernel BPF,
/// so this profile covers the cost real (non-load-sink) clients pay per
/// avatar entry: framing parse and direct dispatch without a per-entry copy.
#[tokio::test]
#[ignore]
async fn profile_receive_framing_throughput() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;

    fn scenario(name: &str, sizes: &[usize]) -> (String, Vec<Vec<u8>>) {
        let entries: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(i, &len)| {
                let fill = (i as u8).wrapping_mul(37).wrapping_add(11);
                profile_full_unreliable(channels::AVATAR, &vec![fill; len])
            })
            .collect();
        (name.to_string(), entries)
    }

    // Representative avatar tick: 10 entries, 60..276 B (8 short-form, 2 long-form).
    // Compressed-bundle tick: 3 large entries, all long-form.
    // Ticks are packed at the server MTU cap, so a tick may span datagrams.
    let scenarios = [
        scenario("tick", &[60, 84, 108, 132, 156, 180, 204, 228, 252, 276]),
        scenario("bundle", &[350, 350, 350]),
    ];

    const WARMUP: usize = 500;
    const MEASURED: usize = 5000;
    const ROUNDS: usize = 5;

    async fn run_tick(client: &Arc<BasisClient>, datagrams: &[Vec<u8>]) {
        for datagram in datagrams {
            client.handle_packet(datagram).await.unwrap();
        }
    }

    for (name, entries) in &scenarios {
        let merged = profile_build_merged(entries);
        let compact = profile_build_compact(entries);
        let merged_bytes: usize = merged.iter().map(Vec::len).sum();
        let compact_bytes: usize = compact.iter().map(Vec::len).sum();
        println!(
            "scenario={name} entries={} datagrams(merged/compact)={}/{} bytes={}/{} saved={}",
            entries.len(),
            merged.len(),
            compact.len(),
            merged_bytes,
            compact_bytes,
            merged_bytes.saturating_sub(compact_bytes),
        );

        for datagrams in [&merged, &compact] {
            for _ in 0..WARMUP {
                run_tick(&client, datagrams).await;
            }
        }

        let mut merged_rounds = Vec::with_capacity(ROUNDS);
        let mut compact_rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let start = std::time::Instant::now();
            for _ in 0..MEASURED {
                run_tick(&client, &merged).await;
            }
            merged_rounds.push(start.elapsed());
            let start = std::time::Instant::now();
            for _ in 0..MEASURED {
                run_tick(&client, &compact).await;
            }
            compact_rounds.push(start.elapsed());
        }
        merged_rounds.sort();
        compact_rounds.sort();
        let merged_best = merged_rounds[0];
        let compact_best = compact_rounds[0];
        let per_entry = |elapsed: std::time::Duration| {
            elapsed.as_nanos() as f64 / (MEASURED * entries.len()) as f64
        };
        println!(
            "  merged : {:>10.1} ns/tick  {:>8.1} ns/entry (min of {ROUNDS} rounds x {MEASURED} ticks)",
            merged_best.as_nanos() as f64 / MEASURED as f64,
            per_entry(merged_best),
        );
        println!(
            "  compact: {:>10.1} ns/tick  {:>8.1} ns/entry (min of {ROUNDS} rounds x {MEASURED} ticks)",
            compact_best.as_nanos() as f64 / MEASURED as f64,
            per_entry(compact_best),
        );
        println!(
            "  delta  : {:+.1} ns/entry ({:+.1}% vs merged)",
            per_entry(compact_best) - per_entry(merged_best),
            100.0 * (compact_best.as_nanos() as f64 / merged_best.as_nanos() as f64 - 1.0),
        );
    }
}

/// Full-population soak: 750 live `BasisClient` instances each process one
/// avatar tick's datagrams per simulated server tick, in both framings, and
/// the aggregate receive CPU is compared. Ticks are packed at the server MTU
/// cap, so a tick may span datagrams exactly as on the wire.
///
/// Run explicitly (ignored by default, release mode for representative
/// numbers):
///   cargo test -p basis-client-core --release profile_750_clients -- --ignored --nocapture
///
/// Methodology notes: clients are driven sequentially (no Tokio fan-out) so
/// the numbers isolate receive-path CPU from scheduler/sleep noise; payload
/// bytes are fixed per entry because no framing branch depends on content.
/// `avatar_observer` is unset (as in `test_client`), so per-entry application
/// work is identical between framings and only framing + dispatch is timed.
#[tokio::test]
#[ignore]
async fn profile_750_clients_framing_cpu() {
    const CLIENTS: usize = 750;
    const TICKS: usize = 250;
    const ROUNDS: usize = 3;

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let mut clients = Vec::with_capacity(CLIENTS);
    for index in 0..CLIENTS {
        clients.push(test_client(index, server_addr).await);
    }

    // Same 10-entry avatar tick shape as the framing profiler.
    let entries: Vec<Vec<u8>> = [60, 84, 108, 132, 156, 180, 204, 228, 252, 276]
        .iter()
        .enumerate()
        .map(|(i, &len)| {
            let fill = (i as u8).wrapping_mul(37).wrapping_add(11);
            profile_full_unreliable(channels::AVATAR, &vec![fill; len])
        })
        .collect();
    let merged = profile_build_merged(&entries);
    let compact = profile_build_compact(&entries);
    println!(
        "clients={CLIENTS} ticks={TICKS} entries/tick={} datagrams/tick(merged/compact)={}/{}",
        entries.len(),
        merged.len(),
        compact.len(),
    );

    // Warmup: one tick per client in both framings (sockets, allocator, code).
    for client in &clients {
        for datagram in merged.iter().chain(compact.iter()) {
            client.handle_packet(datagram).await.unwrap();
        }
    }

    async fn run_soak(clients: &[Arc<BasisClient>], datagrams: &[Vec<u8>], ticks: usize) {
        for _ in 0..ticks {
            for client in clients {
                for datagram in datagrams {
                    client.handle_packet(datagram).await.unwrap();
                }
            }
        }
    }

    let mut merged_rounds = Vec::with_capacity(ROUNDS);
    let mut compact_rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let start = std::time::Instant::now();
        run_soak(&clients, &merged, TICKS).await;
        merged_rounds.push(start.elapsed());
        let start = std::time::Instant::now();
        run_soak(&clients, &compact, TICKS).await;
        compact_rounds.push(start.elapsed());
    }
    merged_rounds.sort();
    compact_rounds.sort();
    let merged_best = merged_rounds[0];
    let compact_best = compact_rounds[0];
    let total_packets = (CLIENTS * TICKS) as f64;
    let total_entries = total_packets * entries.len() as f64;
    println!(
        "  merged : {:>8.1} ms total  {:>8.1} us/client-tick  {:>6.1} ns/entry",
        merged_best.as_secs_f64() * 1000.0,
        merged_best.as_nanos() as f64 / total_packets / 1000.0,
        merged_best.as_nanos() as f64 / total_entries,
    );
    println!(
        "  compact: {:>8.1} ms total  {:>8.1} us/client-tick  {:>6.1} ns/entry",
        compact_best.as_secs_f64() * 1000.0,
        compact_best.as_nanos() as f64 / total_packets / 1000.0,
        compact_best.as_nanos() as f64 / total_entries,
    );
    println!(
        "  delta  : {:+.1} ms total ({:+.1}% vs merged), {:+.1} extra us per client-tick",
        (compact_best.as_secs_f64() - merged_best.as_secs_f64()) * 1000.0,
        100.0 * (compact_best.as_secs_f64() / merged_best.as_secs_f64() - 1.0),
        (compact_best.as_nanos() as f64 - merged_best.as_nanos() as f64) / total_packets / 1000.0,
    );
}

#[test]
fn additional_avatar_payload_boundaries_and_sequence_wrap_do_not_leave_stale_bytes() {
    let mut pose = PoseState::new_at([0.0; 3]);
    for (sequence, size) in [(255, 255), (0, 1), (1, 0), (2, 255)] {
        let packet =
            pose.write_movement_datagram_with_additional(sequence, SystemTime::now(), false, size);
        assert_eq!(
            packet.len(),
            3 + BitQuality::High.payload_len() + if size > 0 { 4 + size as usize } else { 0 }
        );
        if size > 0 {
            assert_additional_avatar_tail(
                &packet[3 + BitQuality::High.payload_len()..],
                sequence,
                size,
            );
        } else {
            assert_eq!(packet[1], channels::PLAYER_AVATAR_HIGH);
        }
    }
}

#[test]
fn persistence_xml_options_round_trip_and_strict_validation() {
    let path = std::path::Path::new("Config.xml");
    let parsed=Config::from_xml("<Configuration><PersistenceUploadEnabled>true</PersistenceUploadEnabled><PersistenceUploadIntervalSeconds>17</PersistenceUploadIntervalSeconds></Configuration>",path,true).unwrap();
    assert!(parsed.persistence_upload_enabled);
    assert_eq!(parsed.persistence_upload_interval_seconds, 17);
    let round = Config::from_xml(&parsed.to_pretty_xml(), path, true).unwrap();
    assert!(round.persistence_upload_enabled);
    assert_eq!(round.persistence_upload_interval_seconds, 17);
    for value in ["0", "86401", "bad"] {
        assert!(Config::from_xml(&format!("<Configuration><PersistenceUploadIntervalSeconds>{value}</PersistenceUploadIntervalSeconds></Configuration>"),path,true).is_err());
    }
    assert!(!Config::default().persistence_upload_enabled);
}

#[test]
fn strict_and_legacy_config_share_scalar_types_and_preserve_compatibility_limits() {
    let path = Path::new("config.xml");
    let valid = "<Configuration><VoiceSpeakerPercent>0</VoiceSpeakerPercent><PersistenceUploadIntervalSeconds>86400</PersistenceUploadIntervalSeconds></Configuration>";
    for strict in [false, true] {
        let config = Config::from_xml(valid, path, strict).unwrap();
        assert_eq!(config.voice_speaker_percent, 0);
        assert_eq!(config.persistence_upload_interval_seconds, 86400);
    }
    let invalid = "<Configuration><Port>private-value</Port><VoiceSpeakerPercent>255</VoiceSpeakerPercent><PersistenceUploadIntervalSeconds>0</PersistenceUploadIntervalSeconds></Configuration>";
    let error = Config::from_xml(invalid, path, true)
        .unwrap_err()
        .to_string();
    assert!(error.contains("Port"));
    assert!(!error.contains("private-value"));
    let config = Config::from_xml(invalid, path, false).unwrap();
    assert_eq!(config.port, Config::default().port);
    assert_eq!(config.voice_speaker_percent, 100);
    assert_eq!(config.persistence_upload_interval_seconds, 1);
}

#[test]
fn public_config_serde_keeps_the_flat_schema_and_skips_runtime_state() {
    let config = Config {
        additional_avatar_bytes: 5,
        ..Config::default()
    };
    let xml = quick_xml::se::to_string(&config).unwrap();
    assert!(xml.starts_with("<Configuration><Password>"));
    assert!(!xml.contains("AdditionalAvatarBytes"));
    let parsed: Config = quick_xml::de::from_str(&xml).unwrap();
    assert_eq!(parsed.to_pretty_xml(), config.to_pretty_xml());
    assert_eq!(parsed.additional_avatar_bytes, 0);
}
