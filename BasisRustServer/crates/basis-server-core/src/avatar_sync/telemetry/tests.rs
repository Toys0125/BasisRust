use super::*;
#[cfg(target_os = "linux")]
use crate::avatar_sync::{flush_receiver_groups_parallel, OutboundAvatarBatch, OutboundAvatarSend};
use crate::avatar_sync::{tests::receiver_build_test_config, AvatarSyncConfig};
use basis_protocol::{avatar::BitQuality, channels};
use basis_transport::TransportHandle;
#[cfg(target_os = "linux")]
use bytes::Bytes;

#[test]
fn average_phase_durations_handle_empty_and_partial_ticks() {
    let mut stats = AvatarSyncStats {
        build_micros: 71,
        flush_micros: 11,
        ..Default::default()
    };
    assert_eq!((stats.avg_build_us(), stats.avg_flush_us()), (0, 0));
    stats.tick_count = 3;
    assert_eq!((stats.avg_build_us(), stats.avg_flush_us()), (23, 3));
}

#[test]
fn profile_window_capture_preserves_counters_and_gating() {
    let profiler = BsrProfiler::new(false);
    profiler.add_tick(3);
    profiler.try_capture_window();
    assert!(profiler.latest().is_none());
    profiler.set_enabled(true);
    profiler.add_tick(3);
    profiler.add_sends(2);
    profiler.add_phase_micros(BsrPhase::Drain, 12);
    profiler.add_bundle_emitted(2, 100, 50, 7, true);
    profiler.try_capture_window();
    assert!(profiler.latest().is_none()); // Five-second gate still applies.
    profiler.last_capture_micros.store(0, Ordering::Relaxed);
    profiler.try_capture_window();
    let snapshot = profiler.latest().unwrap();
    assert_eq!(
        (snapshot.ticks, snapshot.messages, snapshot.sends),
        (1, 3, 2)
    );
    assert_eq!(snapshot.drain_micros, 12);
    assert_eq!(snapshot.bundle_messages, 2);
    assert_eq!(snapshot.bundle_raw_bytes, 100);
    assert_eq!(snapshot.bundle_compressed_bytes, 50);
    assert_eq!(snapshot.bundle_zstd_micros, 7);
    assert_eq!(profiler.tick_count.load(Ordering::Relaxed), 0);
    profiler.try_capture_window();
    assert_eq!(profiler.latest().unwrap().captured_at, snapshot.captured_at);
}

fn test_diagnostics() -> AvatarSyncDiagnostics {
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    AvatarSyncDiagnostics {
        observer_id: OnceLock::new(),
        observer_file: Some(dir.join("observer.id")),
        start_marker: dir.join("start"),
        output_path: dir.join("pairs.csv"),
        global_output_path: dir.join("pairs.global.csv"),
        window_duration: Duration::from_secs(60),
        state: parking_lot::Mutex::default(),
    }
}

#[test]
fn late_observer_does_not_shift_the_server_capture() {
    let diagnostics = test_diagnostics();
    let counters = AvatarSyncCounters::default();
    let dir = diagnostics.start_marker.parent().unwrap();
    std::fs::create_dir(dir).unwrap();
    let states = DashMap::new();
    let tracking = DashMap::new();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    assert!(!diagnostics.global_output_path.exists());
    std::fs::write(&diagnostics.start_marker, "").unwrap();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    let start = diagnostics.state.lock().started_at.unwrap();
    assert!(diagnostics.observer_id.get().is_none());
    let samples = std::fs::read_to_string(&diagnostics.global_output_path).unwrap();
    assert!(samples.lines().nth(1).unwrap().starts_with("0,"));
    std::fs::write(diagnostics.observer_file.as_ref().unwrap(), "42").unwrap();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    assert_eq!(diagnostics.observer_id.get(), Some(&42));
    assert_eq!(diagnostics.state.lock().started_at, Some(start));
    std::fs::remove_dir_all(dir).unwrap();
}

async fn connect_avatar_receiver(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<basis_transport::ServerEvent>,
) -> (tokio::net::UdpSocket, basis_transport::PeerSession) {
    use basis_protocol::io::NetWriter;
    use basis_transport::{PacketProperty, ServerEvent};
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut request = NetWriter::new();
    request.put_u8(PacketProperty::ConnectRequest as u8);
    request.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
    request.put_i64(1);
    request.put_i32(0);
    request.put_u8(16);
    request.put_bytes(&[0; 16]);
    request.put_bytes(b"test");
    client
        .send_to(request.as_slice(), transport.local_addr().unwrap())
        .await
        .unwrap();
    let Some(ServerEvent::ConnectionRequest(request)) =
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
    else {
        panic!("expected connection request");
    };
    (client, transport.accept_session(&request).await.unwrap())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn partial_flush_counts_accepted_prefix_and_only_successful_observers() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_a, first) = connect_avatar_receiver(&transport, &mut events).await;
    let (_b, failed) = connect_avatar_receiver(&transport, &mut events).await;
    let (_c, last) = connect_avatar_receiver(&transport, &mut events).await;
    let sender = transport.dedicated_unreliable_sender().unwrap();
    let batch = |session: &basis_transport::PeerSession, size| {
        (
            session.clone(),
            OutboundAvatarBatch {
                receiver: session.peer_id(),
                sends: vec![OutboundAvatarSend::Owned {
                    sender_id: Some(7),
                    channel: channels::PLAYER_AVATAR_HIGH,
                    payload: Bytes::from(vec![0; size]),
                    patch: None,
                }],
                diagnostic_items: vec![(7, 3, false)],
                logical_sends: 1,
                plan: None,
            },
        )
    };
    for (observer, expected) in [(&first, 1), (&failed, 0), (&last, 1)] {
        let mut system = AvatarSyncSystem::new(receiver_build_test_config());
        let diagnostics = test_diagnostics();
        diagnostics.observer_id.set(observer.peer_id()).unwrap();
        Arc::get_mut(&mut system.inner).unwrap().diagnostics = Some(diagnostics);
        let diagnostics = system.diagnostics.as_ref().unwrap();
        let groups = vec![batch(&first, 20), batch(&failed, 65_536), batch(&last, 20)];
        assert!(flush_receiver_groups_parallel(sender.clone(), groups, &system, 1, true).is_err());
        assert_eq!(
            system.counters.sendmmsg_datagrams.load(Ordering::Relaxed),
            1
        );
        let counts = diagnostics.state.lock().pair_counts[&7];
        assert_eq!(counts.built_full, 1);
        assert_eq!(counts.queue_ok_full, expected);
    }
    transport.shutdown();
}

#[tokio::test]
async fn flush_counts_only_mtu_eligible_sends_with_and_without_extended_metrics() {
    use basis_protocol::config::ServerConfig;

    let (transport, mut events) = TransportHandle::bind_with_server_config(
        "127.0.0.1:0".parse().unwrap(),
        &ServerConfig {
            mtu_override: 900,
            ..ServerConfig::default()
        },
    )
    .await
    .unwrap();
    let (_client, session) = connect_avatar_receiver(&transport, &mut events).await;
    let receiver = session.peer_id();
    let pose = vec![0; 1 + BitQuality::High.payload_len()];
    let mut oversized = pose.clone();
    oversized.extend_from_slice(&[4, 0]);
    for index in 0..4 {
        oversized.extend_from_slice(&[250, index]);
        oversized.extend_from_slice(&[0; 250]);
    }
    for extended in [false, true] {
        let system = AvatarSyncSystem::new(AvatarSyncConfig {
            collect_extended_metrics: extended,
            enable_bsr_profiling: true,
            enable_bundle_compression: false,
            ..receiver_build_test_config()
        });
        // Only the receiver has a transport session. Its batch contains two
        // logical sends before filtering and just one after filtering.
        for id in [receiver, 7, 8] {
            system.register_player(id);
            let (channel, payload) = if id == 8 {
                (channels::PLAYER_AVATAR_HIGH_ADDITIONAL, &oversized)
            } else {
                (channels::PLAYER_AVATAR_HIGH, &pose)
            };
            system
                .upsert_from_channel_payload(id, channel, payload)
                .unwrap();
        }
        system
            .flush_tick(&transport, &|| vec![receiver, 7, 8])
            .unwrap();
        assert_eq!(system.profiler.send_count.load(Ordering::Relaxed), 1);
        let stats = system.stats();
        assert_eq!(stats.outbound_logical_avatar_sends, u64::from(extended));
        assert_eq!(stats.outbound_messages, u64::from(extended));
        assert_eq!(stats.outbound_batches, u64::from(extended));
    }
    transport.shutdown();
}
