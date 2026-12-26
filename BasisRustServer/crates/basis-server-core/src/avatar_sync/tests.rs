use super::frames::LazyQualityFrame;
use super::*;
use basis_protocol::avatar::BitQuality;

#[test]
fn cloned_sync_shares_state_and_reconfiguration_preserves_in_flight_ticks() {
    let mut system = AvatarSyncSystem::new(receiver_build_test_config());
    let handle = system.clone();
    assert!(Arc::ptr_eq(&system.inner, &handle.inner));
    let old_tick = Arc::clone(&handle.config.read());
    let pairs = Arc::new(DashMap::new());
    system.set_offloaded_pairs(Arc::clone(&pairs));
    let mut config = receiver_build_test_config();
    config.send_phase_budget_percent = 63;
    system.update_config(config);
    let new_tick = Arc::clone(&handle.config.read());
    assert!(!Arc::ptr_eq(&old_tick.offloaded_pairs, &pairs));
    assert!(Arc::ptr_eq(&new_tick.offloaded_pairs, &pairs));
    assert_eq!(old_tick.settings.send_phase_budget_percent, 0);
    assert_eq!(new_tick.settings.send_phase_budget_percent, 63);
    assert!(!Arc::ptr_eq(&old_tick.workers, &new_tick.workers));
    assert!(Arc::ptr_eq(&old_tick.advisor, &new_tick.advisor));

    system.register_player(7);
    assert!(handle.is_player_registered(7));
    handle.remove_player(7);
    assert!(!system.is_player_registered(7));
}

#[test]
fn send_settings_refresh_isolated_from_old_ticks_and_unrelated_edits() {
    let mut settings = receiver_build_test_config();
    let system = AvatarSyncSystem::new(settings.clone());
    let before = system.config.read().workers.clone();
    settings.bundle_zstd_level += 1;
    system.update_config(settings.clone());
    assert!(Arc::ptr_eq(&before, &system.config.read().workers));
    settings.max_degree_of_parallelism = 1;
    system.update_config(settings.clone());
    let pinned = system.config.read().workers.clone();
    assert!(!Arc::ptr_eq(&before, &pinned));
    settings.send_phase_budget_percent = 70;
    system.update_config(settings);
    pinned.lock().record(1_000, 1, 4, Duration::from_millis(1));
    let send = system.stats().send;
    assert_eq!((send.workers, send.cap, send.budget_percent), (1, 1, 70));
    assert_eq!(send.pairs_per_worker_ms, 0.0);
}

pub(super) fn receiver_build_test_config() -> AvatarSyncConfig {
    AvatarSyncConfig {
        max_degree_of_parallelism: 0,
        send_phase_budget_percent: 0,
        default_interval_ms: 1,
        base_multiplier: 1.0,
        increase_rate: 0.005,
        high_distance_sq: 1.0e6,
        medium_distance_sq: 1.0e7,
        low_distance_sq: 1.0e8,
        enable_bundle_compression: true,
        enable_bundle_zstd: false,
        bundle_zstd_delta_bundles: false,
        bundle_zstd_level: -2,
        enable_delta_compression: false,
        delta_keyframe_interval_ms: 500,
        delta_keyframe_max_interval_ms: 2000,
        strip_additional_data_at_low_quality: true,
        bundle_min_messages: 4,
        bundle_min_bytes: 128,
        min_receiver_slices: 1,
        max_receiver_slices: MAX_SLICE_COUNT,
        tick_budget_ms: DEFAULT_AVATAR_TICK_BUDGET_MS,
        receiver_cycle_budget_ms: DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
        receiver_flush_lanes: DEFAULT_RECEIVER_FLUSH_LANES,
        sendmmsg: true,
        enable_compute_offload: false,
        compute_device: String::new(),
        compute_distance_update_interval_ticks: 32,
        enable_bsr_profiling: true,
        collect_extended_metrics: true,
    }
}

pub(super) fn register_test_peers(system: &AvatarSyncSystem, peers: &[PeerFrame]) {
    let mut live = system.live_players.write();
    system.membership_generation.fetch_add(1, Ordering::Relaxed);
    for (id, state) in peers {
        live.insert(*id, state.incarnation);
        system
            .generation
            .fetch_max(state.incarnation + 1, Ordering::Relaxed);
    }
}

pub(super) fn test_frame(
    peer_id: PeerId,
    sequence: u8,
    value: u8,
    extras: bool,
) -> Arc<LazyQualityFrame> {
    LazyQualityFrame::new(
        &BsrProfiler::new(false),
        peer_id,
        sequence,
        BitQuality::High,
        &vec![value; BitQuality::High.payload_len()],
        if extras { &[0] } else { &[] },
        true,
    )
    .unwrap()
}

pub(super) fn receiver_build_test_peers_from_ids(
    peer_ids: impl IntoIterator<Item = PeerId>,
    changed: &[(PeerId, u64)],
) -> Vec<PeerFrame> {
    peer_ids
        .into_iter()
        .map(|peer_id| {
            let generation = changed
                .iter()
                .find_map(|(id, generation)| (*id == peer_id).then_some(*generation))
                .unwrap_or(1);
            let payload = (0..BitQuality::High.payload_len())
                .map(|offset| (offset as u8).wrapping_mul(31).wrapping_add(peer_id as u8))
                .collect::<Vec<_>>();
            let frame = LazyQualityFrame::new(
                &BsrProfiler::new(false),
                peer_id,
                generation as u8,
                BitQuality::High,
                &payload,
                &[],
                true,
            )
            .unwrap();
            (
                peer_id,
                Arc::new(PlayerAvatarState::new(
                    1,
                    [peer_id as f32, 0.0, 0.0],
                    generation,
                    generation as u8,
                    frame,
                    Instant::now(),
                )),
            )
        })
        .collect()
}

pub(super) async fn connect_avatar_receiver(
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
