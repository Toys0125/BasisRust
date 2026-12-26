use super::*;
use crate::test_support::{test_connected_peer, test_ready_message};

#[test]
fn join_batch_framing_rejects_payloads_above_protocol_limit() {
    let record = |sequence| {
        Arc::new(JoinBroadcastRecord {
            sequence,
            peer_id: sequence as PeerId,
            revision: AtomicU64::new(0),
            payload: RwLock::new(vec![
                0;
                ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES / 2
                    + 1
            ]),
        })
    };
    assert!(frame_join_records(&[record(1), record(2)]).is_err());
}

#[test]
fn password_comparison_rejects_empty_and_preserves_utf8_and_mismatch_semantics() {
    assert!(!password_matches("", b""));
    assert!(!password_matches("", b"arbitrary"));
    assert!(!password_matches(" \t", b" \t"));
    assert!(!password_matches("default_password", b""));
    assert!(password_matches("default_password", b"default_password"));
    for index in 0..16 {
        let mut wrong = b"default_password".to_vec();
        wrong[index] ^= 1;
        assert!(!password_matches("default_password", &wrong));
    }
    assert!(!password_matches("default_password", b"default_password\0"));
    assert!(password_matches("páss🔑", "páss🔑".as_bytes()));
    assert!(!password_matches("páss🔑", b"pass"));
}

#[test]
fn identity_ttl_has_a_hard_bound_and_keeps_legitimate_batch_allowance() {
    assert_eq!(identity_challenge_ttl(0, -1), Duration::ZERO);
    assert_eq!(identity_challenge_ttl(0, 5000), Duration::from_secs(5));
    assert_eq!(identity_challenge_ttl(2000, 5000), Duration::from_secs(29));
    assert_eq!(
        identity_challenge_ttl(usize::MAX, i32::MAX),
        Duration::from_secs(60)
    );
}

#[test]
fn join_records_use_server_ready_batch_framing() {
    for padding in [0, 1024] {
        let mut ready = test_ready_message();
        ready
            .player_meta_data_message
            .player_display_name
            .push_str(&"x".repeat(padding));
        let payload = serialize_server_ready(2, &ready).unwrap();
        let record = Arc::new(JoinBroadcastRecord {
            sequence: 1,
            peer_id: 2,
            revision: AtomicU64::new(0),
            payload: RwLock::new(payload.clone()),
        });
        let framed = frame_join_records(&[record]).unwrap();
        assert_eq!(&framed[..2], &[1, 0]);
        assert_eq!(framed[2], u8::from(padding != 0));
        if padding == 0 {
            assert_eq!(&framed[3..7], &(payload.len() as i32).to_le_bytes());
            assert_eq!(&framed[7..], payload);
        }
        let mut reader = NetReader::new(&framed);
        let batch = ServerReadyBatchMessage::deserialize(&mut reader).unwrap();
        assert_eq!(reader.remaining(), 0);
        assert_eq!(batch.count, 1);
        assert_eq!(batch.payload, payload);
        let mut records = NetReader::new(&batch.payload);
        assert_eq!(records.get_u16().unwrap(), 2);
        let decoded = ReadyMessage::deserialize(&mut records).unwrap();
        assert_eq!(
            decoded.player_meta_data_message,
            ready.player_meta_data_message
        );
        assert_eq!(
            decoded.local_avatar_sync_message,
            ready.local_avatar_sync_message
        );
        assert_eq!(records.remaining(), 0);
    }
}

#[test]
fn join_batches_round_trip_large_single_ready_records() {
    // A first record is allowed to exceed the 32 KiB batching target.
    // Exercise both compressible and incompressible avatar data through
    // the pending-join producer, batch framing and protocol readers.
    for avatar_len in [40_000, usize::from(u16::MAX)] {
        for compressible in [true, false] {
            let mut ready = test_ready_message();
            let mut random = 0x1234_5678u32;
            ready.client_avatar_change_message.byte_array = (0..avatar_len)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 17;
                    random ^= random << 5;
                    if compressible {
                        0
                    } else {
                        random as u8
                    }
                })
                .collect();
            let payload = serialize_server_ready(2, &ready).unwrap();
            assert!(payload.len() > ServerReadyBatchMessage::MAX_PAYLOAD_BYTES);
            let mut state = JoinBroadcastState::default();
            state.register_peer(test_connected_peer(1), vec![1]);
            let mut peer = test_connected_peer(2);
            peer.ready = ready.clone();
            state.register_peer(peer, payload.clone());
            // A following record must stay separate from the large one.
            let other = test_connected_peer(3);
            state.register_peer(
                other.clone(),
                serialize_server_ready(3, &other.ready).unwrap(),
            );
            state.mark_initial_history_queued(1);
            let batches = state.take_batches(1);
            assert_eq!(batches.len(), 2);
            assert_eq!(batches[0].len(), 1);
            let framed = frame_join_records(&batches[0]).unwrap();
            if compressible {
                assert_eq!(framed[2], 1);
            }
            let mut reader = NetReader::new(&framed);
            let batch = ServerReadyBatchMessage::deserialize(&mut reader).unwrap();
            assert_eq!(reader.remaining(), 0);
            assert_eq!(batch.count, 1);
            assert_eq!(batch.payload, payload);
            let mut raw = NetWriter::new();
            raw.put_u16(1);
            raw.put_bool(false);
            raw.put_i32(payload.len() as i32);
            raw.put_bytes(&payload);
            assert_eq!(
                ServerReadyBatchMessage::deserialize(&mut NetReader::new(raw.as_slice())).unwrap(),
                batch
            );
            let mut records = NetReader::new(&batch.payload);
            assert_eq!(records.get_u16().unwrap(), 2);
            let decoded = ReadyMessage::deserialize(&mut records).unwrap();
            assert_eq!(
                decoded.client_avatar_change_message.byte_array,
                ready.client_avatar_change_message.byte_array
            );
            assert_eq!(records.remaining(), 0);
        }
    }
}

#[test]
fn join_batches_wait_for_initial_history_and_preserve_order() {
    let mut state = JoinBroadcastState::default();
    assert!(state
        .register_peer(test_connected_peer(1), vec![1])
        .is_empty());
    let existing = state.register_peer(test_connected_peer(2), vec![2]);
    assert_eq!(
        existing.iter().map(|peer| peer.id).collect::<Vec<_>>(),
        vec![1]
    );
    assert!(state.ready_targets().is_empty());

    state.mark_initial_history_queued(1);
    state.mark_initial_history_queued(2);
    let first_batches = state.take_batches(1);
    assert_eq!(first_batches.len(), 1);
    assert_eq!(first_batches[0].len(), 1);
    assert_eq!(first_batches[0][0].sequence, 1);
    assert!(state.take_batches(2).is_empty());
}

#[test]
fn join_ready_updates_refresh_pending_spawn_and_history() {
    let mut state = JoinBroadcastState::default();
    let peer_one = test_connected_peer(1);
    let peer_two = test_connected_peer(2);
    state.register_peer(
        peer_one.clone(),
        serialize_server_ready(peer_one.id, &peer_one.ready).unwrap(),
    );
    state.register_peer(
        peer_two.clone(),
        serialize_server_ready(peer_two.id, &peer_two.ready).unwrap(),
    );

    let mut updated_two = peer_two.ready.clone();
    updated_two.client_avatar_change_message.arm_scale = 1.75;
    state
        .update_peer_ready(peer_two.id, updated_two.clone())
        .unwrap();

    state.mark_initial_history_queued(peer_one.id);
    let pending = state.take_batches(peer_one.id);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].len(), 1);
    assert_eq!(pending[0][0].revision.load(Ordering::Acquire), 1);
    assert_eq!(
        *pending[0][0].payload.read(),
        serialize_server_ready(peer_two.id, &updated_two).unwrap()
    );

    let mut updated_one = peer_one.ready.clone();
    updated_one.client_avatar_change_message.torso_scale = 1.25;
    state
        .update_peer_ready(peer_one.id, updated_one.clone())
        .unwrap();

    let peer_three = test_connected_peer(3);
    let existing = state.register_peer(
        peer_three.clone(),
        serialize_server_ready(peer_three.id, &peer_three.ready).unwrap(),
    );
    let current_one = existing.iter().find(|peer| peer.id == peer_one.id).unwrap();
    assert_eq!(
        current_one.ready.client_avatar_change_message.torso_scale,
        updated_one.client_avatar_change_message.torso_scale
    );
}

#[test]
fn removing_a_join_removes_it_from_pending_targets() {
    let mut state = JoinBroadcastState::default();
    state.register_peer(test_connected_peer(1), vec![1]);
    state.register_peer(test_connected_peer(2), vec![2]);
    state.mark_initial_history_queued(1);
    state.remove_peer(2);
    assert!(state.take_batches(1).is_empty());
}

#[test]
fn structured_reject_payload_matches_current_wire() {
    let payload = structured_reject_payload(
        channels::REJECT_KIND_VERSION_MISMATCH,
        SERVER_VERSION,
        SERVER_VERSION - 1,
        "Update required",
    )
    .unwrap();
    let mut reader = NetReader::new(&payload);
    assert_eq!(reader.get_u32().unwrap(), channels::REJECT_MAGIC);
    assert_eq!(
        reader.get_u8().unwrap(),
        channels::REJECT_KIND_VERSION_MISMATCH
    );
    assert_eq!(reader.get_u16().unwrap(), SERVER_VERSION);
    assert_eq!(reader.get_u16().unwrap(), SERVER_VERSION - 1);
    assert_eq!(reader.get_string().unwrap(), "Update required");
}
