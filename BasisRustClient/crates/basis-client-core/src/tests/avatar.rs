use super::protocol::read_raw_len_string;
use super::write_packed_bits_reference;
use crate::avatar::{
    parse_server_avatar_metadata, unity_interval_tick_due, PoseState, ServerAvatarMetadata,
};
use crate::config::Config;
use crate::wire::avatar_change;
use basis_protocol::avatar::BitQuality;
use basis_protocol::avatar_delta::apply_delta;
use basis_protocol::channels;
use basis_protocol::io::{NetReader, NetWriter};
use basis_protocol::messages::{
    AdditionalAvatarData, BasisDeserialize, BasisSerialize, ClientMetaDataMessage,
};
use flate2::read::DeflateDecoder;
use std::io::Read;
use std::time::SystemTime;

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
    let mut writer = NetWriter::new();
    ClientMetaDataMessage {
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
        assert_eq!(packet[2], BitQuality::High as u8);
        assert_eq!(packet[4], baseline_sequence);
        let (reconstructed, _) = apply_delta(&baseline, &packet[5..], BitQuality::High).unwrap();
        assert_eq!(&reconstructed, expected);
    }
    let later_keyframe = packets
        .iter()
        .find(|(elapsed, packet, _)| packet[1] == channels::PLAYER_AVATAR_HIGH && *elapsed >= 0.53)
        .expect("500ms keyframe deadline should emit a new keyframe");
    assert!(later_keyframe.0 >= 0.53);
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
    let mut reader = NetReader::new(bytes);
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
