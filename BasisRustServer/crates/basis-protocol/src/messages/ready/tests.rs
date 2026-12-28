use super::*;
use crate::avatar::BitQuality;
use crate::messages::decompress_permission_extras;
use flate2::{write::DeflateEncoder, Compression};
use std::io::Write;

#[test]
fn nested_ready_message_propagates_string_overflow() {
    let message = ReadyMessage {
        player_meta_data_message: ClientMetaDataMessage {
            player_uuid: "id".to_string(),
            player_display_name: "é".repeat(32767) + "a",
            player_platform: "Headless".to_string(),
        },
        client_avatar_change_message: ClientAvatarChangeMessage {
            load_mode: 0,
            byte_array: Vec::new(),
            local_avatar_index: 0,
            arm_scale: 1.0,
            leg_scale: 1.0,
            torso_scale: 1.0,
        },
        local_avatar_sync_message: LocalAvatarSyncMessage::empty_high(),
    };
    assert_eq!(
        message.serialize(&mut NetWriter::new()),
        Err(crate::io::NetWriteError::LengthOverflow {
            length: 65535,
            max: 65534,
        })
    );
}

#[test]
fn ready_message_order_is_metadata_avatar_sync() {
    let ready = ReadyMessage {
        player_meta_data_message: ClientMetaDataMessage {
            player_uuid: "uuid".to_string(),
            player_display_name: "name".to_string(),
            player_platform: "Headless".to_string(),
        },
        client_avatar_change_message: ClientAvatarChangeMessage {
            load_mode: 1,
            byte_array: vec![9, 8, 7],
            local_avatar_index: 0,
            arm_scale: 1.0,
            leg_scale: 1.0,
            torso_scale: 1.0,
        },
        local_avatar_sync_message: LocalAvatarSyncMessage::empty_high(),
    };
    let mut writer = NetWriter::new();
    ready.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        ClientMetaDataMessage::deserialize(&mut reader)
            .unwrap()
            .player_uuid,
        "uuid"
    );
    assert_eq!(
        ClientAvatarChangeMessage::deserialize(&mut reader)
            .unwrap()
            .byte_array,
        vec![9, 8, 7]
    );
    assert_eq!(reader.get_u8().unwrap(), BitQuality::High as u8);
}

#[test]
fn server_ready_serializes_player_id_before_ready_message() {
    let message = ServerReadyMessage {
        player_id_message: PlayerIdMessage { player_id: 513 },
        local_ready_message: ReadyMessage {
            player_meta_data_message: ClientMetaDataMessage {
                player_uuid: "uuid".to_string(),
                player_display_name: "name".to_string(),
                player_platform: "platform".to_string(),
            },
            client_avatar_change_message: ClientAvatarChangeMessage {
                load_mode: 0,
                byte_array: Vec::new(),
                local_avatar_index: 0,
                arm_scale: 1.0,
                leg_scale: 1.0,
                torso_scale: 1.0,
            },
            local_avatar_sync_message: LocalAvatarSyncMessage::empty_high(),
        },
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[..2], &513u16.to_le_bytes());
}

#[test]
fn server_ready_batch_round_trips_current_v54_framing() {
    let payload = vec![0x41; 512];
    let message = ServerReadyBatchMessage {
        count: 3,
        payload: payload.clone(),
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    let decoded = ServerReadyBatchMessage::deserialize(&mut reader).unwrap();
    assert_eq!(decoded.count, 3);
    assert_eq!(decoded.payload, payload);
}

#[test]
fn server_ready_batch_accepts_payload_at_decompression_limit() {
    let payload = vec![0x41; ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES];
    let message = ServerReadyBatchMessage { count: 1, payload };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();

    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        ServerReadyBatchMessage::deserialize(&mut reader).unwrap(),
        message
    );
}

#[test]
fn server_ready_batch_rejects_compressed_payload_above_limit() {
    let payload = vec![0x41; ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES + 1];
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&payload).unwrap();
    let compressed = encoder.finish().unwrap();

    let mut writer = NetWriter::new();
    writer.put_u16(1);
    writer.put_bool(true);
    writer.put_i32(compressed.len() as i32);
    writer.put_bytes(&compressed);
    let mut reader = NetReader::new(writer.as_slice());
    assert!(ServerReadyBatchMessage::deserialize(&mut reader).is_err());
}

#[test]
fn server_ready_batch_rejects_oversized_uncompressed_payload() {
    let payload = vec![0x41; ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES + 1];
    let mut writer = NetWriter::new();
    writer.put_u16(1);
    writer.put_bool(false);
    writer.put_i32(payload.len() as i32);
    writer.put_bytes(&payload);
    let mut reader = NetReader::new(writer.as_slice());
    assert!(ServerReadyBatchMessage::deserialize(&mut reader).is_err());
}

#[test]
fn server_ready_batch_writer_rejects_oversized_payload_without_writing() {
    let message = ServerReadyBatchMessage {
        count: 1,
        payload: vec![0; ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES + 1],
    };
    let mut writer = NetWriter::new();
    writer.put_u8(0xa5);
    assert!(matches!(
        message.serialize(&mut writer),
        Err(crate::io::NetWriteError::LengthOverflow { .. })
    ));
    assert_eq!(writer.as_slice(), &[0xa5]);
}

#[test]
fn server_ready_batch_rejects_truncated_deflate_stream() {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(b"truncated payload").unwrap();
    let mut compressed = encoder.finish().unwrap();
    compressed.pop();
    let mut writer = NetWriter::new();
    writer.put_u16(1);
    writer.put_bool(true);
    writer.put_i32(compressed.len() as i32);
    writer.put_bytes(&compressed);
    let mut reader = NetReader::new(writer.as_slice());
    assert!(ServerReadyBatchMessage::deserialize(&mut reader).is_err());
}

#[test]
fn server_ready_batch_rejects_corrupt_deflate_stream() {
    let mut writer = NetWriter::new();
    writer.put_u16(1);
    writer.put_bool(true);
    writer.put_i32(4);
    writer.put_bytes(&[0xff, 0xff, 0xff, 0xff]);
    let mut reader = NetReader::new(writer.as_slice());
    assert!(ServerReadyBatchMessage::deserialize(&mut reader).is_err());
}

#[test]
fn ready_and_permission_deflate_reject_trailing_bytes() {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(b"custom.permission").unwrap();
    let mut compressed = encoder.finish().unwrap();
    compressed.push(0xa5);
    let mut writer = NetWriter::new();
    writer.put_u16(1);
    writer.put_bool(true);
    writer.put_i32(compressed.len() as i32);
    writer.put_bytes(&compressed);
    assert!(ServerReadyBatchMessage::deserialize(&mut NetReader::new(writer.as_slice())).is_err());
    let mut extras = vec![1];
    extras.extend_from_slice(&compressed);
    assert!(decompress_permission_extras(&extras, 1).is_empty());
}
