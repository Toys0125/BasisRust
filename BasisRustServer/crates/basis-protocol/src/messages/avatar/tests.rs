use super::*;

#[test]
fn empty_ready_and_additional_movement_sections_have_distinct_link_framing() {
    let sync = LocalAvatarSyncMessage {
        linked_avatar_index: 9,
        ..LocalAvatarSyncMessage::empty_high()
    };
    let mut writer = NetWriter::new();
    sync.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[1 + sync.array.len()..], &[0]);
    writer.clear();
    sync.serialize_for_channel(&mut writer, true).unwrap();
    assert_eq!(&writer.as_slice()[sync.array.len()..], &[0, 9]);
}

#[test]
fn avatar_load_data_checks_byte_length_and_preserves_valid_wire_bytes() {
    for length in [0, 3, 65535, 65536] {
        let message = AvatarLoadDataMessage {
            message_index: 7,
            who_sent_us_this: 0x1234,
            payload: vec![0x42; length],
        };
        let mut writer = NetWriter::new();
        let result = message.serialize(&mut writer);
        if length > usize::from(u16::MAX) {
            assert_eq!(
                result,
                Err(crate::io::NetWriteError::LengthOverflow { length, max: 65535 })
            );
            assert_eq!(writer.as_slice(), &[7, 0x34, 0x12]);
        } else {
            result.unwrap();
            let mut expected = vec![7, 0x34, 0x12];
            expected.extend_from_slice(&(length as u16).to_le_bytes());
            expected.extend_from_slice(&message.payload);
            assert_eq!(writer.as_slice(), expected);
            let mut reader = NetReader::new(writer.as_slice());
            assert_eq!(
                AvatarLoadDataMessage::deserialize(&mut reader).unwrap(),
                message
            );
            assert_eq!(reader.remaining(), 0);
        }
    }
}

#[test]
fn movement_channel_sync_omits_quality_byte() {
    let sync = LocalAvatarSyncMessage::empty_high();
    let mut writer = NetWriter::new();
    sync.serialize_for_channel(&mut writer, false).unwrap();
    assert_eq!(writer.len(), BitQuality::High.payload_len());
}

#[test]
fn avatar_change_v54_body_fit_round_trips() {
    let message = ClientAvatarChangeMessage {
        load_mode: 1,
        byte_array: vec![1, 2, 3],
        local_avatar_index: 7,
        arm_scale: 0.75,
        leg_scale: 1.25,
        torso_scale: 1.0,
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    let decoded = ClientAvatarChangeMessage::deserialize(&mut reader).unwrap();
    assert_eq!(decoded.load_mode, message.load_mode);
    assert_eq!(decoded.byte_array, message.byte_array);
    assert_eq!(decoded.local_avatar_index, message.local_avatar_index);
    assert!((decoded.arm_scale - message.arm_scale).abs() < 0.00002);
    assert!((decoded.leg_scale - message.leg_scale).abs() < 0.00002);
    assert!((decoded.torso_scale - message.torso_scale).abs() < 0.00002);
}

#[test]
fn body_fit_only_payload_round_trips_current_channel14_wire() {
    let message = ClientBodyFitMessage {
        arm_scale: 0.75,
        leg_scale: 1.25,
        torso_scale: 1.0,
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    assert_eq!(writer.len(), 6);

    let mut reader = NetReader::new(writer.as_slice());
    let decoded = ClientBodyFitMessage::deserialize(&mut reader).unwrap();
    assert!((decoded.arm_scale - message.arm_scale).abs() < 0.00002);
    assert!((decoded.leg_scale - message.leg_scale).abs() < 0.00002);
    assert!((decoded.torso_scale - message.torso_scale).abs() < 0.00002);

    let server = ServerBodyFitMessage {
        player_id: 513,
        body_fit: message,
    };
    let mut writer = NetWriter::new();
    server.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[..2], &513u16.to_le_bytes());
    assert_eq!(writer.len(), 8);
}

#[test]
fn additional_avatar_data_uses_byte_len_and_message_index() {
    let item = AdditionalAvatarData {
        message_index: 9,
        data: vec![1, 2, 3],
    };
    let mut writer = NetWriter::new();
    item.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), &[3, 9, 1, 2, 3]);
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        AdditionalAvatarData::deserialize(&mut reader).unwrap(),
        item
    );
}

#[test]
fn additional_avatar_data_rejects_oversize_without_truncating() {
    let maximum = AdditionalAvatarData {
        message_index: 9,
        data: vec![0xa5; usize::from(u8::MAX)],
    };
    let mut writer = NetWriter::new();
    maximum.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[..2], &[u8::MAX, 9]);
    assert_eq!(writer.len(), 257);
    assert_eq!(
        AdditionalAvatarData::deserialize(&mut NetReader::new(writer.as_slice())).unwrap(),
        maximum
    );

    let oversized = AdditionalAvatarData {
        data: vec![0xa5; 256],
        ..maximum
    };
    let mut writer = NetWriter::new();
    writer.put_u8(0x42);
    assert!(matches!(
        oversized.serialize(&mut writer),
        Err(crate::io::NetWriteError::LengthOverflow {
            length: 256,
            max: 255
        })
    ));
    assert_eq!(writer.as_slice(), &[0x42]);

    let avatar = LocalAvatarSyncMessage {
        additional_avatar_datas: vec![oversized],
        ..LocalAvatarSyncMessage::empty_high()
    };
    assert!(avatar.serialize(&mut NetWriter::new()).is_err());
    assert!(avatar
        .serialize_for_channel(&mut NetWriter::new(), true)
        .is_err());
}

#[test]
fn local_avatar_rejects_missing_minimum_additional_entry_bytes() {
    let mut writer = NetWriter::new();
    writer.put_u8(BitQuality::High as u8);
    writer.put_bytes(&vec![0; BitQuality::High.payload_len()]);
    writer.put_u8(2); // two additional entries
    writer.put_u8(7); // linked avatar index
    writer.put_u8(0); // only one empty entry is present
    let mut reader = NetReader::new(writer.as_slice());
    assert!(matches!(
        LocalAvatarSyncMessage::deserialize(&mut reader),
        Err(crate::io::NetReadError::Underflow {
            needed: 3,
            remaining: 2
        })
    ));
    assert_eq!(reader.remaining(), 2);
}

#[test]
fn ready_avatar_keeps_unknown_quality_bytes_and_uses_the_high_layout() {
    let sync = LocalAvatarSyncMessage {
        data_quality_level: 0xff,
        ..LocalAvatarSyncMessage::empty_high()
    };
    let mut writer = NetWriter::new();
    sync.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        LocalAvatarSyncMessage::deserialize(&mut reader).unwrap(),
        sync
    );
    assert_eq!(reader.remaining(), 0);
}
