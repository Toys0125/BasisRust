use super::*;
use crate::avatar::BitQuality;

#[test]
fn enum_wire_fallbacks_are_stable_for_every_byte() {
    for code in 0..=u8::MAX {
        assert_eq!(
            ContentShareType::from(code) as u8,
            if code <= 8 { code } else { 0 }
        );
        assert_eq!(
            AdminRequestMode::from(code) as u8,
            if code <= 97 { code } else { 255 }
        );
    }
}

#[test]
fn oversized_bytes_message_propagates_error_without_writing() {
    let message = BytesMessage {
        data: vec![0; usize::from(u16::MAX) + 1],
    };
    let mut writer = NetWriter::new();
    writer.put_u8(0xa5);
    assert_eq!(
        message.serialize(&mut writer),
        Err(crate::io::NetWriteError::LengthOverflow {
            length: 65536,
            max: 65535,
        })
    );
    assert_eq!(writer.as_slice(), &[0xa5]);
}

#[test]
fn bytes_message_round_trips() {
    let mut writer = NetWriter::new();
    BytesMessage {
        data: vec![1, 2, 3],
    }
    .serialize(&mut writer)
    .unwrap();
    assert_eq!(writer.as_slice(), &[3, 0, 1, 2, 3]);
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        BytesMessage::deserialize(&mut reader).unwrap(),
        BytesMessage {
            data: vec![1, 2, 3]
        }
    );
}

#[test]
fn count_bearing_messages_reject_impossible_counts_before_parsing_entries() {
    let malformed = [
        // Each count claims 65,535 entries but contains no entry bytes.
        vec![0xff, 0xff], // BasisMessageSubscribe
        vec![0xff, 0xff], // BasisMessageSupply
        vec![0xff, 0xff], // ServerLibraryMessage
        vec![0xff, 0xff], // VoiceReceiversMessage (large count)
    ];
    let mut reader = NetReader::new(&malformed[0]);
    assert!(BasisMessageSubscribe::deserialize(&mut reader).is_err());
    let mut reader = NetReader::new(&malformed[1]);
    assert!(BasisMessageSupply::deserialize(&mut reader).is_err());
    let mut reader = NetReader::new(&malformed[2]);
    assert!(ServerLibraryMessage::deserialize(&mut reader).is_err());
    let mut reader = NetReader::new(&malformed[3]);
    assert!(VoiceReceiversMessage::deserialize(&mut reader, true).is_err());

    let mut avatar_data = NetWriter::new();
    avatar_data.put_u16(1);
    avatar_data.put_u8(2);
    avatar_data.put_u8(3);
    avatar_data.put_u16(u16::MAX);
    assert!(AvatarDataMessage::deserialize(&mut NetReader::new(avatar_data.as_slice())).is_err());

    let mut scene_data = NetWriter::new();
    scene_data.put_u16(1);
    scene_data.put_u16(u16::MAX);
    assert!(SceneDataMessage::deserialize(&mut NetReader::new(scene_data.as_slice())).is_err());
}

#[test]
fn count_serializers_reject_values_the_wire_field_cannot_represent() {
    let mut writer = NetWriter::new();
    let oversized = BasisMessageSubscribe {
        ids: vec![1; usize::from(u16::MAX) + 1],
    };
    assert!(oversized.serialize(&mut writer).is_err());
    assert!(writer.is_empty());

    let oversized_avatar = LocalAvatarSyncMessage {
        data_quality_level: BitQuality::High as u8,
        array: Vec::new(),
        additional_avatar_datas: vec![
            AdditionalAvatarData {
                message_index: 1,
                data: Vec::new(),
            };
            usize::from(u8::MAX) + 1
        ],
        linked_avatar_index: 0,
    };
    assert!(oversized_avatar.serialize(&mut writer).is_err());
}

#[test]
fn maximum_wire_counts_round_trip_without_changing_their_encoding() {
    let subscribe = BasisMessageSubscribe {
        ids: (0..u16::MAX).collect(),
    };
    let mut writer = NetWriter::new();
    subscribe.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[..2], &u16::MAX.to_le_bytes());
    assert_eq!(
        BasisMessageSubscribe::deserialize(&mut NetReader::new(writer.as_slice())).unwrap(),
        subscribe
    );

    let avatar = LocalAvatarSyncMessage {
        data_quality_level: BitQuality::High as u8,
        array: vec![0; BitQuality::High.payload_len()],
        additional_avatar_datas: vec![
            AdditionalAvatarData {
                // The wire omits the message index when data is empty.
                message_index: 0,
                data: Vec::new(),
            };
            usize::from(u8::MAX)
        ],
        linked_avatar_index: 3,
    };
    let mut writer = NetWriter::new();
    avatar.serialize(&mut writer).unwrap();
    assert_eq!(
        LocalAvatarSyncMessage::deserialize(&mut NetReader::new(writer.as_slice())).unwrap(),
        avatar
    );
}
