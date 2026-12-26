use super::*;

#[test]
fn assignment_batches_use_a_checked_count_and_litenetlib_ids() {
    let bytes = b"\x02\0\x02\0x\x34\x12\x03\0\xc3\xa9\xff\xff";
    let mut reader = NetReader::new(bytes);
    let batch = ServerUniqueIdMessages::deserialize(&mut reader).unwrap();
    assert_eq!(reader.remaining(), 0);
    assert_eq!(batch.messages.len(), 2);
    for (entry, (name, id)) in batch.messages.iter().zip([("x", 0x1234), ("é", u16::MAX)]) {
        assert_eq!(entry.net_id_message.player_id, name);
        assert_eq!(entry.ushort_unique_id_message.unique_id_ushort, id);
    }
    let mut writer = NetWriter::new();
    batch.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), bytes);
    for len in 0..bytes.len() {
        assert!(ServerUniqueIdMessages::deserialize(&mut NetReader::new(&bytes[..len])).is_err());
    }
    assert!(ServerUniqueIdMessages::deserialize(&mut NetReader::new(&[255, 255])).is_err());
    assert!(
        ServerUniqueIdMessages::deserialize(&mut NetReader::new(&[0, 0]))
            .unwrap()
            .messages
            .is_empty()
    );
}

#[test]
fn ownership_message_order_matches_csharp() {
    let mut writer = NetWriter::new();
    OwnershipTransferMessage {
        player_id: 7,
        ownership_id: "object".to_string(),
    }
    .serialize(&mut writer)
    .unwrap();
    assert_eq!(&writer.as_slice()[0..2], &7u16.to_le_bytes());
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        OwnershipTransferMessage::deserialize(&mut reader).unwrap(),
        OwnershipTransferMessage {
            player_id: 7,
            ownership_id: "object".to_string()
        }
    );
}
