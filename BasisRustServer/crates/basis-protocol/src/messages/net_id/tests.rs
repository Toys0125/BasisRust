use super::*;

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
