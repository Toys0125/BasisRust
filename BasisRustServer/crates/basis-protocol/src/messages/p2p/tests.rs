use super::*;

#[test]
fn p2p_signal_carries_current_ephemeral_key_field() {
    let message = BasisP2PSignalMessage {
        other_player_id: 42,
        session_token: "token".to_string(),
        ephemeral_public_key: Some([7u8; 32]),
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        BasisP2PSignalMessage::deserialize(&mut reader).unwrap(),
        message
    );
    assert_eq!(reader.remaining(), 0);
}
