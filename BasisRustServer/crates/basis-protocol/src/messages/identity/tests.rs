use super::*;

#[test]
fn empty_metadata_fields_serialize_as_failure() {
    let mut writer = NetWriter::new();
    ClientMetaDataMessage {
        player_uuid: String::new(),
        player_display_name: String::new(),
        player_platform: String::new(),
    }
    .serialize(&mut writer)
    .unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    let decoded = ClientMetaDataMessage::deserialize(&mut reader).unwrap();
    assert_eq!(decoded.player_uuid, "Failure");
    assert_eq!(decoded.player_display_name, "Failure");
    assert_eq!(decoded.player_platform, "Failure");
}
