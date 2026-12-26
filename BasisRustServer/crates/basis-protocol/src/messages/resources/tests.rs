use super::*;

#[test]
fn server_library_message_has_ushort_count() {
    let message = ServerLibraryMessage {
        items: vec![ServerLibraryItem {
            mode: 2,
            url: "u".to_string(),
            password: "p".to_string(),
        }],
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    assert_eq!(&writer.as_slice()[..3], &[1, 0, 2]);
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        ServerLibraryMessage::deserialize(&mut reader).unwrap(),
        message
    );
}
