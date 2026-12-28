use super::*;

#[test]
fn scene_data_message_order_matches_csharp() {
    let message = SceneDataMessage {
        message_index: 42,
        recipients: vec![7, 8],
        payload: vec![1, 2],
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), &[42, 0, 2, 0, 7, 0, 8, 0, 1, 2]);
}
