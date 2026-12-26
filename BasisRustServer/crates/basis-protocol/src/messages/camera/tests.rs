use super::*;

#[test]
fn pip_headers_share_the_same_ordered_transform_and_inactive_identity() {
    fn round_trip<T: BasisDeserialize + BasisSerialize>(bytes: &[u8]) -> T {
        let mut reader = NetReader::new(bytes);
        let message = T::deserialize(&mut reader).unwrap();
        assert_eq!(reader.remaining(), 0);
        let mut writer = NetWriter::new();
        message.serialize(&mut writer).unwrap();
        assert_eq!(writer.as_slice(), bytes);
        for len in 0..bytes.len() {
            assert!(T::deserialize(&mut NetReader::new(&bytes[..len])).is_err());
        }
        message
    }

    let transform: Vec<_> = [1.0f32, -2.0, 3.5, 0.25, -0.5, 0.75, 1.0]
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect();
    let client_position = round_trip::<ClientCameraPipPositionMessage>(&transform);
    assert_eq!(client_position.position_y, -2.0);
    assert_eq!(client_position.rotation_x, 0.25);
    let server_position =
        round_trip::<CameraPipPositionMessage>(&[&[0x34, 0x12], &transform[..]].concat());
    assert_eq!(server_position.player_id, 0x1234);
    assert_eq!(server_position.position_z, 3.5);
    let client_state = round_trip::<ClientCameraPipStateMessage>(&[&[1], &transform[..]].concat());
    assert!(client_state.is_active);
    assert_eq!(client_state.rotation_y, -0.5);
    let server_state = round_trip::<CameraPipStateMessage>(&[&[7, 0, 1], &transform[..]].concat());
    assert!(server_state.is_active);
    assert_eq!(server_state.player_id, 7);
    assert_eq!(server_state.rotation_z, 0.75);
    let inactive = round_trip::<ClientCameraPipStateMessage>(&[0]);
    assert_eq!(inactive.rotation_w, 1.0);
    let inactive = round_trip::<CameraPipStateMessage>(&[7, 0, 0]);
    assert_eq!(inactive.rotation_w, 1.0);
}

#[test]
fn inactive_pip_state_omits_transform() {
    let mut writer = NetWriter::new();
    CameraPipStateMessage {
        player_id: 1,
        is_active: false,
        position_x: 1.0,
        position_y: 2.0,
        position_z: 3.0,
        rotation_x: 0.0,
        rotation_y: 0.0,
        rotation_z: 0.0,
        rotation_w: 1.0,
    }
    .serialize(&mut writer)
    .unwrap();
    assert_eq!(writer.len(), 3);
}

#[test]
fn camera_countdown_message_is_player_id_then_seconds() {
    let mut writer = NetWriter::new();
    CameraCountdownMessage {
        player_id: 300,
        seconds: 5,
    }
    .serialize(&mut writer)
    .unwrap();
    assert_eq!(writer.as_slice(), &[44, 1, 5]);
}
