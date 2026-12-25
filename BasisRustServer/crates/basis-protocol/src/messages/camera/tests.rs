use super::*;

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
