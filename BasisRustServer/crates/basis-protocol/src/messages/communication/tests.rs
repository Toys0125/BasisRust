use super::*;

#[test]
fn chat_uses_payload_length_not_basis_string() {
    let chat = ChatMessage {
        payload: b"hello".to_vec(),
        play_notification_sound: true,
    };
    let mut writer = NetWriter::new();
    chat.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), &[5, 0, b'h', b'e', b'l', b'l', b'o', 1]);
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(ChatMessage::deserialize(&mut reader).unwrap(), chat);
}

#[test]
fn chat_preserves_sound_flag_and_defaults_missing_flag() {
    for flag in [false, true] {
        let wire = [1, 0, b'x', u8::from(flag)];
        let chat = ChatMessage::deserialize(&mut NetReader::new(&wire)).unwrap();
        assert_eq!(chat.play_notification_sound, flag);
        let mut writer = NetWriter::new();
        ServerChatMessage {
            player_id: 7,
            chat_message: chat,
        }
        .serialize(&mut writer)
        .unwrap();
        assert_eq!(writer.as_slice(), &[7, 0, 1, 0, b'x', u8::from(flag)]);
    }
    assert!(
        ChatMessage::deserialize(&mut NetReader::new(&[0, 0]))
            .unwrap()
            .play_notification_sound
    );
    let mut oversized = vec![1, 2]; // 513 bytes
    oversized.extend(vec![42; 513]);
    oversized.push(0);
    let chat = ChatMessage::deserialize(&mut NetReader::new(&oversized)).unwrap();
    assert_eq!(chat.payload.len(), 512);
    assert!(!chat.play_notification_sound);
}

#[test]
fn voice_recipient_small_count_still_reads_ushort_ids() {
    let bytes = [2, 7, 0, 44, 1];
    let mut reader = NetReader::new(&bytes);
    assert_eq!(
        VoiceReceiversMessage::deserialize(&mut reader, false).unwrap(),
        VoiceReceiversMessage {
            users: vec![7, 300]
        }
    );
}
