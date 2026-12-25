use super::*;

#[test]
fn voice_recipient_wire_vectors_use_u16_ids_in_both_count_formats() {
    let message = VoiceReceiversMessage {
        users: vec![7, 300],
    };
    for (large, expected) in [
        (false, &[2, 7, 0, 44, 1][..]),
        (true, &[2, 0, 7, 0, 44, 1][..]),
    ] {
        let mut writer = NetWriter::new();
        message.serialize(&mut writer, large).unwrap();
        assert_eq!(writer.as_slice(), expected);
        let mut reader = NetReader::new(expected);
        assert_eq!(
            VoiceReceiversMessage::deserialize(&mut reader, large).unwrap(),
            message
        );
        assert_eq!(reader.remaining(), 0);
        for len in 0..expected.len() {
            assert!(VoiceReceiversMessage::deserialize(
                &mut NetReader::new(&expected[..len]),
                large
            )
            .is_err());
        }
    }
}

#[test]
fn voice_recipient_counts_keep_the_existing_client_caps_without_wrapping() {
    let users: Vec<u16> = (0..=u16::MAX).collect();
    for (large, limit) in [(false, usize::from(u8::MAX)), (true, usize::from(u16::MAX))] {
        let mut writer = NetWriter::new();
        VoiceReceiversMessage::serialize_borrowed(&mut writer, &users, large).unwrap();
        let mut reader = NetReader::new(writer.as_slice());
        assert_eq!(
            VoiceReceiversMessage::deserialize(&mut reader, large)
                .unwrap()
                .users,
            &users[..limit]
        );
        assert_eq!(reader.remaining(), 0);
    }
}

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
