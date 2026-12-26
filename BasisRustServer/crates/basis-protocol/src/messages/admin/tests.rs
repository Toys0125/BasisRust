use super::*;

#[test]
fn console_data_checks_byte_length_and_preserves_valid_wire_bytes() {
    for length in [0, 3, 65535, 65536] {
        let message = ConsoleData {
            message_index: 7,
            array: vec![0x42; length],
        };
        let mut writer = NetWriter::new();
        let result = message.serialize(&mut writer);
        if length > usize::from(u16::MAX) {
            assert_eq!(
                result,
                Err(crate::io::NetWriteError::LengthOverflow { length, max: 65535 })
            );
            // Only the preceding message header is written on failure.
            assert_eq!(writer.as_slice(), &[7]);
        } else {
            result.unwrap();
            let mut expected = vec![7];
            expected.extend_from_slice(&(length as u16).to_le_bytes());
            expected.extend_from_slice(&message.array);
            assert_eq!(writer.as_slice(), expected);
            let mut reader = NetReader::new(writer.as_slice());
            assert_eq!(ConsoleData::deserialize(&mut reader).unwrap(), message);
            assert_eq!(reader.remaining(), 0);
        }
    }
}

#[test]
fn admin_mode_ids_cover_pinned_basisvr_catalog() {
    for id in 0..=97 {
        assert_ne!(AdminRequestMode::from(id), AdminRequestMode::Unknown);
        assert_eq!(AdminRequestMode::from(id) as u8, id);
    }
    assert_eq!(AdminRequestMode::EnableAnnounceMode as u8, 16);
    assert_eq!(AdminRequestMode::DisableAnnounceMode as u8, 17);
    assert_eq!(AdminRequestMode::SetVoiceMute as u8, 83);
    assert_eq!(AdminRequestMode::QueryPermission as u8, 86);
    assert_eq!(AdminRequestMode::EnableShoutMode as u8, 88);
    assert_eq!(AdminRequestMode::SetGlobalLocomotionPolicy as u8, 90);
    assert_eq!(AdminRequestMode::MuteStateResult as u8, 95);
    assert_eq!(AdminRequestMode::GlobalToggleContentRemoval as u8, 96);
    assert_eq!(AdminRequestMode::GlobalToggleExternalLinks as u8, 97);
    assert_eq!(AdminRequestMode::from(98), AdminRequestMode::Unknown);
    assert_eq!(
        AdminPermissionQueryKind::try_from(0),
        Ok(AdminPermissionQueryKind::Node)
    );
    assert_eq!(
        AdminPermissionQueryKind::try_from(1),
        Ok(AdminPermissionQueryKind::Group)
    );
    assert!(AdminPermissionQueryKind::try_from(2).is_err());
}
