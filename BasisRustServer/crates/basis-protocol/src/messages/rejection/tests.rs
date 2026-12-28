use super::*;
use crate::channels::REJECT_KIND_PASSWORD_REJECTED;

#[test]
fn rejection_has_a_fixed_version_header_and_a_litenetlib_reason() {
    let rejection = StructuredRejection {
        kind: REJECT_KIND_VERSION_MISMATCH,
        aux0: 55,
        aux1: 56,
        message: "v55".into(),
    };
    let bytes = b"\xe1\x5c\x51\xba\x01\x37\0\x38\0\x04\0v55";
    let mut writer = NetWriter::new();
    rejection.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), bytes);
    let mut reader = NetReader::new(bytes);
    assert_eq!(
        StructuredRejection::deserialize(&mut reader).unwrap(),
        rejection
    );
    assert_eq!(reader.remaining(), 0);

    for len in 0..bytes.len() {
        let payload = &bytes[..len];
        assert!(StructuredRejection::deserialize(&mut NetReader::new(payload)).is_err());
        assert_eq!(
            StructuredRejection::is_version_mismatch(payload, 55, 56),
            len >= 9
        );
    }
    assert!(!StructuredRejection::is_version_mismatch(bytes, 56, 55));
    let mut corrupt = *bytes;
    corrupt[0] ^= 1;
    assert!(!StructuredRejection::is_version_mismatch(&corrupt, 55, 56));
    assert!(StructuredRejection::deserialize(&mut NetReader::new(&corrupt)).is_err());
    let mut password = *bytes;
    password[4] = REJECT_KIND_PASSWORD_REJECTED;
    assert!(!StructuredRejection::is_version_mismatch(&password, 55, 56));
}
