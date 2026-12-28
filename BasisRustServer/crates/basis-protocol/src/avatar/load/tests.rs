use super::*;
use crate::NetReader;
use flate2::read::DeflateDecoder;
use std::io::Read;

#[test]
fn scale_posit16_matches_current_basis_neutral_value() {
    assert_eq!(compress_scale(0.0), 0);
    assert_eq!(compress_scale(1.0), 0x4000);
    assert_eq!(decompress_scale(0x4000), 1.0);

    for scale in [0.125f32, 0.5, 1.0, 2.0, 8.0, 64.0] {
        let decoded = decompress_scale(compress_scale(scale));
        let relative_error = ((decoded - scale) / scale).abs();
        assert!(relative_error < 0.001, "scale={scale} decoded={decoded}");
    }
}

#[test]
fn avatar_network_load_uses_raw_len_strings_inside_deflate() {
    let encoded = encode_avatar_network_load("http://localhost/avatar", "pw").unwrap();
    let mut decoder = DeflateDecoder::new(encoded.as_slice());
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw).unwrap();
    let mut reader = NetReader::new(&raw);
    assert_eq!(
        reader.get_raw_len_string().unwrap(),
        "http://localhost/avatar"
    );
    assert_eq!(reader.get_raw_len_string().unwrap(), "pw");
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn avatar_network_load_includes_explicit_content_version() {
    for version in ["", "v2"] {
        let encoded =
            encode_avatar_network_load_with_version("LoadingAvatar", "N/A", version).unwrap();
        let mut decoder = DeflateDecoder::new(encoded.as_slice());
        let mut raw = Vec::new();
        decoder.read_to_end(&mut raw).unwrap();
        let mut reader = NetReader::new(&raw);
        assert_eq!(reader.get_raw_len_string().unwrap(), "LoadingAvatar");
        assert_eq!(reader.get_raw_len_string().unwrap(), "N/A");
        assert_eq!(reader.get_raw_len_string().unwrap(), version);
        assert_eq!(reader.remaining(), 0);
    }
}

#[test]
fn avatar_network_load_propagates_oversized_utf8_fields() {
    use crate::io::NetWriteError;

    let oversized = "\u{e9}".repeat(32_768);
    for (url, password, version) in [
        (oversized.as_str(), "", ""),
        ("", oversized.as_str(), ""),
        ("", "", oversized.as_str()),
    ] {
        let error = encode_avatar_network_load_with_version(url, password, version).unwrap_err();
        assert_eq!(
            error.downcast_ref::<NetWriteError>(),
            Some(&NetWriteError::LengthOverflow {
                length: 65_536,
                max: 65_535
            })
        );
    }
}
