use super::*;
use flate2::{write::DeflateEncoder, Compression};
use std::io::Write;

// A raw compact ID, a LiteNetLib display name, WindowsPlayer, avatar timing,
// four permission bytes (prop load and announce), one raw extra and delta on.
const LEGACY_METADATA: &[u8] = &[
    0, 2, 0, b'x', 2, 0, b'y', 1, 20, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0x3f, 0, 0, 0, 0x40, 128, 0, 0,
    0, 4, 0, 16, 0, 0, 1, 1, 0, 4, 0, 0, b'a', b'b', b'c', 1,
];

#[test]
fn metadata_decodes_legacy_and_extended_wire_vectors() {
    let mut legacy = NetReader::new(LEGACY_METADATA);
    let mut expected = ServerMetaDataMessage::deserialize(&mut legacy).unwrap();
    assert_eq!(legacy.remaining(), 0);
    assert_eq!(expected.client_meta_data_message.player_uuid, "x");
    assert_eq!(expected.client_meta_data_message.player_display_name, "y");
    assert_eq!(
        expected.client_meta_data_message.player_platform,
        "WindowsPlayer"
    );
    assert_eq!(
        (
            expected.sync_interval,
            expected.base_multiplier,
            expected.peer_limit
        ),
        (20, 1, 128)
    );
    assert_eq!(
        (expected.increase_rate, expected.slowest_send_rate),
        (0.5, 2.0)
    );
    assert_eq!(
        expected.allowed_permissions,
        [
            permissions::nodes::RESOURCE_LOAD_PROP,
            permissions::nodes::MODERATION_ANNOUNCE,
            "abc"
        ]
    );
    assert!(expected.denied_permissions.is_empty());
    assert!(expected.uplink_delta_enabled);
    assert_eq!(expected.image_share_egress_megabits_per_second, 0);
    assert_eq!(expected.image_pickup_range_meters, 0.0);

    let mut bytes = LEGACY_METADATA.to_vec();
    bytes.extend_from_slice(&[200, 0, 0, 0, 0, 0, 0x20, 0x40]);
    expected.image_share_egress_megabits_per_second = 200;
    expected.image_pickup_range_meters = 2.5;
    let mut writer = NetWriter::new();
    expected.serialize(&mut writer).unwrap();
    assert_eq!(writer.as_slice(), bytes);
    let mut reader = NetReader::new(&bytes);
    assert_eq!(
        ServerMetaDataMessage::deserialize(&mut reader).unwrap(),
        expected
    );
    assert_eq!(reader.remaining(), 0);
    for len in 0..bytes.len() {
        let decoded = ServerMetaDataMessage::deserialize(&mut NetReader::new(&bytes[..len]));
        assert_eq!(
            decoded.is_ok(),
            len == LEGACY_METADATA.len() || len == LEGACY_METADATA.len() + 4,
            "len={len}"
        );
    }
}

#[test]
fn metadata_preserves_wildcard_exceptions_and_compressed_extras() {
    let mut message =
        ServerMetaDataMessage::deserialize(&mut NetReader::new(LEGACY_METADATA)).unwrap();
    message.allowed_permissions = vec!["*".into(), "extension.permission.".repeat(50)];
    message.denied_permissions = vec![permissions::nodes::RESOURCE_LOAD_PROP.into()];
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    let decoded = ServerMetaDataMessage::deserialize(&mut reader).unwrap();
    assert_eq!(decoded, message);
    assert_eq!(reader.remaining(), 0);

    let mut damaged = LEGACY_METADATA.to_vec();
    damaged[34] = 2; // one extra in the body, two declared
    assert!(ServerMetaDataMessage::deserialize(&mut NetReader::new(&damaged)).is_err());
}

#[test]
fn permission_extras_round_trip_and_enforce_count_and_size() {
    let extras = vec![
        "custom.permission.a".to_owned(),
        "custom.permission.b".to_owned(),
    ];
    let encoded = compress_permission_extras(&extras);
    assert_eq!(decompress_permission_extras(&encoded, extras.len()), extras);
    assert!(decompress_permission_extras(&encoded, 1).is_empty());

    let boundary = vec![b'x'; 1024 * 1024];
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&boundary).unwrap();
    let mut encoded_boundary = vec![1];
    encoded_boundary.extend_from_slice(&encoder.finish().unwrap());
    assert_eq!(
        decompress_permission_extras(&encoded_boundary, 1)[0].len(),
        boundary.len()
    );

    let bomb = vec![b'x'; 1024 * 1024 + 1];
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&bomb).unwrap();
    let mut encoded_bomb = vec![1];
    encoded_bomb.extend_from_slice(&encoder.finish().unwrap());
    assert!(decompress_permission_extras(&encoded_bomb, 1).is_empty());

    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(b"truncated").unwrap();
    let mut compressed = encoder.finish().unwrap();
    compressed.pop();
    let mut truncated = vec![1];
    truncated.extend_from_slice(&compressed);
    assert!(decompress_permission_extras(&truncated, 1).is_empty());
    assert!(decompress_permission_extras(&[1, 0xff, 0xff, 0xff, 0xff], 1).is_empty());
}

#[test]
fn server_metadata_uses_permission_bitset_wire_format() {
    let message = ServerMetaDataMessage {
        client_meta_data_message: ClientMetaDataMessage {
            player_uuid: "uuid".to_string(),
            player_display_name: "name".to_string(),
            player_platform: "platform".to_string(),
        },
        sync_interval: 50,
        base_multiplier: 1,
        increase_rate: 0.005,
        slowest_send_rate: 2.55,
        peer_limit: 128,
        allowed_permissions: vec![permissions::nodes::RESOURCE_LOAD_PROP.to_string()],
        denied_permissions: Vec::new(),
        uplink_delta_enabled: false,
        image_share_egress_megabits_per_second: 0,
        image_pickup_range_meters: 0.0,
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    let _ = ClientMetaDataMessage::deserialize(&mut reader).unwrap();
    let _ = reader.get_i32().unwrap();
    let _ = reader.get_i32().unwrap();
    let _ = reader.get_f32().unwrap();
    let _ = reader.get_f32().unwrap();
    let _ = reader.get_i32().unwrap();
    let bitset = reader.get_bytes_with_length().unwrap();
    assert_eq!(bitset.len(), 4);
    assert_ne!(bitset[0] & (1 << 4), 0);
    assert_eq!(reader.get_u16().unwrap(), 0);
}

#[test]
fn permission_bit_24_is_announce() {
    assert_eq!(PERMISSION_WIRE_NODES[24], "basis.moderation.announce");
    let (bits, extras) = encode_permission_wire(&["basis.moderation.announce".to_owned()], &[]);
    assert_eq!(bits[3] & 1, 1);
    assert!(extras.is_empty());
}
