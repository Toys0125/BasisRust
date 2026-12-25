use super::*;
use crate::{messages::BasisDeserialize, NetReader};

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
