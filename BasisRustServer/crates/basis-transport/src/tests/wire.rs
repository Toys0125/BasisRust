use super::loopback_addr;
use crate::framing::{iter_compact_merged, iter_merged};
use crate::lifecycle::{parse_connect_request, ConnectRequestParse};
use crate::mtu::is_valid_mtu_check;
use crate::receive::{is_valid_ping, is_valid_pong, process_packet, server_info_payload};
use crate::wire::{relative_sequence, PacketProperty, LITENETLIB_INITIAL_MTU, MAX_SEQUENCE};
use crate::{ConnectionRequest, TransportHandle};
use basis_protocol::channels;
use basis_protocol::server_info::{
    SERVER_INFO_MIN_REQUEST_BYTES, SERVER_INFO_PROTOCOL_VERSION, SERVER_INFO_QUERY_MAGIC,
};
use basis_protocol::version::LITENETLIB_PROTOCOL_ID;
use bytes::Bytes;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;

#[test]
fn packet_property_masks_connection_number() {
    // Explicit LiteNetLib wire values also guard against accidentally omitting
    // CompactMerged from the decoder. Bits 5-6 carry the connection number;
    // bit 7 marks fragments and must not alter property decoding either.
    let wire_properties = [
        (0, PacketProperty::Unreliable),
        (1, PacketProperty::Channeled),
        (2, PacketProperty::Ack),
        (3, PacketProperty::Ping),
        (4, PacketProperty::Pong),
        (5, PacketProperty::ConnectRequest),
        (6, PacketProperty::ConnectAccept),
        (7, PacketProperty::Disconnect),
        (8, PacketProperty::UnconnectedMessage),
        (9, PacketProperty::MtuCheck),
        (10, PacketProperty::MtuOk),
        (11, PacketProperty::Broadcast),
        (12, PacketProperty::Merged),
        (13, PacketProperty::ShutdownOk),
        (14, PacketProperty::PeerNotFound),
        (15, PacketProperty::InvalidProtocol),
        (16, PacketProperty::NatMessage),
        (17, PacketProperty::Empty),
        (18, PacketProperty::CompactMerged),
    ];
    for connection in 0..4 {
        for fragment in [0, 0x80] {
            let flags = (connection << 5) | fragment;
            for (wire, property) in wire_properties {
                assert_eq!(
                    PacketProperty::from_byte(wire | flags),
                    Some(property),
                    "property {wire} with flags {flags:#04x}"
                );
            }
            for reserved in 19..32 {
                assert_eq!(
                    PacketProperty::from_byte(reserved | flags),
                    None,
                    "reserved property {reserved} with flags {flags:#04x}"
                );
            }
        }
    }
}

#[test]
fn connection_number_ignores_fragment_bit() {
    let header = PacketProperty::Channeled as u8 | (2 << 5) | 0x80;
    assert_eq!((header & 0x60) >> 5, 2);
}

#[test]
fn connect_request_rejects_invalid_protocol() {
    let mut bytes = vec![0u8; 18 + 16];
    bytes[0] = PacketProperty::ConnectRequest as u8;
    bytes[1..5].copy_from_slice(&999i32.to_le_bytes());
    bytes[17] = 16;
    assert!(matches!(
        parse_connect_request(&bytes),
        ConnectRequestParse::InvalidProtocol
    ));
}

#[test]
fn connect_request_requires_litenetlib_address_size() {
    let mut bytes = vec![0u8; 18 + 8];
    bytes[0] = PacketProperty::ConnectRequest as u8;
    bytes[1..5].copy_from_slice(&LITENETLIB_PROTOCOL_ID.to_le_bytes());
    bytes[17] = 8;
    assert!(matches!(
        parse_connect_request(&bytes),
        ConnectRequestParse::Malformed
    ));
}

#[test]
fn relative_sequence_wrap_shape_is_known() {
    assert_eq!(relative_sequence(0, MAX_SEQUENCE - 1), 1);
    assert_eq!(relative_sequence(MAX_SEQUENCE - 1, 0), -1);
}

#[test]
fn control_validation_rejects_truncated_and_trailing_bytes() {
    assert!(!is_valid_ping(&[PacketProperty::Ping as u8]));
    assert!(!is_valid_ping(&[PacketProperty::Ping as u8, 1, 2, 3]));
    assert!(is_valid_ping(&[PacketProperty::Ping as u8, 1, 2]));
    assert!(!is_valid_pong(&[PacketProperty::Pong as u8; 10]));
    assert!(is_valid_pong(&[PacketProperty::Pong as u8; 11]));

    let mut mtu = vec![0; LITENETLIB_INITIAL_MTU];
    mtu[0] = PacketProperty::MtuCheck as u8;
    mtu[1..5].copy_from_slice(&(LITENETLIB_INITIAL_MTU as i32).to_le_bytes());
    mtu[LITENETLIB_INITIAL_MTU - 4..]
        .copy_from_slice(&(LITENETLIB_INITIAL_MTU as i32).to_le_bytes());
    assert!(is_valid_mtu_check(&mtu, 0));
    mtu.push(0);
    assert!(!is_valid_mtu_check(&mtu, 0));

    let valid_merged = [
        PacketProperty::Merged as u8,
        3,
        0,
        PacketProperty::Ping as u8,
        1,
        0,
    ];
    assert!(iter_merged(&valid_merged).is_some());
    assert!(iter_merged(&valid_merged[..5]).is_none());
    let valid_compact = [PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x42];
    assert!(iter_compact_merged(&valid_compact).is_some());
    assert!(iter_compact_merged(&valid_compact[..3]).is_none());
}

#[tokio::test]
async fn malformed_ping_does_not_refresh_peer_liveness() {
    let (handle, tx, _events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 4, 4)
            .await
            .unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 2,
            connect_time: 42,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();
    let old_seen = Instant::now() - Duration::from_secs(20);
    *peer.control.last_seen.lock() = old_seen;

    process_packet(&handle, &tx, client_addr, &[PacketProperty::Ping as u8, 1])
        .await
        .unwrap();
    process_packet(
        &handle,
        &tx,
        client_addr,
        &[PacketProperty::Ping as u8 | (2 << 5), 1, 2, 3],
    )
    .await
    .unwrap();
    assert_eq!(*peer.control.last_seen.lock(), old_seen);

    process_packet(
        &handle,
        &tx,
        client_addr,
        &[PacketProperty::Ping as u8 | (2 << 5), 1, 2],
    )
    .await
    .unwrap();
    assert!(*peer.control.last_seen.lock() > old_seen);
    handle.shutdown();
}

#[test]
fn server_info_payload_accepts_raw_and_litenetlib_unconnected() {
    let mut payload = vec![0u8; SERVER_INFO_MIN_REQUEST_BYTES];
    payload[0..4].copy_from_slice(&SERVER_INFO_QUERY_MAGIC.to_le_bytes());
    payload[4..6].copy_from_slice(&SERVER_INFO_PROTOCOL_VERSION.to_le_bytes());
    payload[6..8].copy_from_slice(&0xCAFEu16.to_le_bytes());

    assert_eq!(server_info_payload(&payload).unwrap()[6..8], [0xFE, 0xCA]);

    let mut wrapped = Vec::with_capacity(payload.len() + 1);
    wrapped.push(PacketProperty::UnconnectedMessage as u8);
    wrapped.extend_from_slice(&payload);
    assert_eq!(server_info_payload(&wrapped).unwrap()[6..8], [0xFE, 0xCA]);
}

#[test]
fn reliable_client_parts_keep_the_header_boundary_and_share_one_fragment_id() {
    use crate::wire::{
        reliable_ordered_parts, LITENETLIB_CHANNELED_HEADER_SIZE,
        LITENETLIB_FRAGMENTED_HEADER_SIZE, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
    };

    let capacity = LITENETLIB_INITIAL_MTU - LITENETLIB_CHANNELED_HEADER_SIZE;
    let payload = vec![42; capacity + 1];
    for len in [0, RELIABLE_FRAGMENT_PAYLOAD_SIZE + 1, capacity] {
        let mut parts =
            reliable_ordered_parts(&payload[..len], || panic!("unexpected fragment")).unwrap();
        assert_eq!(parts.len(), 1);
        let packet = parts.next().unwrap().encode(2, 202, 7);
        assert_eq!(&packet[..4], &[0x41, 7, 0, 202]);
        assert_eq!(&packet[4..], &payload[..len]);
    }

    let parts = reliable_ordered_parts(&payload, || 0x1234).unwrap();
    assert_eq!(parts.len(), 2);
    for (index, part) in parts.enumerate() {
        let packet = part.encode(2, 202, index as u16);
        assert!(packet.len() <= LITENETLIB_INITIAL_MTU);
        let index = index as u8;
        assert_eq!(
            &packet[..LITENETLIB_FRAGMENTED_HEADER_SIZE],
            &[0xc1, index, 0, 202, 0x34, 0x12, index, 0, 2, 0]
        );
        let expected = if index == 0 {
            &payload[..RELIABLE_FRAGMENT_PAYLOAD_SIZE]
        } else {
            &payload[RELIABLE_FRAGMENT_PAYLOAD_SIZE..]
        };
        assert_eq!(&packet[LITENETLIB_FRAGMENTED_HEADER_SIZE..], expected);
    }
}
