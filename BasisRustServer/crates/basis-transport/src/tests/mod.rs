//! Shared transport test fixtures.
use crate::framing::iter_merged;
use crate::peer::PeerState;
use crate::reliable::ReliableDispatchWake;
use crate::wire::{
    ack_bit, parse_ack_header, PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_INITIAL_MTU,
};
use crate::{sealed_inbound, PeerId};
use basis_protocol::io::NetWriter;
use basis_protocol::version::LITENETLIB_PROTOCOL_ID;
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

pub(crate) const MAX_MERGED_PACKET_SIZE: usize = 1200;

mod ack;
mod admission;
mod benchmarks;
mod fragments;
mod framing;
mod lifecycle;
mod mtu;
mod receive;
mod reliable_receive;
mod reliable_send;
mod stats;
mod udp;
mod wire;

/// Walk one datagram, appending every reliable sequence it carried to `arrived` (so the
/// caller can acknowledge retransmits as well as first-time packets) and returning how
/// many were seen for the first time. Handles both the bare and the `Merged` framing.
fn collect_reliable_sequences(
    datagram: &[u8],
    seen: &mut HashSet<u16>,
    arrived: &mut Vec<u16>,
) -> usize {
    if let Some(entries) = iter_merged(datagram) {
        return entries
            .map(|packet| collect_reliable_sequences(packet, seen, arrived))
            .sum();
    }
    let Some(packet) = crate::wire::parse_packet(datagram) else {
        return 0;
    };
    if packet.property != PacketProperty::Channeled {
        return 0;
    }
    let sequence = packet.sequence.unwrap();
    arrived.push(sequence);
    usize::from(seen.insert(sequence))
}

fn packet_has_ack(datagram: &[u8], channel_id: u8, sequence: u16) -> bool {
    if let Some(mut entries) = iter_merged(datagram) {
        return entries.any(|packet| packet_has_ack(packet, channel_id, sequence));
    }
    parse_ack_header(datagram).is_some_and(|ack| {
        ack.channel_id == channel_id && ack_bit(ack.bits, sequence as usize % DEFAULT_WINDOW_SIZE)
    })
}

fn admission_packet(connect_time: i64) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(PacketProperty::ConnectRequest as u8);
    writer.put_i32(LITENETLIB_PROTOCOL_ID);
    writer.put_i64(connect_time);
    writer.put_i32(0);
    writer.put_u8(16);
    writer.put_bytes(&[0; 16]);
    writer.put_bytes(b"admission");
    writer.as_slice().to_vec()
}

fn loopback_addr(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn test_peer_state(id: PeerId) -> Arc<PeerState> {
    Arc::new(PeerState::new(
        id,
        loopback_addr(4296),
        0,
        1,
        LITENETLIB_INITIAL_MTU,
        sealed_inbound::InboundSeal::Plain,
        Arc::new(ReliableDispatchWake::default()),
    ))
}
