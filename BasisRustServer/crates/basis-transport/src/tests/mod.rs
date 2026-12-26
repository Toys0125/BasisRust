//! Shared transport test fixtures.
use crate::admission::OrderedAdmissionState;
use crate::event::enqueue_pre_auth_event;
use crate::fragment::{
    FragmentInsertError, IncomingFragment, IncomingFragmentState, MAX_INCOMING_FRAGMENT_ASSEMBLIES,
    MAX_INCOMING_FRAGMENT_BYTES_PER_PEER, MAX_INCOMING_FRAGMENT_PARTS,
    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES,
};
use crate::framing::{
    build_compact_merged_datagrams, build_merged_datagrams, build_send_datagrams,
    iter_compact_merged, iter_merged, COMPACT_LONG_LENGTH_FLAG, COMPACT_RAW_PACKET_FLAG,
};
use crate::lifecycle::{parse_connect_request, ConnectRequestParse, PendingRequestInfo};
#[cfg(target_os = "linux")]
use crate::loops::{blocking_read_thread, spawn_receiver_sentinel};
use crate::mtu::{
    is_valid_mtu_check, try_send_mtu_probe, MtuProbeState, MAX_MTU_PROBE_ATTEMPTS,
    MTU_PROBE_INTERVAL,
};
#[cfg(target_os = "linux")]
use crate::nat::build_nat_introduce_response;
use crate::nat::{write_litenet_endpoint, write_litenet_string, NAT_INTRODUCE_REQUEST_HASH};
use crate::peer::PeerState;
use crate::receive::{
    is_valid_ping, is_valid_pong, parse_message_packet, process_compact_merged_packet,
    process_merged_packet, process_packet, process_packet_in_place, server_info_payload,
    try_dispatch_sync_datagram,
};
use crate::reliable::ack::{
    build_ack_packet, build_reliable_sequenced_ack, process_ack, queue_ack,
    queue_reliable_sequenced_ack, AckState,
};
use crate::reliable::dispatch::{
    send_keepalive_pings, snapshot_active_peers, RELIABLE_RETRANSMIT_AFTER,
};
use crate::reliable::ordered::{
    deliver_ordered_event, drain_ordered_peer, OrderedChannel, OrderedReceiveState,
    RetainedOrderedMessage,
};
use crate::reliable::receive::UnorderedReceiveState;
use crate::reliable::send::{
    build_outbound_packet, build_queued_reliable_packet, dequeue_reliable_window,
    enqueue_reliable_batch, enqueue_reliable_payload, record_pending_reliable,
    record_pending_reliable_at_generation, OutgoingReliable, PendingReliable,
};
use crate::reliable::staging::{
    append_pending_datagrams, peer_send_turn, retry_peer_datagrams, try_peer_send_turn,
    MergedDatagramBuilder, StagedDatagram,
};
use crate::reliable::{
    ReliableDispatchWake, MAX_PENDING_DATAGRAMS_PER_PEER, MAX_PENDING_DATAGRAM_BYTES_PER_PEER,
    MAX_PENDING_RELIABLE_PER_PEER, MAX_QUEUED_RELIABLE_BYTES_PER_PEER,
    MAX_QUEUED_RELIABLE_PACKETS_PER_PEER,
};
use crate::reorder_budget::{
    PeerReorderUsage, ReorderBudget, ReorderBudgetLimits, MAX_ORDERED_REORDER_BYTES_GLOBAL,
    ORDERED_REORDER_ENTRY_OVERHEAD,
};
use crate::stats::TransportStats;
use crate::wire::{
    ack_bit, build_ping_packet, parse_ack_header, relative_sequence, reliable_window_capacity,
    DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_INITIAL_MTU, LITENETLIB_MTU_STEPS, MAX_SEQUENCE,
    RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use crate::OrderedAdmissionConfig;
use crate::{pre_auth, sealed_inbound};
use crate::{
    ConnectionRequest, DisconnectReason, PeerId, PeerSession, ServerEvent, TransportDepthSnapshot,
    TransportError, TransportHandle,
};
use basis_protocol::channels;
use basis_protocol::config::ServerConfig;
use basis_protocol::io::NetWriter;
use basis_protocol::server_info::{
    SERVER_INFO_MIN_REQUEST_BYTES, SERVER_INFO_PROTOCOL_VERSION, SERVER_INFO_QUERY_MAGIC,
};
use basis_protocol::version::LITENETLIB_PROTOCOL_ID;
use bytes::Bytes;
use dashmap::DashMap;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
#[cfg(target_os = "linux")]
use tokio::sync::Notify;
use tokio::time;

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
