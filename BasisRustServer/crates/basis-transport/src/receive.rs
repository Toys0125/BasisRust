//! Datagram classification and message dispatch for both socket backends.
use crate::event::{enqueue_lossy_event, enqueue_pre_auth_event};
use crate::fragment::IncomingFragment;
use crate::framing::{iter_compact_merged, iter_merged, CompactEntry};
use crate::lifecycle::{disconnect_matches, send_simple_property};
use crate::mtu::{is_valid_mtu_check, send_mtu_ok};
use crate::nat::parse_nat_introduce_request;
use crate::peer::PeerState;
use crate::reliable::ack::apply_ack;
use crate::reliable::ordered::OrderedChannel;
use crate::reliable::receive::{admit_reliable_unordered, dispatch_reliable_sequenced};
use crate::reliable::send::is_reliable_delivery;
use crate::wire::{
    build_pong_packet, parse_ack_header, DeliveryMethod, PacketProperty,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, MAX_SEQUENCE,
};
use crate::{
    pre_auth, DisconnectReason, PeerSession, Result, ServerEvent, TransportError, TransportHandle,
};
use basis_protocol::server_info::{
    parse_server_info_query_nonce, SERVER_INFO_MIN_REQUEST_BYTES, SERVER_INFO_PROTOCOL_VERSION,
    SERVER_INFO_QUERY_MAGIC,
};
use bytes::Bytes;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::{debug, trace};

/// Handle the common datagrams without entering Tokio on the blocking receiver.
/// False means the buffer is untouched and needs asynchronous dispatch.
#[inline]
pub(crate) fn try_dispatch_sync_datagram(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &mut [u8],
) -> Result<bool> {
    // A raw server-info query can look like a transport header.
    if dispatch_server_info(handle, tx, remote_addr, bytes)? {
        return Ok(true);
    }
    let Some(&header) = bytes.first() else {
        return Ok(true);
    };
    let Some(property @ (PacketProperty::Unreliable | PacketProperty::Pong)) =
        PacketProperty::from_byte(header)
    else {
        return Ok(false);
    };
    let Some(peer) = connected_peer(handle, remote_addr, (header >> 5) & 3) else {
        return Ok(true);
    };
    let Some(opened) = peer.control.inbound_seal.lock().open_in_place(bytes) else {
        return Ok(true);
    };
    if property == PacketProperty::Pong {
        receive_pong(&peer, opened);
    } else if let Some(frame) = parse_message_packet(property, opened) {
        *peer.control.last_seen.lock() = Instant::now();
        dispatch_lossy_message(handle, tx, &peer, frame)?;
    }
    Ok(true)
}

#[inline]
fn connected_peer(
    handle: &TransportHandle,
    addr: SocketAddr,
    connection_number: u8,
) -> Option<Arc<PeerState>> {
    let id = *handle.by_addr.get(&addr)?;
    let peer = handle.peers.get(&id)?.clone();
    (peer.addr == addr && matches_connection(handle, &peer, connection_number)).then_some(peer)
}

#[inline]
fn receive_pong(peer: &PeerState, bytes: &[u8]) {
    if is_valid_pong(bytes) {
        *peer.control.last_seen.lock() = Instant::now();
    }
}

#[cfg(test)]
pub(crate) async fn process_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
) -> Result<()> {
    let mut owned = bytes.to_vec();
    process_packet_in_place(handle, tx, remote_addr, &mut owned).await
}

pub(crate) async fn process_packet_in_place(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &mut [u8],
) -> Result<()> {
    if try_dispatch_sync_datagram(handle, tx, remote_addr, bytes)? {
        return Ok(());
    }
    dispatch_async_datagram(handle, tx, remote_addr, bytes).await
}

pub(crate) async fn dispatch_async_datagram(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &mut [u8],
) -> Result<()> {
    let Some(header) = bytes.first().copied() else {
        return Ok(());
    };
    let connection_number = (header & 0x60) >> 5;
    let Some(property) = PacketProperty::from_byte(header) else {
        cold_unknown_property(header);
        return Ok(());
    };
    let active_peer = if requires_connection(property) {
        let Some(peer) = connected_peer(handle, remote_addr, connection_number) else {
            return Ok(());
        };
        Some(peer)
    } else {
        None
    };

    let opened = match active_peer.as_ref() {
        Some(peer) => peer.control.inbound_seal.lock().open_in_place(bytes),
        None => Some(&*bytes),
    };
    let Some(bytes) = opened else { return Ok(()) };
    match (property, active_peer.as_ref()) {
        (PacketProperty::Merged, Some(peer)) => {
            process_merged_packet(handle, tx, remote_addr, bytes, peer).await
        }
        (PacketProperty::CompactMerged, Some(peer)) => {
            process_compact_merged_packet(handle, tx, remote_addr, connection_number, bytes, peer)
                .await
        }
        _ => {
            dispatch_wire_frame(
                handle,
                tx,
                remote_addr,
                bytes,
                property,
                connection_number,
                active_peer.as_ref(),
            )
            .await
        }
    }
}

fn dispatch_server_info(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
) -> Result<bool> {
    if let Some(server_info_payload) = server_info_payload(bytes) {
        if server_info_payload.len() >= SERVER_INFO_MIN_REQUEST_BYTES {
            if !handle.pre_auth_limiter.lock().allow(
                remote_addr.ip(),
                pre_auth::Kind::Info,
                Instant::now(),
            ) {
                return Ok(true);
            }
            enqueue_pre_auth_event(
                tx,
                ServerEvent::UnconnectedRequest {
                    remote_addr,
                    nonce: parse_server_info_query_nonce(server_info_payload).unwrap_or_default(),
                    payload: Bytes::copy_from_slice(server_info_payload),
                },
            )?;
            return Ok(true);
        }
    }

    Ok(false)
}

fn requires_connection(property: PacketProperty) -> bool {
    matches!(
        property,
        PacketProperty::Ack
            | PacketProperty::Ping
            | PacketProperty::Pong
            | PacketProperty::Disconnect
            | PacketProperty::MtuCheck
            | PacketProperty::MtuOk
            | PacketProperty::Merged
            | PacketProperty::CompactMerged
            | PacketProperty::Channeled
            | PacketProperty::Unreliable
    )
}

fn matches_connection(_handle: &TransportHandle, peer: &PeerState, connection_number: u8) -> bool {
    if peer.connection_number != connection_number {
        #[cfg(test)]
        _handle
            .hooks
            .stale_connection_count
            .fetch_add(1, Ordering::Relaxed);
        return false;
    }
    true
}

async fn dispatch_wire_frame(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
    property: PacketProperty,
    connection_number: u8,
    active_peer: Option<&Arc<PeerState>>,
) -> Result<()> {
    match property {
        PacketProperty::ConnectRequest => {
            handle
                .receive_connection_request(tx, remote_addr, connection_number, bytes)
                .await?;
        }
        PacketProperty::Disconnect => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            if peer.addr != remote_addr || !disconnect_matches(peer, bytes, connection_number) {
                return Ok(());
            }
            let session = PeerSession {
                peer: peer.id,
                state: peer.clone(),
            };
            if handle.retire_with_event(tx, &session, DisconnectReason::Remote)? {
                send_simple_property(handle, remote_addr, PacketProperty::ShutdownOk).await?;
            }
        }
        PacketProperty::Ping => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            if !is_valid_ping(bytes) {
                return Ok(());
            }
            *peer.control.last_seen.lock() = Instant::now();
            let sequence = u16::from_le_bytes([bytes[1], bytes[2]]);
            send_pong(handle, remote_addr, connection_number, sequence).await?;
        }
        PacketProperty::Pong => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            receive_pong(peer, bytes);
        }
        PacketProperty::MtuCheck => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            if !is_valid_mtu_check(bytes, peer.connection_number) {
                return Ok(());
            }
            *peer.control.last_seen.lock() = Instant::now();
            send_mtu_ok(handle, remote_addr, bytes).await?;
        }
        PacketProperty::MtuOk => {
            if let Some(peer) = active_peer {
                if let Some(mtu) = peer
                    .control
                    .mtu_probe
                    .lock()
                    .accept_response(bytes, peer.connection_number)
                {
                    peer.control.confirmed_mtu.store(mtu, Ordering::Relaxed);
                    *peer.control.last_seen.lock() = Instant::now();
                }
            }
        }
        PacketProperty::NatMessage => {
            if !handle.pre_auth_limiter.lock().allow(
                remote_addr.ip(),
                pre_auth::Kind::Nat,
                Instant::now(),
            ) {
                return Ok(());
            }
            if let Some((local_addr, token)) = parse_nat_introduce_request(&bytes[1..]) {
                enqueue_pre_auth_event(
                    tx,
                    ServerEvent::NatIntroductionRequest {
                        remote_addr,
                        local_addr,
                        token,
                    },
                )?;
            }
        }
        PacketProperty::Ack => {
            if let Some(peer) = active_peer {
                if let Some(ack) = parse_ack_header(bytes) {
                    *peer.control.last_seen.lock() = Instant::now();
                    apply_ack(peer, ack, Some(&handle.stats));
                }
            }
        }
        PacketProperty::Channeled | PacketProperty::Unreliable => {
            if let (Some(peer), Some(frame)) = (active_peer, parse_message_packet(property, bytes))
            {
                dispatch_message(handle, tx, peer, frame).await?;
            }
        }
        _ => cold_ignored_property(remote_addr, property),
    }
    Ok(())
}

pub(crate) struct MessageFrame<'a> {
    pub(crate) channel: u8,
    pub(crate) delivery: DeliveryMethod,
    pub(crate) channel_id: u8,
    pub(crate) sequence: u16,
    pub(crate) payload: &'a [u8],
    pub(crate) fragment: Option<IncomingFragment>,
}

impl<'a> MessageFrame<'a> {
    #[inline]
    fn event(&self, peer: &Arc<PeerState>) -> ServerEvent {
        ServerEvent::Message {
            peer: peer.id,
            session: PeerSession {
                peer: peer.id,
                state: peer.clone(),
            },
            channel: self.channel,
            delivery: self.delivery,
            payload: Bytes::copy_from_slice(self.payload),
        }
    }

    fn unreliable(channel: u8, payload: &'a [u8]) -> Self {
        Self {
            channel,
            delivery: DeliveryMethod::Unreliable,
            channel_id: channel,
            sequence: 0,
            payload,
            fragment: None,
        }
    }
}

#[inline]
fn dispatch_lossy_message(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer: &Arc<PeerState>,
    frame: MessageFrame<'_>,
) -> Result<()> {
    let event = frame.event(peer);
    if !handle.route_realtime(&event, peer) && handle.is_current_peer_state(peer.id, peer) {
        enqueue_lossy_event(tx, event)?;
    }
    Ok(())
}

async fn dispatch_message(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer: &Arc<PeerState>,
    frame: MessageFrame<'_>,
) -> Result<()> {
    let MessageFrame {
        delivery,
        sequence,
        channel_id,
        payload,
        fragment,
        ..
    } = frame;
    if fragment.as_ref().is_some_and(|fragment| {
        !matches!(
            delivery,
            DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered
        ) || !fragment.valid_payload(payload.len())
    }) {
        let session = PeerSession {
            peer: peer.id,
            state: peer.clone(),
        };
        handle.reject_fragment_session(tx, &session).await?;
        return Ok(());
    }

    if is_reliable_delivery(delivery) && sequence >= MAX_SEQUENCE {
        return Ok(());
    }
    *peer.control.last_seen.lock() = Instant::now();
    let make_event = || frame.event(peer);
    let result = match delivery {
        DeliveryMethod::ReliableOrdered => OrderedChannel {
            handle,
            tx,
            peer,
            channel_id,
        }
        .admit(sequence, payload, fragment),
        DeliveryMethod::ReliableUnordered => admit_reliable_unordered(
            handle, tx, peer.id, peer, channel_id, sequence, make_event, fragment,
        ),
        DeliveryMethod::ReliableSequenced => {
            return dispatch_reliable_sequenced(handle, tx, peer, channel_id, sequence, make_event)
                .await;
        }
        DeliveryMethod::Unreliable | DeliveryMethod::Sequenced => {
            return dispatch_lossy_message(handle, tx, peer, frame);
        }
    };
    if matches!(result, Err(TransportError::InvalidFragment(_))) {
        let session = PeerSession {
            peer: peer.id,
            state: peer.clone(),
        };
        handle
            .reject_fragment_session(tx, &session)
            .await
            .map(|_| ())
    } else {
        result
    }
}

/// Properties without an explicit receive arm — unconnected server-info probes, shutdown
/// acknowledgements, peer-not-found, broadcast, empty — are rare on a healthy wire, so their
/// logging stays out of the per-datagram dispatch path.
#[cold]
fn cold_ignored_property(remote_addr: SocketAddr, property: PacketProperty) {
    debug!("ignored packet property {property:?} from {remote_addr}");
}

/// Unknown property bytes come from malformed or foreign traffic; the trace stays out of the
/// per-datagram dispatch path.
#[cold]
fn cold_unknown_property(header: u8) {
    trace!("unknown packet property: {header}");
}

pub(crate) fn server_info_payload(bytes: &[u8]) -> Option<&[u8]> {
    if looks_like_server_info_payload(bytes) {
        return Some(bytes);
    }
    if bytes.first().map(|header| header & 0x1f) == Some(PacketProperty::UnconnectedMessage as u8) {
        let payload = &bytes[1..];
        if looks_like_server_info_payload(payload) {
            return Some(payload);
        }
    }
    None
}

fn looks_like_server_info_payload(bytes: &[u8]) -> bool {
    if bytes.len() < 6 {
        return false;
    }
    let magic = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let protocol = u16::from_le_bytes([bytes[4], bytes[5]]);
    magic == SERVER_INFO_QUERY_MAGIC && protocol == SERVER_INFO_PROTOCOL_VERSION
}

pub(crate) fn parse_message_packet(
    property: PacketProperty,
    bytes: &[u8],
) -> Option<MessageFrame<'_>> {
    match property {
        PacketProperty::Unreliable => {
            if bytes.len() < 2 {
                return cold_rejected_packet();
            }
            Some(MessageFrame::unreliable(bytes[1], &bytes[2..]))
        }
        PacketProperty::Channeled => {
            if bytes.len() < 4 {
                return cold_rejected_packet();
            }
            let channel_id = bytes[3];
            let channel = channel_id / 4;
            let delivery = DeliveryMethod::from_channel_id(channel_id);
            let sequence = u16::from_le_bytes([bytes[1], bytes[2]]);
            let fragmented = bytes[0] & 0x80 != 0;
            if fragmented {
                if bytes.len() < LITENETLIB_FRAGMENTED_HEADER_SIZE {
                    return cold_rejected_packet();
                }
                let fragment = IncomingFragment {
                    id: u16::from_le_bytes([bytes[4], bytes[5]]),
                    part: u16::from_le_bytes([bytes[6], bytes[7]]),
                    total: u16::from_le_bytes([bytes[8], bytes[9]]),
                };
                let payload = &bytes[LITENETLIB_FRAGMENTED_HEADER_SIZE..];
                Some(MessageFrame {
                    channel,
                    delivery,
                    sequence,
                    channel_id,
                    payload,
                    fragment: Some(fragment),
                })
            } else {
                Some(MessageFrame {
                    channel,
                    delivery,
                    sequence,
                    channel_id,
                    payload: &bytes[4..],
                    fragment: None,
                })
            }
        }
        _ => cold_rejected_packet(),
    }
}

/// Truncated or non-message datagrams are rare on a healthy wire, so the rejection stays out
/// of the per-message parse path.
#[cold]
fn cold_rejected_packet<T>() -> Option<T> {
    None
}

async fn send_pong(
    handle: &TransportHandle,
    remote_addr: SocketAddr,
    connection_number: u8,
    sequence: u16,
) -> Result<()> {
    let pong = build_pong_packet(connection_number, sequence);
    handle.send_control_reply(&pong, remote_addr).await
}

// The complete wrapper is checked before any entry can modify connection state.
pub(crate) async fn process_merged_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
    peer: &Arc<PeerState>,
) -> Result<()> {
    let Some(entries) = iter_merged(bytes) else {
        return Ok(());
    };
    for packet in entries {
        if peer.read_gate.is_closed() {
            break;
        }
        if !dispatch_server_info(handle, tx, remote_addr, packet)? {
            dispatch_inner_wire_frame(handle, tx, remote_addr, packet, peer).await?;
        }
    }
    Ok(())
}

async fn dispatch_inner_wire_frame(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    packet: &[u8],
    peer: &Arc<PeerState>,
) -> Result<()> {
    let Some(property) = PacketProperty::from_byte(packet[0]) else {
        return Ok(());
    };
    let connection_number = (packet[0] >> 5) & 3;
    if requires_connection(property) && !matches_connection(handle, peer, connection_number) {
        return Ok(());
    }
    dispatch_wire_frame(
        handle,
        tx,
        remote_addr,
        packet,
        property,
        connection_number,
        Some(peer),
    )
    .await
}

pub(crate) fn is_valid_ping(bytes: &[u8]) -> bool {
    bytes.len() == 3
}

pub(crate) fn is_valid_pong(bytes: &[u8]) -> bool {
    bytes.len() == 11
}

pub(crate) async fn process_compact_merged_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    connection_number: u8,
    bytes: &[u8],
    peer: &Arc<PeerState>,
) -> Result<()> {
    if !matches_connection(handle, peer, connection_number) {
        return Ok(());
    }
    let Some(entries) = iter_compact_merged(bytes) else {
        return Ok(());
    };
    for entry in entries {
        if peer.read_gate.is_closed() {
            break;
        }
        match entry {
            CompactEntry::Raw(packet) => {
                dispatch_inner_wire_frame(handle, tx, remote_addr, packet, peer).await?
            }
            CompactEntry::Unreliable(channel, payload) => {
                *peer.control.last_seen.lock() = Instant::now();
                dispatch_lossy_message(
                    handle,
                    tx,
                    peer,
                    MessageFrame::unreliable(channel, payload),
                )?
            }
        }
    }
    Ok(())
}
