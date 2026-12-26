use super::*;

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
    Arc::new(PeerState {
        id,
        addr: "127.0.0.1:4296".parse().unwrap(),
        ordered_admission: OrderedPeerAdmissionCounts::default(),
        connection_number: 0,
        connect_time: 1,
        last_seen: parking_lot::Mutex::new(Instant::now()),
        read_gate: SessionReadGate::default(),
        inbound_seal: parking_lot::Mutex::new(sealed_inbound::InboundSeal::Plain),
        next_ping_sequence: AtomicU16::new(0),
        next_reliable_sequence: parking_lot::Mutex::new(HashMap::new()),
        next_sequenced_sequence: parking_lot::Mutex::new(HashMap::new()),
        remote_sequenced_sequence: parking_lot::Mutex::new(HashMap::new()),
        remote_unordered_sequence: parking_lot::Mutex::new(HashMap::new()),
        remote_ordered_sequence: parking_lot::Mutex::new(HashMap::new()),
        incoming_fragments: parking_lot::Mutex::new(IncomingFragmentState::default()),
        ordered_reorder_active: AtomicBool::new(false),
        reorder_usage: Arc::new(PeerReorderUsage::default()),
        next_fragment_id: AtomicU16::new(0),
        pending_reliable: parking_lot::Mutex::new(HashMap::new()),
        pending_total: AtomicUsize::new(0),
        pending_datagrams: parking_lot::Mutex::new(VecDeque::new()),
        pending_datagram_bytes: AtomicUsize::new(0),
        reliable_send_turn: parking_lot::Mutex::new(()),
        admitted_generation: AtomicU64::new(0),
        outgoing_reliable: parking_lot::Mutex::new(HashMap::new()),
        queued_reliable_bytes: AtomicUsize::new(0),
        queued_reliable_packets: AtomicUsize::new(0),
        outgoing_acks: parking_lot::Mutex::new(HashMap::new()),
        reliable_active: AtomicBool::new(false),
        dispatch_wake: Arc::new(ReliableDispatchWake::default()),
        confirmed_mtu: AtomicUsize::new(LITENETLIB_INITIAL_MTU),
        mtu_probe: parking_lot::Mutex::new(MtuProbeState::new(Instant::now())),
    })
}
