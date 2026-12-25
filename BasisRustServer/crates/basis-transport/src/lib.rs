mod datagram_batch;
#[cfg(target_os = "linux")]
mod multi_send;
mod pre_auth;
mod reliable_send;
#[cfg(test)]
use reliable_send::{dequeue_reliable_window, record_pending_reliable};
use reliable_send::{
    enqueue_reliable_batch, enqueue_reliable_payload, is_reliable_delivery,
    record_pending_reliable_at_generation, reliable_window_capacity,
};
mod sealed_inbound;

#[cfg(test)]
mod bench_branches;
#[cfg(test)]
mod nat_tests;

use basis_protocol::{
    channels,
    config::ServerConfig,
    io::NetWriter,
    server_info::{
        parse_server_info_query_nonce, ServerInfoResponse, SERVER_INFO_MIN_REQUEST_BYTES,
        SERVER_INFO_PROTOCOL_VERSION, SERVER_INFO_QUERY_MAGIC,
    },
    version::LITENETLIB_PROTOCOL_ID,
};
use bytes::Bytes;
use dashmap::DashMap;
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::{
    net::UdpSocket,
    sync::{mpsc, Notify},
    time,
};
use tracing::{debug, trace, warn};

pub type PeerId = u16;

/// Capacities and outstanding-admission quotas for opt-in ordered dispatch.
#[derive(Debug, Clone, Copy)]
pub struct OrderedAdmissionConfig {
    pub regular_capacity: usize,
    pub critical_capacity: usize,
    pub per_lane: usize,
    pub per_peer: usize,
    pub critical_per_lane: usize,
    pub critical_per_peer: usize,
    pub critical_channel: u8,
}

/// Ordered event with an admission lease covering ingress, queued, and running work.
pub struct OrderedEvent {
    pub event: ServerEvent,
    pub admission: Option<OrderedAdmissionPermit>,
}

impl std::fmt::Debug for OrderedEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderedEvent")
            .field("event", &self.event)
            .field("has_admission", &self.admission.is_some())
            .finish()
    }
}

impl From<ServerEvent> for OrderedEvent {
    fn from(event: ServerEvent) -> Self {
        Self {
            event,
            admission: None,
        }
    }
}

#[derive(Debug)]
pub struct OrderedAdmissionPermit {
    state: Arc<OrderedAdmissionState>,
    peer: Arc<PeerState>,
    channel: u8,
    critical: bool,
}

#[derive(Debug)]
struct OrderedPeerAdmissionCounts {
    regular: AtomicUsize,
    critical: AtomicUsize,
    regular_lanes: [AtomicUsize; 64],
}

impl Default for OrderedPeerAdmissionCounts {
    fn default() -> Self {
        Self {
            regular: AtomicUsize::new(0),
            critical: AtomicUsize::new(0),
            regular_lanes: std::array::from_fn(|_| AtomicUsize::new(0)),
        }
    }
}

#[derive(Debug)]
struct OrderedAdmissionState {
    limits: OrderedAdmissionConfig,
    regular_total: AtomicUsize,
    critical_total: AtomicUsize,
}

#[derive(Debug)]
struct OrderedAdmissionQueues {
    regular: mpsc::Sender<OrderedEvent>,
    critical: mpsc::Sender<OrderedEvent>,
    budget: Arc<OrderedAdmissionState>,
}

impl Drop for OrderedAdmissionPermit {
    fn drop(&mut self) {
        if self.critical {
            decrement_admission_counter(&self.peer.ordered_admission.critical);
            decrement_admission_counter(&self.state.critical_total);
        } else {
            decrement_admission_counter(
                &self.peer.ordered_admission.regular_lanes[self.channel as usize],
            );
            decrement_admission_counter(&self.peer.ordered_admission.regular);
            decrement_admission_counter(&self.state.regular_total);
        }
    }
}

fn decrement_admission_counter(counter: &AtomicUsize) {
    let previous = counter.fetch_sub(1, Ordering::Relaxed);
    debug_assert!(previous > 0, "ordered admission counter underflow");
}

fn try_increment_admission_counter(counter: &AtomicUsize, limit: usize) -> bool {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        if current >= limit {
            return false;
        }
        match counter.compare_exchange_weak(
            current,
            current + 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

impl OrderedAdmissionState {
    fn reserve(
        self: &Arc<Self>,
        peer: &Arc<PeerState>,
        channel: u8,
    ) -> Option<OrderedAdmissionPermit> {
        let critical = channel == self.limits.critical_channel;
        if critical {
            let peer_limit = self
                .limits
                .critical_per_peer
                .min(self.limits.critical_per_lane);
            if !try_increment_admission_counter(&peer.ordered_admission.critical, peer_limit) {
                return None;
            }
            if !try_increment_admission_counter(&self.critical_total, self.limits.critical_capacity)
            {
                decrement_admission_counter(&peer.ordered_admission.critical);
                return None;
            }
        } else {
            let lane = &peer.ordered_admission.regular_lanes[channel as usize];
            if !try_increment_admission_counter(lane, self.limits.per_lane) {
                return None;
            }
            if !try_increment_admission_counter(
                &peer.ordered_admission.regular,
                self.limits.per_peer,
            ) {
                decrement_admission_counter(lane);
                return None;
            }
            if !try_increment_admission_counter(&self.regular_total, self.limits.regular_capacity) {
                decrement_admission_counter(&peer.ordered_admission.regular);
                decrement_admission_counter(lane);
                return None;
            }
        }
        Some(OrderedAdmissionPermit {
            state: self.clone(),
            peer: peer.clone(),
            channel,
            critical,
        })
    }
}

pub const DEFAULT_WINDOW_SIZE: usize = 128;
pub const MAX_SEQUENCE: u16 = 32768;
const MAX_PENDING_RELIABLE_PER_PEER: usize = 4096;
const MAX_QUEUED_RELIABLE_PACKETS_PER_PEER: usize = 8192;
const MAX_QUEUED_RELIABLE_BYTES_PER_PEER: usize = 8 * 1024 * 1024;
const MAX_PENDING_DATAGRAM_BYTES_PER_PEER: usize = 6 * 1024 * 1024;
const MAX_PENDING_DATAGRAMS_PER_PEER: usize = MAX_PENDING_RELIABLE_PER_PEER + 256;
const TIMEOUT_SCAN_BUDGET: u32 = 2048;
const MAX_ORDERED_REORDER_BYTES_GLOBAL: usize = 64 * 1024 * 1024;
const MAX_ORDERED_REORDER_PACKETS_GLOBAL: usize = 65_536;
const MAX_ORDERED_REORDER_BYTES_PER_PEER: usize = 512 * 1024;
const MAX_ORDERED_REORDER_PACKETS_PER_PEER: usize = 4096;
const MAX_ORDERED_REORDER_AHEAD: usize = DEFAULT_WINDOW_SIZE - 1;
const ORDERED_REORDER_ENTRY_OVERHEAD: usize = 128;
const MAX_INCOMING_FRAGMENT_ASSEMBLIES: usize = 4;
const MAX_INCOMING_FRAGMENT_BYTES_PER_PEER: usize = 128 * 1024;
const MAX_INCOMING_FRAGMENT_PARTS: usize = 128;
const MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES: usize =
    MAX_INCOMING_FRAGMENT_PARTS * RELIABLE_FRAGMENT_PAYLOAD_SIZE;
const MAX_ORDERED_DRAIN_PER_PEER_PER_PASS: usize = 256;
const SOCKET_BUFFER_SIZE: usize = 32 * 1024 * 1024;
const SOCKET_TTL: u32 = 255;
const MAX_MERGED_PACKET_SIZE: usize = 1200;
pub const LITENETLIB_INITIAL_MTU: usize = 1024;
// The LiteNetLib client accepts this ladder. Grow only after it echoes our exact probe.
const LITENETLIB_MTU_STEPS: [usize; 6] = [1024, 1164, 1392, 1404, 1424, 1432];
const MTU_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_MTU_PROBE_ATTEMPTS: u8 = 4;
pub const LITENETLIB_CHANNELED_HEADER_SIZE: usize = 4;
pub const LITENETLIB_FRAGMENT_HEADER_SIZE: usize = 6;
pub const LITENETLIB_FRAGMENTED_HEADER_SIZE: usize =
    LITENETLIB_CHANNELED_HEADER_SIZE + LITENETLIB_FRAGMENT_HEADER_SIZE;
pub const RELIABLE_FRAGMENT_PAYLOAD_SIZE: usize =
    LITENETLIB_INITIAL_MTU - LITENETLIB_FRAGMENTED_HEADER_SIZE;

/// Reliable window refill cadence. This is the throughput ceiling: a peer can move at most
/// `DEFAULT_WINDOW_SIZE` messages per channel per pass, so the aggregate reliable rate is
/// `DEFAULT_WINDOW_SIZE / RELIABLE_DISPATCH_INTERVAL` per peer per channel. The previous
/// 15 ms pass capped every peer at ~8.5k messages/s and, because the loop also had to walk
/// every peer's pending map twice, it could not even sustain that under load.
const RELIABLE_DISPATCH_INTERVAL: Duration = Duration::from_millis(2);

/// Retransmit and keepalive cadence. Nothing here needs millisecond resolution: a lost
/// reliable packet is only declared late after 150 ms anyway, and pings go out every 1500 ms.
const RELIABLE_MAINTENANCE_INTERVAL: Duration = Duration::from_millis(150);
const RELIABLE_RETRANSMIT_AFTER: Duration = Duration::from_millis(150);

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("wire serialization error: {0}")]
    Write(#[from] basis_protocol::io::NetWriteError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("packet exceeds fixed MTU for its delivery method")]
    PacketTooLarge,
    #[error("event channel closed")]
    EventChannelClosed,
    #[error("peer ID namespace exhausted")]
    PeerIdExhausted,
    #[error("admission superseded or already accepted")]
    StaleAdmission,
    #[error("invalid reliable fragment sequence from peer {0}")]
    InvalidFragment(PeerId),
    #[error("peer reliable send queue is full")]
    ReliableQueueFull,
}

pub type Result<T> = std::result::Result<T, TransportError>;

pub trait UnreliablePacket {
    fn channel(&self) -> u8;
    fn payload(&self) -> &[u8];
    fn interval_patch(&self) -> Option<(usize, u8)>;
}

impl<T: UnreliablePacket + ?Sized> UnreliablePacket for &T {
    fn channel(&self) -> u8 {
        (**self).channel()
    }
    fn payload(&self) -> &[u8] {
        (**self).payload()
    }
    fn interval_patch(&self) -> Option<(usize, u8)> {
        (**self).interval_patch()
    }
}

impl<P: AsRef<[u8]>> UnreliablePacket for (u8, P, Option<(usize, u8)>) {
    #[inline]
    fn channel(&self) -> u8 {
        self.0
    }

    #[inline]
    fn payload(&self) -> &[u8] {
        self.1.as_ref()
    }

    #[inline]
    fn interval_patch(&self) -> Option<(usize, u8)> {
        self.2
    }
}

impl UnreliablePacket for (u8, Bytes) {
    #[inline]
    fn channel(&self) -> u8 {
        self.0
    }

    #[inline]
    fn payload(&self) -> &[u8] {
        self.1.as_ref()
    }

    #[inline]
    fn interval_patch(&self) -> Option<(usize, u8)> {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketProperty {
    Unreliable = 0,
    Channeled = 1,
    Ack = 2,
    Ping = 3,
    Pong = 4,
    ConnectRequest = 5,
    ConnectAccept = 6,
    Disconnect = 7,
    UnconnectedMessage = 8,
    MtuCheck = 9,
    MtuOk = 10,
    Broadcast = 11,
    Merged = 12,
    ShutdownOk = 13,
    PeerNotFound = 14,
    InvalidProtocol = 15,
    NatMessage = 16,
    Empty = 17,
    CompactMerged = 18,
}

impl PacketProperty {
    /// Lookup table for the 5-bit property field. Values above `CompactMerged` stay `None`.
    /// The original match also compiled without an indirect jump in the Rust 1.99.0 probe;
    /// compare optimized callers and measurements before assuming this table is faster.
    const FROM_BYTE_TABLE: [Option<Self>; 32] = {
        let mut table = [None; 32];
        table[Self::Unreliable as u8 as usize] = Some(Self::Unreliable);
        table[Self::Channeled as u8 as usize] = Some(Self::Channeled);
        table[Self::Ack as u8 as usize] = Some(Self::Ack);
        table[Self::Ping as u8 as usize] = Some(Self::Ping);
        table[Self::Pong as u8 as usize] = Some(Self::Pong);
        table[Self::ConnectRequest as u8 as usize] = Some(Self::ConnectRequest);
        table[Self::ConnectAccept as u8 as usize] = Some(Self::ConnectAccept);
        table[Self::Disconnect as u8 as usize] = Some(Self::Disconnect);
        table[Self::UnconnectedMessage as u8 as usize] = Some(Self::UnconnectedMessage);
        table[Self::MtuCheck as u8 as usize] = Some(Self::MtuCheck);
        table[Self::MtuOk as u8 as usize] = Some(Self::MtuOk);
        table[Self::Broadcast as u8 as usize] = Some(Self::Broadcast);
        table[Self::Merged as u8 as usize] = Some(Self::Merged);
        table[Self::ShutdownOk as u8 as usize] = Some(Self::ShutdownOk);
        table[Self::PeerNotFound as u8 as usize] = Some(Self::PeerNotFound);
        table[Self::InvalidProtocol as u8 as usize] = Some(Self::InvalidProtocol);
        table[Self::NatMessage as u8 as usize] = Some(Self::NatMessage);
        table[Self::Empty as u8 as usize] = Some(Self::Empty);
        table[Self::CompactMerged as u8 as usize] = Some(Self::CompactMerged);
        table
    };

    pub fn from_byte(value: u8) -> Option<Self> {
        Self::FROM_BYTE_TABLE[(value & 0x1f) as usize]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DeliveryMethod {
    ReliableUnordered = 0,
    Sequenced = 1,
    ReliableOrdered = 2,
    ReliableSequenced = 3,
    Unreliable = 4,
}

impl DeliveryMethod {
    pub fn from_channel_id(channel_id: u8) -> Self {
        match channel_id % 4 {
            0 => Self::ReliableUnordered,
            1 => Self::Sequenced,
            2 => Self::ReliableOrdered,
            _ => Self::ReliableSequenced,
        }
    }

    pub fn channel_id(channel: u8, delivery: Self) -> u8 {
        channel * 4
            + match delivery {
                Self::ReliableUnordered => 0,
                Self::Sequenced => 1,
                Self::ReliableOrdered => 2,
                Self::ReliableSequenced => 3,
                Self::Unreliable => 1,
            }
    }
}

#[derive(Debug, Clone)]
pub struct ConnectionRequest {
    pub remote_addr: SocketAddr,
    pub payload: Bytes,
    connection_number: u8,
    connect_time: i64,
    pub local_peer_id: i32,
}

#[derive(Debug, Clone)]
pub struct PeerSnapshot {
    pub id: PeerId,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone)]
pub enum DisconnectReason {
    Remote,
    Timeout,
    Rejected(String),
}

#[derive(Debug, Clone)]
pub enum ServerEvent {
    ConnectionRequest(ConnectionRequest),
    PeerConnected(PeerId),
    PeerDisconnected {
        peer: PeerId,
        session: PeerSession,
        reason: DisconnectReason,
    },
    Message {
        peer: PeerId,
        session: PeerSession,
        channel: u8,
        delivery: DeliveryMethod,
        payload: Bytes,
    },
    NetworkError(String),
    UnconnectedRequest {
        remote_addr: SocketAddr,
        nonce: u16,
        payload: Bytes,
    },
    NatIntroductionRequest {
        remote_addr: SocketAddr,
        local_addr: SocketAddr,
        token: String,
    },
}

pub struct LifecycleEventReceivers {
    pub connections: mpsc::Receiver<ServerEvent>,
    pub disconnects: mpsc::Receiver<ServerEvent>,
}

#[derive(Clone)]
struct LifecycleEventSenders {
    connections: mpsc::Sender<ServerEvent>,
    disconnects: mpsc::Sender<ServerEvent>,
}

#[derive(Debug, Clone, Default)]
pub struct TransportStatsSnapshot {
    pub raw_packets_received: u64,
    pub raw_packets_sent: u64,
    pub raw_bytes_received: u64,
    pub raw_bytes_sent: u64,
    pub raw_send_would_block: u64,
    /// Non-reliable datagrams discarded after a nonblocking send returned WouldBlock.
    pub non_reliable_dropped_datagrams: u64,
    pub reliable_window_fills: u64,
    pub reliable_retransmits: u64,
    pub reliable_dispatch_passes: u64,
    pub reliable_peers_visited: u64,
    pub reliable_acks_received: u64,
    pub reliable_acks_released: u64,
    pub reliable_acks_unknown_channel: u64,
    pub reliable_window_stalls: u64,
    pub ordered_reorder_buffered: u64,
    pub ordered_reorder_drained: u64,
    pub ordered_reorder_duplicates: u64,
    pub ordered_reorder_budget_rejections: u64,
    pub unordered_duplicates: u64,
}

/// Instantaneous totals over currently connected transport peers. Payload/fragment counts
/// and datagram counts have different units and may overlap; do not sum them as a backlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportDepthSnapshot {
    pub peers: usize,
    pub reliable_pending: usize,
    /// None if any peer's outgoing queue is contended during sampling.
    pub reliable_queued: Option<usize>,
    /// None if any peer's retained datagram queue is contended during sampling.
    pub pending_datagrams: Option<usize>,
}

impl Default for TransportDepthSnapshot {
    fn default() -> Self {
        Self {
            peers: 0,
            reliable_pending: 0,
            reliable_queued: Some(0),
            pending_datagrams: Some(0),
        }
    }
}

#[derive(Debug)]
struct TransportStats {
    enabled: AtomicBool,
    extended_enabled: AtomicBool,
    raw_packets_received: AtomicU64,
    raw_packets_sent: AtomicU64,
    raw_bytes_received: AtomicU64,
    raw_bytes_sent: AtomicU64,
    raw_send_would_block: AtomicU64,
    non_reliable_dropped_datagrams: AtomicU64,
    /// Reliable messages promoted from the outgoing queue into the send window, and
    /// retransmissions emitted, so reliable throughput can be verified from the outside.
    reliable_window_fills: AtomicU64,
    reliable_retransmits: AtomicU64,
    reliable_dispatch_passes: AtomicU64,
    reliable_peers_visited: AtomicU64,
    /// ACK datagrams that named a channel this peer has in flight, and how many in-flight
    /// packets those ACKs actually released. A large received-but-zero-released count means
    /// the two sides disagree about the window encoding; equal counts mean the window is
    /// healthy and the queue is being fed faster than it drains.
    reliable_acks_received: AtomicU64,
    reliable_acks_released: AtomicU64,
    reliable_acks_unknown_channel: AtomicU64,
    /// Dispatch passes where a channel had queued payloads but no free window space.
    reliable_window_stalls: AtomicU64,
    ordered_reorder_buffered: AtomicU64,
    ordered_reorder_drained: AtomicU64,
    ordered_reorder_duplicates: AtomicU64,
    ordered_reorder_budget_rejections: AtomicU64,
    unordered_duplicates: AtomicU64,
}

impl TransportStats {
    fn new(enabled: bool, extended_enabled: bool) -> Self {
        Self {
            enabled: AtomicBool::new(enabled),
            extended_enabled: AtomicBool::new(extended_enabled),
            raw_packets_received: AtomicU64::new(0),
            raw_packets_sent: AtomicU64::new(0),
            raw_bytes_received: AtomicU64::new(0),
            raw_bytes_sent: AtomicU64::new(0),
            raw_send_would_block: AtomicU64::new(0),
            non_reliable_dropped_datagrams: AtomicU64::new(0),
            reliable_window_fills: AtomicU64::new(0),
            reliable_retransmits: AtomicU64::new(0),
            reliable_dispatch_passes: AtomicU64::new(0),
            reliable_peers_visited: AtomicU64::new(0),
            reliable_acks_received: AtomicU64::new(0),
            reliable_acks_released: AtomicU64::new(0),
            reliable_acks_unknown_channel: AtomicU64::new(0),
            reliable_window_stalls: AtomicU64::new(0),
            ordered_reorder_buffered: AtomicU64::new(0),
            ordered_reorder_drained: AtomicU64::new(0),
            ordered_reorder_duplicates: AtomicU64::new(0),
            ordered_reorder_budget_rejections: AtomicU64::new(0),
            unordered_duplicates: AtomicU64::new(0),
        }
    }

    fn reset(&self) {
        self.raw_packets_received.store(0, Ordering::Relaxed);
        self.raw_packets_sent.store(0, Ordering::Relaxed);
        self.raw_bytes_received.store(0, Ordering::Relaxed);
        self.raw_bytes_sent.store(0, Ordering::Relaxed);
        self.raw_send_would_block.store(0, Ordering::Relaxed);
        self.non_reliable_dropped_datagrams
            .store(0, Ordering::Relaxed);
    }

    fn reset_extended(&self) {
        self.reliable_window_fills.store(0, Ordering::Relaxed);
        self.reliable_retransmits.store(0, Ordering::Relaxed);
        self.reliable_dispatch_passes.store(0, Ordering::Relaxed);
        self.reliable_peers_visited.store(0, Ordering::Relaxed);
        self.reliable_acks_received.store(0, Ordering::Relaxed);
        self.reliable_acks_released.store(0, Ordering::Relaxed);
        self.reliable_acks_unknown_channel
            .store(0, Ordering::Relaxed);
        self.reliable_window_stalls.store(0, Ordering::Relaxed);
        self.ordered_reorder_buffered.store(0, Ordering::Relaxed);
        self.ordered_reorder_drained.store(0, Ordering::Relaxed);
        self.ordered_reorder_duplicates.store(0, Ordering::Relaxed);
        self.ordered_reorder_budget_rejections
            .store(0, Ordering::Relaxed);
        self.unordered_duplicates.store(0, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
struct ReliableDispatchWake {
    dirty: AtomicBool,
    notify: Notify,
}

impl ReliableDispatchWake {
    #[inline]
    fn wake(&self) {
        self.dirty.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

#[derive(Debug)]
struct PeerState {
    id: PeerId,
    addr: SocketAddr,
    /// Fixed session-owned quota counters. The 64 regular lane counters are inline (~512 B).
    ordered_admission: OrderedPeerAdmissionCounts,
    connection_number: u8,
    connect_time: i64,
    last_seen: parking_lot::Mutex<Instant>,
    read_gate: SessionReadGate,
    inbound_seal: parking_lot::Mutex<sealed_inbound::InboundSeal>,
    next_ping_sequence: AtomicU16,
    next_reliable_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    next_sequenced_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    remote_sequenced_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    remote_unordered_sequence: parking_lot::Mutex<HashMap<u8, UnorderedReceiveState>>,
    /// Per-channel ordered receive cursors. The fixed 128-entry history lets an
    /// already admitted duplicate be re-ACKed without ACKing an uncommitted old value.
    remote_ordered_sequence: parking_lot::Mutex<HashMap<u8, OrderedReceiveState>>,
    incoming_fragments: parking_lot::Mutex<IncomingFragmentState>,
    ordered_reorder_active: AtomicBool,
    reorder_usage: Arc<PeerReorderUsage>,
    next_fragment_id: AtomicU16,
    /// In-flight reliable packets grouped by channel id. Each channel is an ordered deque so
    /// that (a) the number of unacknowledged packets is `len()` in O(1) instead of a
    /// per-pass HashMap build, and (b) an ACK only has to pop from the front, turning ACK
    /// processing from O(pending) into O(acked).
    pending_reliable: parking_lot::Mutex<HashMap<u8, VecDeque<PendingReliable>>>,
    /// Mirror of the total length of every `pending_reliable` queue. Kept as a counter so the
    /// overflow guard and the status line stay O(1) instead of walking every in-flight packet.
    pending_total: AtomicUsize,
    /// Datagrams not yet accepted by the kernel. Kept per peer so one full socket send queue
    /// cannot block dispatch to other peers or lose ACKs cleared while building the batch.
    /// Both producers share `reliable_send_turn`; a blocked retry skips batch construction, so
    /// this holds at most one batch, bounded by MAX_PENDING_RELIABLE_PER_PEER reliable packets
    /// plus dirty ACKs for at most 256 channel IDs.
    pending_datagrams: parking_lot::Mutex<VecDeque<StagedDatagram>>,
    pending_datagram_bytes: AtomicUsize,
    /// The dispatcher and retransmit loop share one peer send queue. A nonblocking try-lock
    /// gives one loop exclusive ownership for a peer turn without making either loop wait.
    reliable_send_turn: parking_lot::Mutex<()>,
    /// Serializes reliable admission with completion-fence snapshots.
    admitted_generation: AtomicU64,
    outgoing_reliable: parking_lot::Mutex<HashMap<u8, VecDeque<OutgoingReliable>>>,
    queued_reliable_bytes: AtomicUsize,
    queued_reliable_packets: AtomicUsize,
    outgoing_acks: parking_lot::Mutex<HashMap<u8, AckState>>,
    /// Set whenever this peer has queued payloads, in-flight packets, or dirty ACKs. The
    /// dispatch loop skips peers without it, so a settled server stops paying per-peer polling cost.
    reliable_active: AtomicBool,
    dispatch_wake: Arc<ReliableDispatchWake>,
    confirmed_mtu: AtomicUsize,
    mtu_probe: parking_lot::Mutex<MtuProbeState>,
}

#[derive(Debug, Default)]
struct SessionReadGate {
    state: parking_lot::Mutex<SessionReadGateState>,
    closed: AtomicBool,
    drained: Notify,
    ordered_cleanup_pending: AtomicBool,
    ordered_callback_active: AtomicBool,
    #[cfg(test)]
    before_ordered_commit: parking_lot::Mutex<Option<Arc<std::sync::Barrier>>>,
}

#[derive(Debug, Default)]
struct SessionReadGateState {
    closed: bool,
    cleanup_claimed: bool,
    readers: usize,
}

impl SessionReadGate {
    fn with_open<T>(
        &self,
        is_current: impl FnOnce() -> bool,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        let gate = self.state.lock();
        if gate.closed || !is_current() {
            return None;
        }
        Some(action())
    }

    #[cfg(test)]
    fn wait_before_ordered_commit(&self) {
        let barrier = self.before_ordered_commit.lock().clone();
        if let Some(barrier) = barrier {
            barrier.wait();
            barrier.wait();
        }
    }

    fn try_acquire(&self, peer: PeerId, state: &Arc<PeerState>) -> Option<PeerSessionReadLease> {
        let mut gate = self.state.lock();
        if gate.closed {
            return None;
        }
        gate.readers += 1;
        Some(PeerSessionReadLease {
            session: PeerSession {
                peer,
                state: state.clone(),
            },
        })
    }

    fn close_admission(&self) {
        let drained = {
            let mut gate = self.state.lock();
            gate.closed = true;
            self.closed.store(true, Ordering::Release);
            gate.readers == 0
        };
        if drained {
            self.drained.notify_waiters();
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close_and_claim_cleanup(&self) -> bool {
        let drained = {
            let mut gate = self.state.lock();
            gate.closed = true;
            self.closed.store(true, Ordering::Release);
            if gate.cleanup_claimed {
                return false;
            }
            gate.cleanup_claimed = true;
            gate.readers == 0
        };
        if drained {
            self.drained.notify_waiters();
        }
        true
    }

    async fn wait_for_readers(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().readers == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// A lease protects one connection incarnation while asynchronous message handling runs.
/// Dropping it releases the session's read-side lifecycle count.
pub struct PeerSessionReadLease {
    session: PeerSession,
}

impl PeerSessionReadLease {
    pub fn session(&self) -> &PeerSession {
        &self.session
    }
}

impl Drop for PeerSessionReadLease {
    fn drop(&mut self) {
        let gate = &self.session.state.read_gate;
        let drained = {
            let mut state = gate.state.lock();
            debug_assert!(state.readers > 0);
            state.readers -= 1;
            state.closed && state.readers == 0
        };
        if drained {
            gate.drained.notify_waiters();
        }
    }
}

#[derive(Debug)]
struct MtuProbeState {
    next_step: usize,
    attempts: u8,
    next_at: Instant,
    pending: Option<(usize, u64)>,
}

impl MtuProbeState {
    fn new(now: Instant) -> Self {
        Self {
            next_step: 1,
            attempts: 0,
            next_at: now + MTU_PROBE_INTERVAL,
            pending: None,
        }
    }

    fn next_packet(&mut self, now: Instant, connection_number: u8) -> Option<Vec<u8>> {
        if now < self.next_at || self.next_step >= LITENETLIB_MTU_STEPS.len() {
            return None;
        }
        if self.attempts >= MAX_MTU_PROBE_ATTEMPTS {
            self.next_step = LITENETLIB_MTU_STEPS.len();
            self.pending = None;
            return None;
        }
        let mtu = LITENETLIB_MTU_STEPS[self.next_step];
        let token = rand::random::<u64>();
        self.attempts += 1;
        self.next_at = now + MTU_PROBE_INTERVAL;
        self.pending = Some((mtu, token));
        let mut packet = vec![0; mtu];
        packet[0] = PacketProperty::MtuCheck as u8 | (connection_number << 5);
        packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet[5..13].copy_from_slice(&token.to_le_bytes());
        packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
        Some(packet)
    }

    fn accept_response(&mut self, bytes: &[u8], connection_number: u8) -> Option<usize> {
        let (mtu, token) = self.pending?;
        if bytes.len() != mtu
            || bytes[0] != (PacketProperty::MtuOk as u8 | (connection_number << 5))
            || bytes[1..5] != (mtu as i32).to_le_bytes()
            || bytes[5..13] != token.to_le_bytes()
            || bytes[13..mtu - 4].iter().any(|&byte| byte != 0)
            || bytes[mtu - 4..] != (mtu as i32).to_le_bytes()
        {
            return None;
        }
        self.pending = None;
        self.next_step += 1;
        self.attempts = 0;
        self.next_at = Instant::now() + MTU_PROBE_INTERVAL;
        Some(mtu)
    }
}

fn try_send_mtu_probe(
    state: &mut MtuProbeState,
    now: Instant,
    connection_number: u8,
    mut send: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<()> {
    let previous_pending = state.pending;
    let Some(packet) = state.next_packet(now, connection_number) else {
        return Ok(());
    };
    match send(&packet) {
        Ok(true) => Ok(()),
        result => {
            // No new token was sent. Keep any earlier in-flight probe valid, and retry this
            // step after the usual interval without spending an attempt.
            state.attempts -= 1;
            state.pending = previous_pending;
            result.map(|_| ())
        }
    }
}

impl PeerState {
    #[inline]
    pub(crate) fn mark_reliable_active(&self) {
        self.reliable_active.store(true, Ordering::Release);
        self.dispatch_wake.wake();
    }

    #[inline]
    fn mark_ordered_reorder_active(&self) {
        self.ordered_reorder_active.store(true, Ordering::Release);
        self.dispatch_wake.wake();
    }

    fn total_pending(&self) -> usize {
        self.pending_total.load(Ordering::Relaxed)
    }

    fn total_queued(&self) -> usize {
        self.outgoing_reliable
            .lock()
            .values()
            .map(VecDeque::len)
            .sum()
    }

    /// Clear `reliable_active` once nothing is queued, in flight, or waiting to be ACKed.
    /// Keep all producer locks held through the clear so a concurrent producer either becomes
    /// visible here or sets the flag again after publishing its work.
    fn refresh_reliable_active(&self) {
        let datagrams = self.pending_datagrams.lock();
        if !datagrams.is_empty() {
            return;
        }
        let pending = self.pending_reliable.lock();
        if pending.values().any(|queue| !queue.is_empty()) {
            return;
        }
        let outgoing = self.outgoing_reliable.lock();
        if outgoing.values().any(|queue| !queue.is_empty()) {
            return;
        }
        let acks = self.outgoing_acks.lock();
        if acks.values().any(|ack| ack.dirty) {
            return;
        }
        self.reliable_active.store(false, Ordering::Release);
    }

    fn clear_ordered_reorder(&self) {
        self.read_gate.close_admission();
        self.read_gate
            .ordered_cleanup_pending
            .store(true, Ordering::Release);
        self.flush_ordered_reorder_cleanup();
    }

    fn flush_ordered_reorder_cleanup(&self) {
        loop {
            if !self
                .read_gate
                .ordered_cleanup_pending
                .load(Ordering::Acquire)
            {
                return;
            }
            let Some(mut receive) = self.remote_ordered_sequence.try_lock() else {
                // The ordered receive guard flushes this flag after dropping its cursor.
                return;
            };
            if !self
                .read_gate
                .ordered_cleanup_pending
                .swap(false, Ordering::AcqRel)
            {
                return;
            }
            receive.clear();
            *self.incoming_fragments.lock() = IncomingFragmentState::default();
            self.ordered_reorder_active.store(false, Ordering::Release);
            drop(receive);
            // A concurrent close can set the flag while the cursor is held. Loop once more
            // so that a request cannot be stranded between the final check and unlock.
        }
    }
}

/// Owns the ordered receive cursor and services cleanup requested reentrantly by a callback
/// after releasing the cursor. Cleanup never waits for a callback or spawns a background task.
struct OrderedReceiveGuard<'a> {
    peer: &'a PeerState,
    receive: Option<parking_lot::MutexGuard<'a, HashMap<u8, OrderedReceiveState>>>,
}

impl<'a> OrderedReceiveGuard<'a> {
    fn lock(peer: &'a PeerState) -> Self {
        Self {
            peer,
            receive: Some(peer.remote_ordered_sequence.lock()),
        }
    }

    fn route_realtime(
        &mut self,
        handle: &TransportHandle,
        event: &ServerEvent,
        expected: &'a Arc<PeerState>,
    ) -> bool {
        let ServerEvent::Message { peer, .. } = event else {
            return false;
        };
        if *peer != expected.id
            || expected.read_gate.is_closed()
            || !handle.is_current_peer_state(*peer, expected)
        {
            return false;
        }
        let Some(handler) = handle.realtime_handler.read().clone() else {
            return false;
        };

        expected
            .read_gate
            .ordered_callback_active
            .store(true, Ordering::Release);
        let callback_guard = OrderedCallbackGuard(&expected.read_gate.ordered_callback_active);
        drop(self.receive.take());
        let consumed = handler(
            event,
            PeerSession {
                peer: *peer,
                state: expected.clone(),
            },
        );
        self.receive = Some(expected.remote_ordered_sequence.lock());
        drop(callback_guard);
        consumed
    }
}

struct OrderedCallbackGuard<'a>(&'a AtomicBool);

impl Drop for OrderedCallbackGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl std::ops::Deref for OrderedReceiveGuard<'_> {
    type Target = HashMap<u8, OrderedReceiveState>;

    fn deref(&self) -> &Self::Target {
        self.receive
            .as_deref()
            .expect("ordered receive guard is held")
    }
}

impl std::ops::DerefMut for OrderedReceiveGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.receive
            .as_deref_mut()
            .expect("ordered receive guard is held")
    }
}

impl Drop for OrderedReceiveGuard<'_> {
    fn drop(&mut self) {
        drop(self.receive.take());
        self.peer.flush_ordered_reorder_cleanup();
    }
}

#[derive(Debug, Clone)]
struct PendingReliable {
    sequence: u16,
    completion_generation: u64,
    bytes: Vec<u8>,
    last_sent: Instant,
}

#[derive(Debug, Clone)]
struct OutgoingReliable {
    completion_generation: u64,
    payload: Vec<u8>,
    fragment: Option<ReliableFragment>,
}

#[derive(Debug, Clone, Copy)]
struct ReliableFragment {
    id: u16,
    part: u16,
    total: u16,
}

#[derive(Debug, Clone)]
struct AckState {
    window_start: u16,
    bits: Vec<u8>,
    /// Set by `queue_ack` whenever a new bit is set or the window advances, and cleared by
    /// the dispatch loop once the packet has been built. Previously every pass drained and
    /// reallocated the whole window for every channel of every peer, even when nothing had
    /// been received since the previous pass.
    dirty: bool,
}

#[derive(Debug, Clone, Copy)]
struct PendingRequestInfo {
    connect_time: i64,
    connection_number: u8,
    expires_at: Instant,
}

#[derive(Debug)]
struct OrderedReceiveState {
    expected: u16,
    committed: [Option<u16>; DEFAULT_WINDOW_SIZE],
    future: HashMap<u16, RetainedOrderedMessage>,
}

#[derive(Debug)]
struct UnorderedReceiveState {
    expected: u16,
    received: [Option<u16>; DEFAULT_WINDOW_SIZE],
}

impl Default for UnorderedReceiveState {
    fn default() -> Self {
        Self {
            expected: 0,
            received: [None; DEFAULT_WINDOW_SIZE],
        }
    }
}

impl UnorderedReceiveState {
    fn contains(&self, sequence: u16) -> bool {
        self.received[sequence as usize % DEFAULT_WINDOW_SIZE] == Some(sequence)
    }

    fn commit(&mut self, sequence: u16) {
        self.received[sequence as usize % DEFAULT_WINDOW_SIZE] = Some(sequence);
        while self.contains(self.expected) {
            self.expected = self.expected.wrapping_add(1) % MAX_SEQUENCE;
        }
    }
}

#[derive(Debug)]
struct RetainedOrderedMessage {
    payload: Bytes,
    fragment: Option<IncomingFragment>,
    _budgets: Vec<ReorderBudgetToken>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IncomingFragment {
    id: u16,
    part: u16,
    total: u16,
}

fn buffered_fragment_parts(
    receive: &OrderedReceiveGuard<'_>,
    channel_id: u8,
    fragment: IncomingFragment,
) -> Vec<bool> {
    let mut present = vec![false; fragment.total as usize];
    if let Some(state) = receive.get(&channel_id) {
        for retained in state.future.values() {
            if let Some(buffered) = retained.fragment {
                if buffered.id == fragment.id && buffered.total == fragment.total {
                    present[buffered.part as usize] = true;
                }
            }
        }
    }
    present
}

#[derive(Debug, Hash, PartialEq, Eq, Clone)]
struct IncomingFragmentKey {
    channel_id: u8,
    id: u16,
}

#[derive(Debug)]
struct IncomingFragmentAssembly {
    total: u16,
    parts: Vec<Option<Bytes>>,
    received: usize,
    bytes: usize,
    reserved_bytes: usize,
    fragment_size: Option<usize>,
    _metadata_budget: ReorderBudgetToken,
    _budgets: Vec<ReorderBudgetToken>,
    completion_budgets: Vec<Option<ReorderBudgetToken>>,
}

#[derive(Debug, Default)]
struct IncomingFragmentState {
    assemblies: HashMap<IncomingFragmentKey, IncomingFragmentAssembly>,
    /// Actual fragment payload bytes retained so far.
    bytes: usize,
    /// Per-assembly completion capacity reserved against the peer limit.
    reserved_bytes: usize,
}

#[derive(Debug)]
enum FragmentInsertError {
    Invalid(Bytes, ReorderBudgetToken),
    Limit(Bytes, ReorderBudgetToken),
    Budget(Bytes, ReorderBudgetToken),
}

impl IncomingFragmentState {
    fn take_completion_budget(
        &mut self,
        channel_id: u8,
        fragment: IncomingFragment,
    ) -> Option<ReorderBudgetToken> {
        self.assemblies
            .get_mut(&IncomingFragmentKey {
                channel_id,
                id: fragment.id,
            })?
            .completion_budgets
            .get_mut(fragment.part as usize)?
            .take()
    }

    #[allow(clippy::too_many_arguments)]
    fn insert(
        &mut self,
        channel_id: u8,
        fragment: IncomingFragment,
        payload: Bytes,
        budget: ReorderBudgetToken,
        reorder_budget: &Arc<ReorderBudget>,
        peer_usage: &Arc<PeerReorderUsage>,
        already_buffered_parts: &[bool],
    ) -> std::result::Result<Option<(Bytes, Vec<ReorderBudgetToken>)>, FragmentInsertError> {
        if fragment.total < 2
            || fragment.total as usize > MAX_INCOMING_FRAGMENT_PARTS
            || fragment.part >= fragment.total
            || payload.is_empty()
            || payload.len()
                > LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1]
                    - LITENETLIB_FRAGMENTED_HEADER_SIZE
        {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        let key = IncomingFragmentKey {
            channel_id,
            id: fragment.id,
        };
        let index = fragment.part as usize;
        if !self.assemblies.contains_key(&key) {
            if self.assemblies.len() >= MAX_INCOMING_FRAGMENT_ASSEMBLIES {
                return Err(FragmentInsertError::Limit(payload, budget));
            }
            let final_part = fragment.part + 1 == fragment.total;
            let minimum_message_bytes = if final_part {
                1
            } else {
                (fragment.total as usize - 1)
                    .saturating_mul(payload.len())
                    .saturating_add(1)
            };
            if minimum_message_bytes > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER {
                return Err(FragmentInsertError::Invalid(payload, budget));
            }
            // A non-final part determines the full part size, so reserve the entire
            // assembly up front. If the final part arrives first, temporarily reserve the
            // peer budget until a non-final part reveals the actual chunk size.
            let reserved_bytes = if final_part {
                MAX_INCOMING_FRAGMENT_BYTES_PER_PEER
            } else {
                (fragment.total as usize)
                    .saturating_mul(payload.len())
                    .min(MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
            };
            if self
                .reserved_bytes
                .checked_add(reserved_bytes)
                .is_none_or(|n| n > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
            {
                return Err(FragmentInsertError::Limit(payload, budget));
            }
            let metadata_bytes =
                std::mem::size_of::<Option<Bytes>>().saturating_mul(fragment.total as usize);
            let Some(metadata_budget) = reorder_budget.try_reserve(peer_usage, metadata_bytes)
            else {
                return Err(FragmentInsertError::Budget(payload, budget));
            };
            let max_payload = LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1]
                - LITENETLIB_FRAGMENTED_HEADER_SIZE;
            let reserved_part_bytes = if final_part {
                max_payload
            } else {
                payload.len()
            };
            let mut completion_budgets = std::iter::repeat_with(|| None)
                .take(fragment.total as usize)
                .collect::<Vec<_>>();
            for (part_index, slot) in completion_budgets.iter_mut().enumerate() {
                if part_index == index
                    || already_buffered_parts
                        .get(part_index)
                        .copied()
                        .unwrap_or(false)
                {
                    continue;
                }
                let Some(reservation) = reorder_budget.try_reserve(peer_usage, reserved_part_bytes)
                else {
                    return Err(FragmentInsertError::Budget(payload, budget));
                };
                *slot = Some(reservation);
            }
            self.assemblies.insert(
                key.clone(),
                IncomingFragmentAssembly {
                    total: fragment.total,
                    parts: vec![None; fragment.total as usize],
                    received: 0,
                    bytes: 0,
                    reserved_bytes,
                    fragment_size: None,
                    _metadata_budget: metadata_budget,
                    _budgets: Vec::new(),
                    completion_budgets,
                },
            );
            self.reserved_bytes += reserved_bytes;
        }
        let assembly = self.assemblies.get_mut(&key).unwrap();
        if assembly.total != fragment.total {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        if let Some(existing) = &assembly.parts[index] {
            if existing != &payload {
                return Err(FragmentInsertError::Invalid(payload, budget));
            }
            return Ok(None);
        }
        let full_part = index + 1 != fragment.total as usize;
        if full_part {
            if let Some(size) = assembly.fragment_size {
                if size != payload.len() {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                }
            } else {
                if assembly.parts.iter().enumerate().any(|(i, part)| {
                    i + 1 != fragment.total as usize
                        && part.as_ref().is_some_and(|p| p.len() != payload.len())
                }) || assembly
                    .parts
                    .last()
                    .is_some_and(|part| part.as_ref().is_some_and(|p| p.len() > payload.len()))
                {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                }
                let minimum_message_bytes = (assembly.total as usize - 1)
                    .saturating_mul(payload.len())
                    .saturating_add(1);
                if minimum_message_bytes > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                }
                let reserved_bytes = (assembly.total as usize)
                    .saturating_mul(payload.len())
                    .min(MAX_INCOMING_FRAGMENT_BYTES_PER_PEER);
                // A final-part-first assembly reserved the whole peer budget. Once the
                // chunk size is known, release any excess for other channel assemblies.
                self.reserved_bytes -= assembly.reserved_bytes - reserved_bytes;
                assembly.reserved_bytes = reserved_bytes;
                assembly.fragment_size = Some(payload.len());
                for reservation in assembly.completion_budgets.iter_mut().flatten() {
                    reservation.shrink_to_payload_bytes(payload.len());
                }
            }
        } else if assembly
            .fragment_size
            .is_some_and(|size| payload.len() > size)
        {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        if assembly
            .bytes
            .checked_add(payload.len())
            .is_none_or(|n| n > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
        {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        assembly.bytes += payload.len();
        self.bytes += payload.len();
        assembly.received += 1;
        assembly.parts[index] = Some(payload);
        if let Some(mut reservation) = assembly.completion_budgets[index].take() {
            drop(budget);
            reservation.shrink_to_payload_bytes(assembly.parts[index].as_ref().unwrap().len());
            assembly._budgets.push(reservation);
        } else {
            assembly._budgets.push(budget);
        }
        if assembly.received != assembly.total as usize {
            return Ok(None);
        }
        let assembly = self.assemblies.remove(&key).unwrap();
        self.bytes -= assembly.bytes;
        self.reserved_bytes -= assembly.reserved_bytes;
        let mut joined = Vec::with_capacity(assembly.bytes);
        for part in &assembly.parts {
            joined.extend_from_slice(part.as_ref().unwrap());
        }
        Ok(Some((Bytes::from(joined), assembly._budgets)))
    }
}

#[derive(Debug, Default)]
struct ReorderBudgetUsage {
    retained_packets: usize,
    retained_bytes: usize,
    high_water_packets: usize,
    high_water_bytes: usize,
}

#[derive(Debug)]
struct ReorderBudget {
    usage: parking_lot::Mutex<ReorderBudgetUsage>,
    limits: ReorderBudgetLimits,
}

impl Default for ReorderBudget {
    fn default() -> Self {
        Self {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits: ReorderBudgetLimits::default(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ReorderBudgetLimits {
    packets: usize,
    bytes: usize,
    peer_packets: usize,
    peer_bytes: usize,
}

impl Default for ReorderBudgetLimits {
    fn default() -> Self {
        Self {
            packets: MAX_ORDERED_REORDER_PACKETS_GLOBAL,
            bytes: MAX_ORDERED_REORDER_BYTES_GLOBAL,
            peer_packets: MAX_ORDERED_REORDER_PACKETS_PER_PEER,
            peer_bytes: MAX_ORDERED_REORDER_BYTES_PER_PEER,
        }
    }
}

#[derive(Debug, Default)]
struct PeerReorderUsage {
    retained_packets: AtomicUsize,
    retained_bytes: AtomicUsize,
}

#[derive(Debug)]
struct ReorderBudgetToken {
    budget: Arc<ReorderBudget>,
    peer: Arc<PeerReorderUsage>,
    charged_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReorderBudgetSnapshot {
    pub retained_packets: usize,
    pub retained_bytes: usize,
    pub high_water_packets: usize,
    pub high_water_bytes: usize,
    pub max_packets: usize,
    pub max_bytes: usize,
    pub max_packets_per_peer: usize,
    pub max_bytes_per_peer: usize,
}

impl ReorderBudget {
    #[cfg(test)]
    fn with_limits(limits: ReorderBudgetLimits) -> Arc<Self> {
        Arc::new(Self {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits,
        })
    }

    fn try_reserve(
        self: &Arc<Self>,
        peer: &Arc<PeerReorderUsage>,
        payload_bytes: usize,
    ) -> Option<ReorderBudgetToken> {
        let charged_bytes = payload_bytes.checked_add(ORDERED_REORDER_ENTRY_OVERHEAD)?;
        let mut usage = self.usage.lock();
        let peer_packets = peer.retained_packets.load(Ordering::Relaxed);
        let peer_bytes = peer.retained_bytes.load(Ordering::Relaxed);
        if usage.retained_packets >= self.limits.packets
            || usage.retained_bytes.checked_add(charged_bytes)? > self.limits.bytes
            || peer_packets >= self.limits.peer_packets
            || peer_bytes.checked_add(charged_bytes)? > self.limits.peer_bytes
        {
            return None;
        }
        usage.retained_packets += 1;
        usage.retained_bytes += charged_bytes;
        usage.high_water_packets = usage.high_water_packets.max(usage.retained_packets);
        usage.high_water_bytes = usage.high_water_bytes.max(usage.retained_bytes);
        peer.retained_packets
            .store(peer_packets + 1, Ordering::Relaxed);
        peer.retained_bytes
            .store(peer_bytes + charged_bytes, Ordering::Relaxed);
        Some(ReorderBudgetToken {
            budget: self.clone(),
            peer: peer.clone(),
            charged_bytes,
        })
    }

    fn snapshot(&self) -> ReorderBudgetSnapshot {
        let usage = self.usage.lock();
        ReorderBudgetSnapshot {
            retained_packets: usage.retained_packets,
            retained_bytes: usage.retained_bytes,
            high_water_packets: usage.high_water_packets,
            high_water_bytes: usage.high_water_bytes,
            max_packets: self.limits.packets,
            max_bytes: self.limits.bytes,
            max_packets_per_peer: self.limits.peer_packets,
            max_bytes_per_peer: self.limits.peer_bytes,
        }
    }
}

impl ReorderBudgetToken {
    fn shrink_to_payload_bytes(&mut self, payload_bytes: usize) {
        let Some(target_bytes) = payload_bytes.checked_add(ORDERED_REORDER_ENTRY_OVERHEAD) else {
            return;
        };
        if target_bytes >= self.charged_bytes {
            return;
        }
        let released = self.charged_bytes - target_bytes;
        let mut usage = self.budget.usage.lock();
        usage.retained_bytes -= released;
        self.peer
            .retained_bytes
            .fetch_sub(released, Ordering::Relaxed);
        self.charged_bytes = target_bytes;
    }
}

impl Drop for ReorderBudgetToken {
    fn drop(&mut self) {
        let mut usage = self.budget.usage.lock();
        debug_assert!(usage.retained_packets > 0);
        debug_assert!(usage.retained_bytes >= self.charged_bytes);
        usage.retained_packets -= 1;
        usage.retained_bytes -= self.charged_bytes;
        self.peer.retained_packets.fetch_sub(1, Ordering::Relaxed);
        self.peer
            .retained_bytes
            .fetch_sub(self.charged_bytes, Ordering::Relaxed);
    }
}

impl Default for OrderedReceiveState {
    fn default() -> Self {
        Self {
            expected: 0,
            committed: [None; DEFAULT_WINDOW_SIZE],
            future: HashMap::new(),
        }
    }
}

impl OrderedReceiveState {
    fn is_committed(&self, sequence: u16) -> bool {
        self.committed[sequence as usize % DEFAULT_WINDOW_SIZE] == Some(sequence)
    }

    fn commit(&mut self, sequence: u16) {
        debug_assert_eq!(sequence, self.expected);
        self.committed[sequence as usize % DEFAULT_WINDOW_SIZE] = Some(sequence);
        self.expected = sequence.wrapping_add(1) % MAX_SEQUENCE;
    }
}

#[derive(Clone)]
pub struct TransportHandle {
    ping_interval: Duration,
    disconnect_timeout: Duration,
    initial_mtu: usize,
    fixed_mtu: bool,
    discover_mtu: bool,
    raw_socket: Arc<std::net::UdpSocket>,
    socket: Option<Arc<UdpSocket>>,
    synchronous_sender: Option<Arc<std::net::UdpSocket>>,
    peers: Arc<DashMap<PeerId, Arc<PeerState>>>,
    by_addr: Arc<DashMap<SocketAddr, PeerId>>,
    pending_requests: Arc<parking_lot::Mutex<HashMap<SocketAddr, PendingRequestInfo>>>,
    pre_auth_limiter: Arc<parking_lot::Mutex<pre_auth::Limiter>>,
    peer_allocation: Arc<parking_lot::Mutex<()>>,
    allocated_peer_ids: Arc<parking_lot::Mutex<HashSet<PeerId>>>,
    next_peer_id: Arc<AtomicU16>,
    timeout_scan_end: Arc<AtomicUsize>,
    reusable_peer_ids: Arc<parking_lot::Mutex<VecDeque<PeerId>>>,
    retired_peer_ids: Arc<parking_lot::Mutex<HashSet<PeerId>>>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    reliable_dispatch_wake: Arc<ReliableDispatchWake>,
    stats: Arc<TransportStats>,
    reorder_budget: Arc<ReorderBudget>,
    realtime_handler: Arc<parking_lot::RwLock<Option<Arc<RealtimeHandler>>>>,
    lifecycle_event_senders: Arc<parking_lot::RwLock<Option<LifecycleEventSenders>>>,
    ordered_event_sender: Arc<parking_lot::RwLock<Option<mpsc::Sender<ServerEvent>>>>,
    ordered_admission: Arc<parking_lot::RwLock<Option<Arc<OrderedAdmissionQueues>>>>,
    /// Send-side CompactMerged toggle (BasisVR `LNLTransportConfig` parity).
    /// Defaults to true; when false, qualifying batches pack as classic
    /// LiteNetLib Merged datagrams instead.
    compact_merge_send: Arc<AtomicBool>,
    #[cfg(test)]
    test_blocked_send_addrs: Arc<parking_lot::RwLock<HashSet<SocketAddr>>>,
    #[cfg(test)]
    test_event_full_count: Arc<AtomicUsize>,
    #[cfg(test)]
    test_ordered_rejected_count: Arc<AtomicUsize>,
    #[cfg(test)]
    test_ordered_duplicate_count: Arc<AtomicUsize>,
    #[cfg(test)]
    test_stale_connection_count: Arc<AtomicUsize>,
}

/// An incarnation of a connection, so queued work cannot target a reused peer ID.
#[derive(Debug, Clone)]
pub struct PeerSession {
    peer: PeerId,
    state: Arc<PeerState>,
}

impl PeerSession {
    /// Configured or negotiated datagram size for this connection.
    pub fn mtu(&self) -> usize {
        self.state.confirmed_mtu.load(Ordering::Relaxed)
    }

    pub fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer
    }

    pub fn try_read_lease(&self) -> Option<PeerSessionReadLease> {
        self.state.read_gate.try_acquire(self.peer, &self.state)
    }

    pub async fn wait_for_read_leases(&self) {
        self.state.read_gate.close_admission();
        self.state.read_gate.wait_for_readers().await;
    }
}

/// Return true when a message was consumed. Implementations must never block on capacity.
pub type RealtimeHandler = dyn Fn(&ServerEvent, PeerSession) -> bool + Send + Sync;

impl TransportHandle {
    pub async fn bind(addr: SocketAddr) -> Result<(Self, mpsc::Receiver<ServerEvent>)> {
        Self::bind_with_statistics_options(addr, true, true).await
    }

    pub async fn bind_with_statistics(
        addr: SocketAddr,
        enable_statistics: bool,
    ) -> Result<(Self, mpsc::Receiver<ServerEvent>)> {
        Self::bind_with_statistics_options(addr, enable_statistics, enable_statistics).await
    }

    pub async fn bind_with_statistics_options(
        addr: SocketAddr,
        enable_statistics: bool,
        enable_extended_statistics: bool,
    ) -> Result<(Self, mpsc::Receiver<ServerEvent>)> {
        Self::bind_configured(
            addr,
            &ServerConfig::default(),
            enable_statistics,
            enable_extended_statistics,
        )
        .await
    }

    pub async fn bind_with_server_config(
        addr: SocketAddr,
        config: &ServerConfig,
    ) -> Result<(Self, mpsc::Receiver<ServerEvent>)> {
        Self::bind_configured(
            addr,
            config,
            config.enable_statistics || config.health_include_extended_metrics,
            config.health_include_extended_metrics,
        )
        .await
    }

    async fn bind_configured(
        addr: SocketAddr,
        config: &ServerConfig,
        statistics: bool,
        extended: bool,
    ) -> Result<(Self, mpsc::Receiver<ServerEvent>)> {
        let (handle, _, events) = Self::bind_configured_options(
            addr,
            statistics,
            extended,
            262_144,
            udp_receive_worker_count(),
            config,
        )
        .await?;
        Ok((handle, events))
    }

    #[cfg(test)]
    async fn bind_with_options(
        addr: SocketAddr,
        statistics: bool,
        extended: bool,
        capacity: usize,
        workers: usize,
    ) -> Result<(Self, mpsc::Sender<ServerEvent>, mpsc::Receiver<ServerEvent>)> {
        Self::bind_configured_options(
            addr,
            statistics,
            extended,
            capacity,
            workers,
            &ServerConfig::default(),
        )
        .await
    }

    async fn bind_configured_options(
        addr: SocketAddr,
        enable_statistics: bool,
        enable_extended_statistics: bool,
        event_capacity: usize,
        receive_workers: usize,
        config: &ServerConfig,
    ) -> Result<(Self, mpsc::Sender<ServerEvent>, mpsc::Receiver<ServerEvent>)> {
        config
            .validate_transport()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        #[cfg(target_os = "linux")]
        let use_blocking_recv_thread = receive_workers == 1;
        #[cfg(not(target_os = "linux"))]
        let use_blocking_recv_thread = false;

        let std_socket = bind_std_udp_socket(addr, !use_blocking_recv_thread)?;
        let (raw_socket, socket) = if use_blocking_recv_thread {
            std_socket.set_read_timeout(Some(Duration::from_millis(50)))?;
            (Arc::new(std_socket), None)
        } else {
            let cloned: std::net::UdpSocket =
                socket2::SockRef::from(&std_socket).try_clone()?.into();
            let async_socket = Arc::new(UdpSocket::from_std(std_socket)?);
            (Arc::new(cloned), Some(async_socket))
        };
        let (tx, rx) = mpsc::channel(event_capacity);
        let handle = Self {
            ping_interval: Duration::from_millis(config.ping_interval as u64),
            disconnect_timeout: Duration::from_millis(config.disconnect_timeout as u64),
            initial_mtu: if config.mtu_override > 0 {
                config.mtu_override as usize
            } else {
                LITENETLIB_INITIAL_MTU
            },
            fixed_mtu: config.mtu_override > 0,
            discover_mtu: config.mtu_discovery && config.mtu_override == 0,
            raw_socket: raw_socket.clone(),
            socket,
            synchronous_sender: None,
            peers: Arc::new(DashMap::new()),
            by_addr: Arc::new(DashMap::new()),
            pending_requests: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            pre_auth_limiter: Arc::new(parking_lot::Mutex::new(pre_auth::Limiter::default())),
            peer_allocation: Arc::new(parking_lot::Mutex::new(())),
            allocated_peer_ids: Arc::new(parking_lot::Mutex::new(HashSet::new())),
            next_peer_id: Arc::new(AtomicU16::new(0)),
            timeout_scan_end: Arc::new(AtomicUsize::new(0)),
            reusable_peer_ids: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            retired_peer_ids: Arc::new(parking_lot::Mutex::new(HashSet::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
            reliable_dispatch_wake: Arc::new(ReliableDispatchWake::default()),
            stats: Arc::new(TransportStats::new(
                enable_statistics,
                enable_extended_statistics,
            )),
            reorder_budget: Arc::new(ReorderBudget::default()),
            realtime_handler: Arc::new(parking_lot::RwLock::new(None)),
            lifecycle_event_senders: Arc::new(parking_lot::RwLock::new(None)),
            ordered_event_sender: Arc::new(parking_lot::RwLock::new(None)),
            ordered_admission: Arc::new(parking_lot::RwLock::new(None)),
            compact_merge_send: Arc::new(AtomicBool::new(true)),
            #[cfg(test)]
            test_blocked_send_addrs: Arc::new(parking_lot::RwLock::new(HashSet::new())),
            #[cfg(test)]
            test_event_full_count: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            test_ordered_rejected_count: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            test_ordered_duplicate_count: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            test_stale_connection_count: Arc::new(AtomicUsize::new(0)),
        };
        #[cfg(target_os = "linux")]
        if use_blocking_recv_thread {
            let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
            let rt_handle = tokio::runtime::Handle::current();
            let recv_handle = handle.clone();
            let recv_tx = tx.clone();
            std::thread::Builder::new()
                .name("BSR-UdpRecv".into())
                .spawn(move || {
                    blocking_read_thread(recv_handle, recv_tx, raw_socket, rt_handle, drop_rx);
                })?;
            spawn_receiver_sentinel(handle.shutdown_notify.clone(), drop_tx);
        } else {
            for _ in 0..receive_workers {
                tokio::spawn(read_loop(handle.clone(), tx.clone()));
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = use_blocking_recv_thread;
            for _ in 0..receive_workers {
                tokio::spawn(read_loop(handle.clone(), tx.clone()));
            }
        }
        tokio::spawn(timeout_loop(handle.clone(), tx.clone()));
        tokio::spawn(reliable_dispatch_loop(handle.clone(), tx.clone()));
        tokio::spawn(reliable_maintenance_loop(handle.clone()));
        Ok((handle, tx, rx))
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.raw_socket.local_addr()
    }

    pub fn set_realtime_handler(&self, handler: Option<Arc<RealtimeHandler>>) {
        *self.realtime_handler.write() = handler;
    }

    /// Install bounded connection and disconnect ingress queues once, before application
    /// dispatch starts. With no installed queues, lifecycle events use the bind event queue.
    pub fn enable_lifecycle_event_queues(
        &self,
        connection_capacity: usize,
        disconnect_capacity: usize,
    ) -> Result<LifecycleEventReceivers> {
        if connection_capacity == 0 || disconnect_capacity == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "lifecycle event capacities must be positive",
            )
            .into());
        }
        let mut configured = self.lifecycle_event_senders.write();
        if configured.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "lifecycle event queues already installed",
            )
            .into());
        }
        let (connection_sender, connections) = mpsc::channel(connection_capacity);
        let (disconnect_sender, disconnects) = mpsc::channel(disconnect_capacity);
        *configured = Some(LifecycleEventSenders {
            connections: connection_sender,
            disconnects: disconnect_sender,
        });
        Ok(LifecycleEventReceivers {
            connections,
            disconnects,
        })
    }

    fn lifecycle_senders(&self) -> Option<LifecycleEventSenders> {
        self.lifecycle_event_senders.read().clone()
    }

    /// A nonblocking send handle for a dedicated OS thread. It retains the server's
    /// bound address and shared peer/statistics state, without reactor readiness checks.
    pub fn dedicated_unreliable_sender(&self) -> std::io::Result<Self> {
        let mut handle = self.clone();
        #[cfg(target_os = "linux")]
        {
            handle.synchronous_sender = Some(Arc::clone(&self.raw_socket));
        }
        #[cfg(not(target_os = "linux"))]
        {
            let socket: std::net::UdpSocket = socket2::SockRef::from(self.raw_socket.as_ref())
                .try_clone()?
                .into();
            socket.set_nonblocking(true)?;
            handle.synchronous_sender = Some(Arc::new(socket));
        }
        Ok(handle)
    }

    /// Install a bounded ordered ingress queue once, before application dispatch starts.
    /// A full queue withholds new ordered admission/ACKs without blocking lifecycle traffic.
    pub fn enable_ordered_event_queue(
        &self,
        capacity: usize,
    ) -> Result<mpsc::Receiver<ServerEvent>> {
        if capacity == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "ordered event capacity must be positive",
            )
            .into());
        }
        let mut configured = self.ordered_event_sender.write();
        let admission = self.ordered_admission.write();
        if configured.is_some() || admission.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "ordered event queue already installed",
            )
            .into());
        }
        let (sender, receiver) = mpsc::channel(capacity);
        *configured = Some(sender);
        Ok(receiver)
    }

    /// Install independent bounded regular and critical ordered queues with outstanding-work quotas.
    pub fn enable_ordered_admission(
        &self,
        config: OrderedAdmissionConfig,
    ) -> Result<(mpsc::Receiver<OrderedEvent>, mpsc::Receiver<OrderedEvent>)> {
        if config.regular_capacity == 0
            || config.critical_capacity == 0
            || config.per_lane == 0
            || config.per_peer == 0
            || config.critical_per_lane == 0
            || config.critical_per_peer == 0
            || config.critical_channel > 63
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "ordered admission limits must be positive",
            )
            .into());
        }
        let legacy = self.ordered_event_sender.write();
        let mut configured = self.ordered_admission.write();
        if legacy.is_some() || configured.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "ordered event queue already installed",
            )
            .into());
        }
        let (regular_tx, regular_rx) = mpsc::channel(config.regular_capacity);
        let (critical_tx, critical_rx) = mpsc::channel(config.critical_capacity);
        let state = Arc::new(OrderedAdmissionState {
            limits: config,
            regular_total: AtomicUsize::new(0),
            critical_total: AtomicUsize::new(0),
        });
        *configured = Some(Arc::new(OrderedAdmissionQueues {
            regular: regular_tx,
            critical: critical_tx,
            budget: state,
        }));
        Ok((regular_rx, critical_rx))
    }

    pub fn peer_session(&self, peer: PeerId) -> Option<PeerSession> {
        self.peers.get(&peer).map(|state| PeerSession {
            peer,
            state: state.clone(),
        })
    }

    pub fn is_current_session(&self, session: &PeerSession) -> bool {
        self.peers
            .get(&session.peer)
            .is_some_and(|state| Arc::ptr_eq(&state, &session.state))
    }

    /// Whether this incarnation has finished reliable delivery on a channel.
    /// Closed or replaced recipients no longer need to acknowledge lifecycle barriers.
    /// Call after enqueueing the barrier packet; a later producer may enqueue new work.
    /// A busy send turn is conservatively non-idle because the dispatcher can temporarily
    /// hold dequeued packets in a local batch before publishing their in-flight entries.
    pub fn reliable_channel_idle(
        &self,
        session: &PeerSession,
        channel: u8,
        delivery: DeliveryMethod,
    ) -> bool {
        if session.state.read_gate.is_closed() || !self.is_current_session(session) {
            return true;
        }
        let Some(_send_turn) = try_peer_send_turn(&session.state) else {
            return false;
        };
        let channel_id = DeliveryMethod::channel_id(channel, delivery);
        // Match refresh_reliable_active's lock order. Unsent datagrams can contain an ACKed
        // retransmission or another channel; retaining any of them conservatively delays reuse.
        let datagrams = session.state.pending_datagrams.lock();
        let pending = session.state.pending_reliable.lock();
        let outgoing = session.state.outgoing_reliable.lock();
        datagrams.is_empty()
            && pending.get(&channel_id).is_none_or(VecDeque::is_empty)
            && outgoing.get(&channel_id).is_none_or(VecDeque::is_empty)
    }

    /// Whether all reliable delivery has completed for this captured recipient.
    /// Lifecycle retirement must also cover ownership, resource and other reliable messages
    /// referencing a departed ID, because their channels are independent of the leave channel.
    /// Closed/replaced recipients resolve the barrier; a busy send turn conservatively does not.
    pub fn reliable_idle(&self, session: &PeerSession) -> bool {
        if session.state.read_gate.is_closed() || !self.is_current_session(session) {
            return true;
        }
        let Some(_send_turn) = try_peer_send_turn(&session.state) else {
            return false;
        };
        let datagrams = session.state.pending_datagrams.lock();
        let pending = session.state.pending_reliable.lock();
        let outgoing = session.state.outgoing_reliable.lock();
        datagrams.is_empty()
            && pending.values().all(VecDeque::is_empty)
            && outgoing.values().all(VecDeque::is_empty)
    }

    /// Close admission for this incarnation and claim its keyed cleanup exactly once.
    /// `true` means the caller owns cleanup, even when transport retirement closed
    /// admission before publishing `PeerDisconnected`.
    pub fn close_session_admission(&self, session: &PeerSession) -> bool {
        if !session.state.read_gate.close_and_claim_cleanup() {
            return false;
        }
        session.state.clear_ordered_reorder();
        true
    }

    fn is_current_peer_state(&self, peer: PeerId, expected: &Arc<PeerState>) -> bool {
        self.peers
            .get(&peer)
            .is_some_and(|state| Arc::ptr_eq(&state, expected))
    }

    fn route_realtime(&self, event: &ServerEvent, expected: &Arc<PeerState>) -> bool {
        let ServerEvent::Message { peer, .. } = event else {
            return false;
        };
        if *peer != expected.id
            || expected.read_gate.is_closed()
            || !self.is_current_peer_state(*peer, expected)
        {
            return false;
        }
        let handler = self.realtime_handler.read().clone();
        handler.is_some_and(|handler| {
            handler(
                event,
                PeerSession {
                    peer: *peer,
                    state: expected.clone(),
                },
            )
        })
    }

    pub fn connected_peers_count(&self) -> usize {
        self.peers.len()
    }

    /// Configured or negotiated outbound datagram size for this peer.
    pub fn peer_mtu(&self, peer: PeerId) -> usize {
        self.peers
            .get(&peer)
            .map(|state| state.confirmed_mtu.load(Ordering::Relaxed))
            .unwrap_or(self.initial_mtu)
    }

    /// Maximum unreliable payload accepted under a fixed MTU override.
    pub fn fixed_unreliable_payload_limit(&self) -> Option<usize> {
        self.fixed_mtu.then(|| self.initial_mtu.saturating_sub(2))
    }

    pub fn shutdown(&self) {
        self.set_realtime_handler(None);
        self.shutdown.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
        self.reliable_dispatch_wake.wake();
        let peers: Vec<Arc<PeerState>> = self
            .peers
            .iter()
            .map(|peer| Arc::clone(peer.value()))
            .collect();
        for peer in peers {
            peer.clear_ordered_reorder();
        }
    }

    pub fn pending_reliable_count(&self) -> usize {
        self.peers.iter().map(|peer| peer.total_pending()).sum()
    }

    pub fn queued_reliable_count(&self) -> usize {
        self.peers.iter().map(|peer| peer.total_queued()).sum()
    }

    /// Copies peer references before sampling queues, without retaining peer-map guards.
    /// A contended queue makes its aggregate unavailable rather than waiting or reporting
    /// an incomplete total. Concurrent sends/ACKs can change depths during sampling.
    pub fn depths_snapshot(&self) -> TransportDepthSnapshot {
        let peers = self
            .peers
            .iter()
            .map(|peer| Arc::clone(peer.value()))
            .collect::<Vec<_>>();
        let mut snapshot = TransportDepthSnapshot {
            peers: peers.len(),
            ..TransportDepthSnapshot::default()
        };
        for peer in peers {
            snapshot.reliable_pending += peer.total_pending();
            snapshot.reliable_queued = snapshot.reliable_queued.and_then(|total| {
                peer.outgoing_reliable
                    .try_lock()
                    .map(|queues| total + queues.values().map(VecDeque::len).sum::<usize>())
            });
            snapshot.pending_datagrams = snapshot.pending_datagrams.and_then(|total| {
                peer.pending_datagrams
                    .try_lock()
                    .map(|queue| total + queue.len())
            });
        }
        snapshot
    }

    /// Snapshot process-wide retained Ordered receive data and its fixed limits.
    pub fn reorder_budget_snapshot(&self) -> ReorderBudgetSnapshot {
        self.reorder_budget.snapshot()
    }

    pub fn set_statistics_enabled(&self, enabled: bool) {
        let was_enabled = self.stats.enabled.load(Ordering::Relaxed);
        if enabled && !was_enabled {
            self.stats.reset();
        }
        self.stats.enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn statistics_enabled(&self) -> bool {
        self.stats.enabled.load(Ordering::Relaxed)
    }

    pub fn set_compact_merge_send(&self, enabled: bool) {
        self.compact_merge_send.store(enabled, Ordering::Relaxed);
    }

    pub fn compact_merge_send(&self) -> bool {
        self.compact_merge_send.load(Ordering::Relaxed)
    }

    pub fn set_extended_statistics_enabled(&self, enabled: bool) {
        let was_enabled = self.stats.extended_enabled.load(Ordering::Relaxed);
        if enabled && !was_enabled {
            self.stats.reset_extended();
        }
        self.stats
            .extended_enabled
            .store(enabled, Ordering::Relaxed);
    }

    pub fn extended_statistics_enabled(&self) -> bool {
        self.stats.extended_enabled.load(Ordering::Relaxed)
    }

    pub fn stats_snapshot(&self) -> TransportStatsSnapshot {
        let statistics_enabled = self.statistics_enabled();
        let extended_enabled = self.extended_statistics_enabled();
        if !statistics_enabled && !extended_enabled {
            return TransportStatsSnapshot::default();
        }
        TransportStatsSnapshot {
            raw_packets_received: if statistics_enabled {
                self.stats.raw_packets_received.load(Ordering::Relaxed)
            } else {
                0
            },
            raw_packets_sent: if statistics_enabled {
                self.stats.raw_packets_sent.load(Ordering::Relaxed)
            } else {
                0
            },
            raw_bytes_received: if statistics_enabled {
                self.stats.raw_bytes_received.load(Ordering::Relaxed)
            } else {
                0
            },
            raw_bytes_sent: if statistics_enabled {
                self.stats.raw_bytes_sent.load(Ordering::Relaxed)
            } else {
                0
            },
            raw_send_would_block: if statistics_enabled {
                self.stats.raw_send_would_block.load(Ordering::Relaxed)
            } else {
                0
            },
            non_reliable_dropped_datagrams: if statistics_enabled {
                self.stats
                    .non_reliable_dropped_datagrams
                    .load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_window_fills: if extended_enabled {
                self.stats.reliable_window_fills.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_retransmits: if extended_enabled {
                self.stats.reliable_retransmits.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_dispatch_passes: if extended_enabled {
                self.stats.reliable_dispatch_passes.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_peers_visited: if extended_enabled {
                self.stats.reliable_peers_visited.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_acks_received: if extended_enabled {
                self.stats.reliable_acks_received.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_acks_released: if extended_enabled {
                self.stats.reliable_acks_released.load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_acks_unknown_channel: if extended_enabled {
                self.stats
                    .reliable_acks_unknown_channel
                    .load(Ordering::Relaxed)
            } else {
                0
            },
            reliable_window_stalls: if extended_enabled {
                self.stats.reliable_window_stalls.load(Ordering::Relaxed)
            } else {
                0
            },
            ordered_reorder_buffered: if extended_enabled {
                self.stats.ordered_reorder_buffered.load(Ordering::Relaxed)
            } else {
                0
            },
            ordered_reorder_drained: if extended_enabled {
                self.stats.ordered_reorder_drained.load(Ordering::Relaxed)
            } else {
                0
            },
            ordered_reorder_duplicates: if extended_enabled {
                self.stats
                    .ordered_reorder_duplicates
                    .load(Ordering::Relaxed)
            } else {
                0
            },
            ordered_reorder_budget_rejections: if extended_enabled {
                self.stats
                    .ordered_reorder_budget_rejections
                    .load(Ordering::Relaxed)
            } else {
                0
            },
            unordered_duplicates: if extended_enabled {
                self.stats.unordered_duplicates.load(Ordering::Relaxed)
            } else {
                0
            },
        }
    }

    #[cfg(test)]
    async fn wait_writable(&self) {
        if let Some(socket) = &self.socket {
            socket.writable().await.unwrap();
        }
    }

    // The blocking receiver must return to dispatch even when a reply can't
    // be sent. A duplicate request can elicit another ACK or control reply.
    async fn send_control_reply(&self, bytes: &[u8], addr: SocketAddr) -> Result<()> {
        if self.socket.is_some() {
            return self.send_raw_to(bytes, addr).await;
        }
        if !self.try_send_raw_to(bytes, addr)? && !self.shutdown.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
            self.try_send_raw_to(bytes, addr)?;
        }
        Ok(())
    }

    async fn send_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<()> {
        let Some(socket) = &self.socket else {
            // Application tasks may wait for capacity without holding up intake.
            if !self.try_send_raw_to(bytes, addr)? {
                let started = Instant::now();
                loop {
                    if self.shutdown.load(Ordering::Relaxed)
                        || started.elapsed() >= self.disconnect_timeout
                    {
                        return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
                    }
                    time::sleep(Duration::from_millis(1)).await;
                    if self.try_send_raw_to(bytes, addr)? {
                        break;
                    }
                }
            }
            return Ok(());
        };
        let sent = socket.send_to(bytes, addr).await?;
        if self.statistics_enabled() {
            self.stats.raw_packets_sent.fetch_add(1, Ordering::Relaxed);
            self.stats
                .raw_bytes_sent
                .fetch_add(sent as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    fn try_send_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<bool> {
        #[cfg(test)]
        if self.test_blocked_send_addrs.read().contains(&addr) {
            if self.statistics_enabled() {
                self.stats
                    .raw_send_would_block
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(false);
        }
        let result = match (&self.synchronous_sender, &self.socket) {
            (Some(socket), _) => send_raw_dontwait(socket, bytes, addr),
            (None, Some(socket)) => socket.try_send_to(bytes, addr),
            (None, None) => send_raw_dontwait(&self.raw_socket, bytes, addr),
        };
        match result {
            Ok(sent) => {
                if self.statistics_enabled() {
                    self.stats.raw_packets_sent.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .raw_bytes_sent
                        .fetch_add(sent as u64, Ordering::Relaxed);
                }
                Ok(true)
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                self.cold_send_would_block()
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Socket backpressure is the only common send refusal and it stays rare per datagram;
    /// the WouldBlock counter keeps the per-datagram send path linear.
    #[cold]
    fn cold_send_would_block(&self) -> Result<bool> {
        if self.statistics_enabled() {
            self.stats
                .raw_send_would_block
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(false)
    }

    /// These callers discard a refused datagram. Reliable/ACK/MTU callers use
    /// try_send_raw_to directly and must not be counted as non-reliable drops.
    fn try_send_non_reliable_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<bool> {
        let sent = self.try_send_raw_to(bytes, addr)?;
        if !sent && self.statistics_enabled() {
            self.stats
                .non_reliable_dropped_datagrams
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(sent)
    }

    pub fn peer_snapshots(&self) -> Vec<PeerSnapshot> {
        self.peers
            .iter()
            .map(|p| PeerSnapshot {
                id: *p.key(),
                addr: p.addr,
            })
            .collect()
    }

    pub async fn accept(&self, request: &ConnectionRequest) -> Result<PeerId> {
        Ok(self.accept_session(request).await?.peer_id())
    }

    /// Accepts a pending connection and returns the exact session created by this call.
    /// Callers that cross an `await` while handling admission must retain this handle instead
    /// of looking the numeric peer ID up again, since that ID may have been recycled.
    pub async fn accept_session(&self, request: &ConnectionRequest) -> Result<PeerSession> {
        self.accept_session_with_seal(request, false).await
    }

    /// Protocol 56: no unsealed client user data is admitted while the challenge key is installed.
    pub async fn accept_session_awaiting_seal(
        &self,
        request: &ConnectionRequest,
    ) -> Result<PeerSession> {
        self.accept_session_with_seal(request, true).await
    }

    pub fn activate_sealed_inbound(&self, session: &PeerSession, key: &[u8; 32]) -> bool {
        self.is_current_session(session) && session.state.inbound_seal.lock().activate(key)
    }

    /// Gives an in-process test proxy a cipher for inspecting and faulting real
    /// encrypted datagrams without changing the live session's replay window.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn test_inbound_cipher(
        &self,
        remote_addr: SocketAddr,
    ) -> Option<chacha20poly1305::ChaCha20Poly1305> {
        let peer_id = *self.by_addr.get(&remote_addr)?;
        let peer = self.peers.get(&peer_id)?;
        let seal = peer.inbound_seal.lock();
        match &*seal {
            sealed_inbound::InboundSeal::Active { cipher, .. } => Some(cipher.clone()),
            _ => None,
        }
    }

    async fn accept_session_with_seal(
        &self,
        request: &ConnectionRequest,
        sealed: bool,
    ) -> Result<PeerSession> {
        let (id, session) = {
            // Reserve and publish under one lock: concurrent accepts cannot choose the same ID.
            let _allocation = self.peer_allocation.lock();
            self.remove_pending_request(request);
            if self.by_addr.contains_key(&request.remote_addr) {
                return Err(TransportError::StaleAdmission);
            }
            let id = self.allocate_peer_id()?;
            self.timeout_scan_end
                .fetch_max(usize::from(id) + 1, Ordering::Relaxed);
            let state = Arc::new(PeerState {
                id,
                addr: request.remote_addr,
                ordered_admission: OrderedPeerAdmissionCounts::default(),
                connection_number: request.connection_number,
                connect_time: request.connect_time,
                last_seen: parking_lot::Mutex::new(Instant::now()),
                read_gate: SessionReadGate::default(),
                inbound_seal: parking_lot::Mutex::new(if sealed {
                    sealed_inbound::InboundSeal::AwaitingKey
                } else {
                    sealed_inbound::InboundSeal::Plain
                }),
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
                dispatch_wake: Arc::clone(&self.reliable_dispatch_wake),
                confirmed_mtu: AtomicUsize::new(self.initial_mtu),
                mtu_probe: parking_lot::Mutex::new(MtuProbeState::new(Instant::now())),
            });
            self.by_addr.insert(request.remote_addr, id);
            self.peers.insert(id, state.clone());
            (id, PeerSession { peer: id, state })
        };

        let accept = build_connect_accept(request.connection_number, request.connect_time, id);
        if let Err(error) = self
            .send_raw_to(accept.as_slice(), request.remote_addr)
            .await
        {
            // This accept never became visible to its caller, so it owns rollback only while
            // the exact state inserted above is still current. A concurrent remote disconnect
            // or replacement has already claimed its own lifecycle cleanup and owns recycling.
            let rolled_back = {
                let _allocation = self.peer_allocation.lock();
                let current = self.peers.get(&id).map(|peer| peer.clone());
                if current
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &session.state))
                    && session.state.read_gate.close_and_claim_cleanup()
                {
                    self.peers.remove(&id);
                    if self.by_addr.get(&request.remote_addr).map(|peer| *peer) == Some(id) {
                        self.by_addr.remove(&request.remote_addr);
                    }
                    self.retire_peer_id(id);
                    true
                } else {
                    false
                }
            };
            if rolled_back {
                session.state.clear_ordered_reorder();
                session.wait_for_read_leases().await;
                self.recycle_peer_id(id);
            }
            return Err(error);
        }
        Ok(session)
    }

    fn allocate_peer_id(&self) -> Result<PeerId> {
        let mut reusable = self.reusable_peer_ids.lock();
        let retired = self.retired_peer_ids.lock();
        while let Some(id) = reusable.pop_front() {
            if !self.peers.contains_key(&id) && !retired.contains(&id) {
                return Ok(id);
            }
        }
        // Once issued, an ID can only return through the explicit cleanup/recycle path.
        self.allocate_fresh_peer_id(&retired)
    }

    /// Fresh ID allocation runs when the recycle queue is exhausted, including initial
    /// connections. Mark the scan and exhaustion check cold; this annotation alone does not
    /// establish the optimized caller's layout. The caller's reuse and retire locks stay held
    /// for the whole scan, preserving the reuse/retire/allocate order.
    #[cold]
    fn allocate_fresh_peer_id(&self, retired: &HashSet<PeerId>) -> Result<PeerId> {
        let mut allocated = self.allocated_peer_ids.lock();
        for _ in 0..=u16::MAX {
            let id = self.next_peer_id.fetch_add(1, Ordering::SeqCst);
            if !allocated.contains(&id) && !self.peers.contains_key(&id) && !retired.contains(&id) {
                allocated.insert(id);
                return Ok(id);
            }
        }
        Err(TransportError::PeerIdExhausted)
    }

    pub fn is_pending_request(&self, request: &ConnectionRequest) -> bool {
        self.pending_requests
            .lock()
            .get(&request.remote_addr)
            .is_some_and(|pending| {
                pending.connect_time == request.connect_time
                    && pending.connection_number == request.connection_number
                    && pending.expires_at > Instant::now()
            })
    }

    fn remove_pending_request(&self, request: &ConnectionRequest) {
        let mut pending = self.pending_requests.lock();
        if pending.get(&request.remote_addr).is_some_and(|old| {
            old.connect_time == request.connect_time
                && old.connection_number == request.connection_number
        }) {
            pending.remove(&request.remote_addr);
        }
    }

    pub async fn reject(&self, request: &ConnectionRequest, reason: &str) -> Result<()> {
        let mut payload = NetWriter::new();
        payload.put_string(reason)?;
        self.reject_payload(request, payload.as_slice()).await
    }

    pub async fn reject_payload(&self, request: &ConnectionRequest, payload: &[u8]) -> Result<()> {
        self.remove_pending_request(request);
        let mut writer = NetWriter::with_capacity(payload.len() + 9);
        writer.put_u8(PacketProperty::Disconnect as u8 | (request.connection_number << 5));
        writer.put_i64(request.connect_time);
        writer.put_bytes(payload);
        self.send_raw_to(writer.as_slice(), request.remote_addr)
            .await?;
        Ok(())
    }

    pub fn recycle_peer_id(&self, peer: PeerId) {
        if self.peers.contains_key(&peer) {
            return;
        }
        if !self.retired_peer_ids.lock().remove(&peer) {
            return;
        }
        let mut reusable = self.reusable_peer_ids.lock();
        if !reusable.iter().any(|id| *id == peer) {
            reusable.push_back(peer);
        }
    }

    fn validate_fixed_mtu(&self, delivery: DeliveryMethod, payload_len: usize) -> Result<()> {
        let header = match delivery {
            DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered => {
                let fixed_limit = self
                    .initial_mtu
                    .saturating_sub(LITENETLIB_FRAGMENTED_HEADER_SIZE)
                    .saturating_mul(MAX_INCOMING_FRAGMENT_PARTS);
                let max_payload = if self.fixed_mtu {
                    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES.min(fixed_limit)
                } else {
                    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES
                };
                if payload_len > max_payload {
                    return Err(TransportError::PacketTooLarge);
                }
                return Ok(());
            }
            DeliveryMethod::Unreliable => 2,
            DeliveryMethod::Sequenced | DeliveryMethod::ReliableSequenced => {
                LITENETLIB_CHANNELED_HEADER_SIZE
            }
        };
        if !self.fixed_mtu {
            return Ok(());
        }
        if payload_len > self.initial_mtu - header {
            return Err(TransportError::PacketTooLarge);
        }
        Ok(())
    }

    pub async fn send(
        &self,
        peer: PeerId,
        channel: u8,
        delivery: DeliveryMethod,
        payload: &[u8],
    ) -> Result<()> {
        let Some(state) = self.peers.get(&peer).map(|p| p.clone()) else {
            return Ok(());
        };
        self.validate_fixed_mtu(delivery, payload.len())?;
        if is_reliable_delivery(delivery) {
            return enqueue_reliable_payload(&state, channel, delivery, payload)
                .then_some(())
                .ok_or(TransportError::ReliableQueueFull);
        }
        let built = build_outbound_packet(&state, channel, delivery, payload);
        debug_assert!(built.reliable_key.is_none());
        self.send_raw_to(&built.bytes, state.addr).await?;
        Ok(())
    }

    /// Send only to this captured connection incarnation. The lease makes a disconnect wait
    /// for an in-progress direct send, and the captured Arc prevents a recycled peer ID from
    /// redirecting the packet to a replacement session.
    pub async fn send_session(
        &self,
        session: &PeerSession,
        channel: u8,
        delivery: DeliveryMethod,
        payload: &[u8],
    ) -> Result<()> {
        let Some(_lease) = session.try_read_lease() else {
            return Ok(());
        };
        if !self.is_current_session(session) {
            return Ok(());
        }
        let state = &session.state;
        self.validate_fixed_mtu(delivery, payload.len())?;
        if is_reliable_delivery(delivery) {
            return enqueue_reliable_payload(state, channel, delivery, payload)
                .then_some(())
                .ok_or(TransportError::ReliableQueueFull);
        }
        let built = build_outbound_packet(state, channel, delivery, payload);
        debug_assert!(built.reliable_key.is_none());
        self.send_raw_to(&built.bytes, state.addr).await?;
        Ok(())
    }

    pub async fn send_many(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, Vec<u8>)],
    ) -> Result<()> {
        self.send_many_ref(peer, packets).await
    }

    pub async fn send_many_bytes(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, Bytes)],
    ) -> Result<()> {
        self.send_many_ref(peer, packets).await
    }

    pub fn try_send_many_bytes(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, Bytes)],
    ) -> Result<usize> {
        if packets.is_empty() {
            return Ok(0);
        }
        let Some(state) = self.peers.get(&peer).map(|p| p.clone()) else {
            return Ok(0);
        };

        for (_, delivery, payload) in packets {
            self.validate_fixed_mtu(*delivery, payload.len())?;
        }
        let reliable_batch = packets
            .iter()
            .filter(|(_, delivery, _)| is_reliable_delivery(*delivery))
            .map(|(channel, delivery, payload)| (*channel, *delivery, payload.as_ref()))
            .collect::<Vec<_>>();
        if !enqueue_reliable_batch(&state, &reliable_batch) {
            return Err(TransportError::ReliableQueueFull);
        }

        let mut outbound = Vec::with_capacity(packets.len());
        for (channel, delivery, payload) in packets {
            if is_reliable_delivery(*delivery) {
                continue;
            }
            let built = build_outbound_packet(&state, *channel, *delivery, payload.as_ref());
            debug_assert!(built.reliable_key.is_none());
            outbound.push(built.bytes);
        }

        let mut sent = 0usize;
        for packet in build_send_datagrams(
            state.connection_number,
            state.confirmed_mtu.load(Ordering::Relaxed),
            self.compact_merge_send(),
            outbound,
        ) {
            if self.try_send_non_reliable_raw_to(&packet, state.addr)? {
                sent += 1;
            }
        }
        Ok(sent)
    }

    pub fn try_send_many_unreliable_bytes(
        &self,
        peer: PeerId,
        packets: &[(u8, Bytes)],
    ) -> Result<usize> {
        self.try_send_many_unreliable_packets(peer, packets)
    }

    pub fn try_send_many_unreliable_packets<T: UnreliablePacket>(
        &self,
        peer: PeerId,
        packets: &[T],
    ) -> Result<usize> {
        if packets.is_empty() {
            return Ok(0);
        }
        let Some(state) = self.peers.get(&peer).map(|p| p.clone()) else {
            return Ok(0);
        };

        self.try_send_session_many_unreliable_packets(&PeerSession { peer, state }, packets)
    }

    pub fn try_send_session_many_unreliable_packets<T: UnreliablePacket>(
        &self,
        session: &PeerSession,
        packets: &[T],
    ) -> Result<usize> {
        if packets.is_empty() || !self.is_current_session(session) {
            return Ok(0);
        }
        let state = &session.state;
        let all_fit = self.fixed_mtu
            && packets.iter().all(|packet| {
                self.validate_fixed_mtu(DeliveryMethod::Unreliable, packet.payload().len())
                    .is_ok()
            });
        let filtered = (self.fixed_mtu && !all_fit).then(|| {
            packets
                .iter()
                .filter(|packet| {
                    self.validate_fixed_mtu(DeliveryMethod::Unreliable, packet.payload().len())
                        .is_ok()
                })
                .collect::<Vec<_>>()
        });
        let packet_count = filtered.as_ref().map_or(packets.len(), Vec::len);
        if packet_count == 0 {
            return Ok(0);
        }
        if !self.compact_merge_send() {
            return match filtered.as_ref() {
                Some(valid) => self.try_send_many_unreliable_merged_packets(state, valid),
                None => self.try_send_many_unreliable_merged_packets(state, packets),
            };
        }
        let mtu = state.confirmed_mtu.load(Ordering::Relaxed);
        // Once the payloads alone fill an MTU, compact framing must emit
        // multiple datagrams. Even two segments can share a Linux sendmsg.
        let gso_packets = if packet_count >= 16 {
            let total_bytes: usize = match filtered.as_ref() {
                Some(valid) => valid.iter().map(|p| p.payload().len()).sum(),
                None => packets.iter().map(|p| p.payload().len()).sum(),
            };
            if total_bytes >= mtu {
                packet_count
            } else {
                0
            }
        } else {
            0
        };
        let mut batch = datagram_batch::DatagramBatch::new(self, state.addr, gso_packets);
        match filtered.as_ref() {
            Some(valid) => Self::emit_compact(state, valid, |packet| batch.push(packet))?,
            None => Self::emit_compact(state, packets, |packet| batch.push(packet))?,
        }
        batch.finish()
    }

    fn emit_compact<T: UnreliablePacket>(
        state: &PeerState,
        packets: &[T],
        mut emit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if packets.len() == 1 {
            return with_unreliable_send_scratch(|_, single| {
                write_bare_unreliable_packet(single, state.connection_number, &packets[0]);
                emit(single)
            });
        }

        let mtu = state.confirmed_mtu.load(Ordering::Relaxed);
        with_unreliable_send_scratch(|current, single| {
            current.clear();
            if current.capacity() < mtu {
                current.reserve(mtu - current.len());
            }
            current.push(PacketProperty::CompactMerged as u8 | (state.connection_number << 5));
            let mut current_count = 0usize;

            for packet in packets {
                let payload = packet.payload();
                let channel = packet.channel();
                // The compact tag carries a 6-bit channel. Anything outside that range
                // (never expected: TOTAL_CHANNELS is 64) or beyond a u16 length travels
                // as a bare Unreliable packet, exactly like an oversized payload.
                let compact_eligible =
                    channel & !COMPACT_CHANNEL_MASK == 0 && payload.len() <= u16::MAX as usize;
                if !compact_eligible {
                    Self::flush_compact_current(state, current, current_count, &mut emit)?;
                    current_count = 0;
                    write_bare_unreliable_packet(single, state.connection_number, packet);
                    emit(single)?;
                    continue;
                }

                let framed_len = compact_entry_header_len(payload.len()) + payload.len();
                if current_count > 0 && current.len() + framed_len > mtu {
                    Self::flush_compact_current(state, current, current_count, &mut emit)?;
                    current_count = 0;
                }

                if framed_len + 1 > mtu {
                    write_bare_unreliable_packet(single, state.connection_number, packet);
                    emit(single)?;
                    continue;
                }

                push_compact_entry_header(current, channel, payload.len());
                extend_payload_with_patch(current, payload, packet.interval_patch());
                current_count += 1;
            }

            Self::flush_compact_current(state, current, current_count, &mut emit)
        })
    }

    /// Classic LiteNetLib Merged variant of the unreliable fast path, used
    /// when the CompactMerged send toggle is off. Identical batching/MTU
    /// behavior with u16-length + full-header framing.
    fn try_send_many_unreliable_merged_packets<T: UnreliablePacket>(
        &self,
        state: &PeerState,
        packets: &[T],
    ) -> Result<usize> {
        let mut sent = 0usize;
        let mtu = state.confirmed_mtu.load(Ordering::Relaxed);
        with_unreliable_send_scratch(|current, single| {
            current.clear();
            if current.capacity() < mtu {
                current.reserve(mtu - current.len());
            }
            current.push(PacketProperty::Merged as u8 | (state.connection_number << 5));
            let mut current_count = 0usize;

            for packet in packets {
                let payload = packet.payload();
                let packet_len = payload.len() + 2;
                let framed_len = packet_len + 2;
                if current_count > 0 && current.len() + framed_len > mtu {
                    if self.try_send_non_reliable_raw_to(current, state.addr)? {
                        sent += 1;
                    }
                    current.clear();
                    current.push(PacketProperty::Merged as u8 | (state.connection_number << 5));
                    current_count = 0;
                }

                if framed_len + 1 > mtu {
                    write_bare_unreliable_packet(single, state.connection_number, packet);
                    if self.try_send_non_reliable_raw_to(single, state.addr)? {
                        sent += 1;
                    }
                    continue;
                }

                current.extend_from_slice(&(packet_len as u16).to_le_bytes());
                current.push(PacketProperty::Unreliable as u8 | (state.connection_number << 5));
                current.push(packet.channel());
                extend_payload_with_patch(current, payload, packet.interval_patch());
                current_count += 1;
            }

            if current_count > 0 && self.try_send_non_reliable_raw_to(current, state.addr)? {
                sent += 1;
            }
            Ok(sent)
        })
    }

    /// Send the accumulated compact datagram and reset the accumulator.
    /// A lone entry is rewritten to a bare `Unreliable` packet — mirroring
    /// `build_compact_merged_datagrams` and BasisVR `SendMerged` — since a
    /// single-entry wrapper costs framing bytes and a parse step while
    /// saving nothing. Both forms borrow the accumulator for the synchronous send.
    fn flush_compact_current(
        state: &PeerState,
        current: &mut Vec<u8>,
        current_count: usize,
        emit: &mut impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if current_count == 0 {
            return Ok(());
        }
        let packet = if current_count == 1 {
            // The ordinary two-byte header fits in the framing bytes immediately
            // before the payload, for either length encoding.
            let tag = current[1];
            let start = if tag & COMPACT_LONG_LENGTH_FLAG == 0 {
                1
            } else {
                2
            };
            current[start] = PacketProperty::Unreliable as u8 | (state.connection_number << 5);
            current[start + 1] = tag & COMPACT_CHANNEL_MASK;
            &current[start..]
        } else {
            &current[..]
        };
        emit(packet)?;
        current.clear();
        current.push(PacketProperty::CompactMerged as u8 | (state.connection_number << 5));
        Ok(())
    }

    pub async fn send_many_slices(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, &[u8])],
    ) -> Result<()> {
        self.send_many_ref(peer, packets).await
    }

    async fn send_many_ref<P: AsRef<[u8]>>(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, P)],
    ) -> Result<()> {
        if packets.is_empty() {
            return Ok(());
        }
        let Some(state) = self.peers.get(&peer).map(|p| p.clone()) else {
            return Ok(());
        };

        for (_, delivery, payload) in packets {
            self.validate_fixed_mtu(*delivery, payload.as_ref().len())?;
        }
        let reliable_batch = packets
            .iter()
            .filter(|(_, delivery, _)| is_reliable_delivery(*delivery))
            .map(|(channel, delivery, payload)| (*channel, *delivery, payload.as_ref()))
            .collect::<Vec<_>>();
        if !enqueue_reliable_batch(&state, &reliable_batch) {
            return Err(TransportError::ReliableQueueFull);
        }

        let mut outbound = Vec::with_capacity(packets.len());
        for (channel, delivery, payload) in packets {
            if is_reliable_delivery(*delivery) {
                continue;
            }
            let built = build_outbound_packet(&state, *channel, *delivery, payload.as_ref());
            debug_assert!(built.reliable_key.is_none());
            outbound.push(built.bytes);
        }

        for packet in build_send_datagrams(
            state.connection_number,
            state.confirmed_mtu.load(Ordering::Relaxed),
            self.compact_merge_send(),
            outbound,
        ) {
            self.send_raw_to(&packet, state.addr).await?;
        }
        Ok(())
    }

    /// Remove exactly the captured connection incarnation. Admission closes before the
    /// transport entry is removed; the caller owns deferred keyed cleanup when this returns
    /// `true`, and must wait for that session's read leases before recycling its peer ID.
    pub async fn disconnect_session(&self, session: &PeerSession, reason: &str) -> Result<bool> {
        let mut payload = NetWriter::new();
        payload.put_string(reason)?;
        let state = {
            let _allocation = self.peer_allocation.lock();
            let Some(state) = self.peers.get(&session.peer).map(|current| current.clone()) else {
                return Ok(false);
            };
            if !Arc::ptr_eq(&state, &session.state) || !state.read_gate.close_and_claim_cleanup() {
                return Ok(false);
            }
            self.peers.remove(&session.peer);
            self.by_addr.remove(&state.addr);
            self.retire_peer_id(session.peer);
            state
        };
        state.clear_ordered_reorder();
        let mut writer = NetWriter::with_capacity(payload.len() + 9);
        writer.put_u8(PacketProperty::Disconnect as u8 | (state.connection_number << 5));
        writer.put_i64(state.connect_time);
        writer.put_bytes(payload.as_slice());
        if let Err(err) = self.send_raw_to(writer.as_slice(), state.addr).await {
            // Removal and cleanup ownership have already committed; a failed courtesy packet
            // must not strand a closed session in the transport map or suppress app cleanup.
            warn!(
                peer = session.peer,
                "failed to send disconnect packet: {err}"
            );
        }
        Ok(true)
    }

    /// Retire a peer whose receive state rejected a fragment. Packet processing may still
    /// hold a read lease, so this publishes lifecycle cleanup without claiming it or waiting
    /// for readers; the event consumer owns the eventual claim and ID recycling.
    async fn reject_fragment_session(
        &self,
        tx: &mpsc::Sender<ServerEvent>,
        session: &PeerSession,
    ) -> Result<bool> {
        const REASON: &str = "invalid reliable fragment sequence";
        let mut payload = NetWriter::new();
        payload.put_string(REASON)?;
        let lifecycle_senders = self.lifecycle_senders();
        let disconnect_tx = lifecycle_senders
            .as_ref()
            .map_or(tx, |senders| &senders.disconnects);
        // Rejected reliable fragments remain uncommitted/unACKed. Retry on the
        // next retransmit/drain pass instead of parking a UDP worker or dispatcher.
        let Some(permit) = try_reserve_lifecycle_event(disconnect_tx)? else {
            return Ok(false);
        };
        let state = {
            let _allocation = self.peer_allocation.lock();
            let Some(state) = self.peers.get(&session.peer).map(|current| current.clone()) else {
                return Ok(false);
            };
            if !Arc::ptr_eq(&state, &session.state)
                || self.by_addr.get(&state.addr).map(|id| *id) != Some(session.peer)
                || state.read_gate.is_closed()
            {
                return Ok(false);
            }
            state.read_gate.close_admission();
            self.peers.remove(&session.peer);
            self.by_addr.remove(&state.addr);
            self.retire_peer_id(session.peer);
            state
        };
        state.clear_ordered_reorder();
        permit.send(ServerEvent::PeerDisconnected {
            peer: session.peer,
            session: session.clone(),
            reason: DisconnectReason::Rejected(REASON.to_owned()),
        });
        let mut writer = NetWriter::with_capacity(payload.len() + 9);
        writer.put_u8(PacketProperty::Disconnect as u8 | (state.connection_number << 5));
        writer.put_i64(state.connect_time);
        writer.put_bytes(payload.as_slice());
        if let Err(err) = self.send_control_reply(writer.as_slice(), state.addr).await {
            warn!(
                peer = session.peer,
                "failed to send disconnect packet: {err}"
            );
        }
        Ok(true)
    }

    pub async fn disconnect(&self, peer: PeerId, reason: &str) -> Result<()> {
        if let Some(session) = self.peer_session(peer) {
            let _ = self.disconnect_session(&session, reason).await?;
        }
        Ok(())
    }

    fn retire_peer_id(&self, peer: PeerId) {
        self.retired_peer_ids.lock().insert(peer);
    }

    pub async fn send_server_info(
        &self,
        remote_addr: SocketAddr,
        response: &ServerInfoResponse,
    ) -> Result<()> {
        let payload = response.serialize()?;
        let mut packet = Vec::with_capacity(payload.len() + 1);
        packet.push(PacketProperty::UnconnectedMessage as u8);
        packet.extend_from_slice(&payload);
        self.send_raw_to(&packet, remote_addr).await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_nat_introduce(
        &self,
        host_internal: SocketAddr,
        host_external: SocketAddr,
        host_prediction_count: u8,
        client_internal: SocketAddr,
        client_external: SocketAddr,
        client_prediction_count: u8,
        token: &str,
    ) -> Result<()> {
        let to_client = build_nat_introduce_response(
            host_internal,
            host_external,
            token,
            host_prediction_count,
        );
        let to_host = build_nat_introduce_response(
            client_internal,
            client_external,
            token,
            client_prediction_count,
        );
        // Both endpoints need the introduction even if one send blocks or fails.
        let (client, host) = tokio::join!(
            self.send_raw_to(&to_client, client_external),
            self.send_raw_to(&to_host, host_external),
        );
        client.and(host)
    }

    pub fn peer_addr(&self, peer: PeerId) -> Option<SocketAddr> {
        self.peers.get(&peer).map(|state| state.addr)
    }
}

fn build_queued_reliable_packet(
    state: &PeerState,
    channel_id: u8,
    outgoing: OutgoingReliable,
) -> BuiltPacket {
    let sequence = if channel_id % 4 == DeliveryMethod::ReliableSequenced as u8 {
        next_sequenced_channel_sequence(&state.next_reliable_sequence, channel_id)
    } else {
        next_channel_sequence(&state.next_reliable_sequence, channel_id)
    };
    let header_size = if outgoing.fragment.is_some() {
        LITENETLIB_FRAGMENTED_HEADER_SIZE
    } else {
        LITENETLIB_CHANNELED_HEADER_SIZE
    };
    let mut writer = NetWriter::with_capacity(outgoing.payload.len() + header_size);
    let mut header = PacketProperty::Channeled as u8 | (state.connection_number << 5);
    if outgoing.fragment.is_some() {
        header |= 0x80;
    }
    writer.put_u8(header);
    writer.put_u16(sequence);
    writer.put_u8(channel_id);
    if let Some(fragment) = outgoing.fragment {
        writer.put_u16(fragment.id);
        writer.put_u16(fragment.part);
        writer.put_u16(fragment.total);
    }
    writer.put_bytes(&outgoing.payload);
    BuiltPacket {
        bytes: writer.into_vec(),
        completion_generation: outgoing.completion_generation,
        sequence,
        reliable_key: Some((channel_id, sequence)),
    }
}

fn build_merged_datagrams(
    connection_number: u8,
    mtu: usize,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    if packets.len() <= 1 {
        return packets;
    }

    let mut datagrams = Vec::new();
    let mut current = Vec::with_capacity(mtu);
    let mut current_count = 0usize;
    current.push(PacketProperty::Merged as u8 | (connection_number << 5));

    for packet in packets {
        let framed_len = 2 + packet.len();
        if current_count > 0 && current.len() + framed_len > mtu {
            if current_count == 1 {
                datagrams.push(unpack_single_merged_packet(&current));
            } else {
                datagrams.push(current);
            }
            current = Vec::with_capacity(mtu);
            current.push(PacketProperty::Merged as u8 | (connection_number << 5));
            current_count = 0;
        }

        if framed_len + 1 > mtu {
            if current_count > 0 {
                if current_count == 1 {
                    datagrams.push(unpack_single_merged_packet(&current));
                } else {
                    datagrams.push(current);
                }
                current = Vec::with_capacity(mtu);
                current.push(PacketProperty::Merged as u8 | (connection_number << 5));
                current_count = 0;
            }
            datagrams.push(packet);
            continue;
        }

        current.extend_from_slice(&(packet.len() as u16).to_le_bytes());
        current.extend_from_slice(&packet);
        current_count += 1;
    }

    if current_count == 1 {
        datagrams.push(unpack_single_merged_packet(&current));
    } else if current_count > 1 {
        datagrams.push(current);
    }
    datagrams
}

fn unpack_single_merged_packet(merged: &[u8]) -> Vec<u8> {
    if merged.len() < 3 {
        return merged.to_vec();
    }
    let size = u16::from_le_bytes([merged[1], merged[2]]) as usize;
    if merged.len() < 3 + size {
        return merged.to_vec();
    }
    merged[3..3 + size].to_vec()
}

/// Compact-merge framing flags. The tag byte carries LONG_LENGTH (u16 length
/// follows) or a single u8 length, RAW_PACKET (the entry is a complete
/// LiteNetLib packet replayed verbatim) or an Unreliable payload whose 2-byte
/// header is stripped, plus a 6-bit channel for non-raw entries.
const COMPACT_LONG_LENGTH_FLAG: u8 = 0x80;
const COMPACT_RAW_PACKET_FLAG: u8 = 0x40;
const COMPACT_CHANNEL_MASK: u8 = 0x3f;

/// Header bytes (tag + length) for one compact Unreliable entry.
fn compact_entry_header_len(payload_len: usize) -> usize {
    if payload_len <= u8::MAX as usize {
        2
    } else {
        3
    }
}

fn push_compact_entry_header(output: &mut Vec<u8>, channel: u8, payload_len: usize) {
    if payload_len <= u8::MAX as usize {
        output.push(channel & COMPACT_CHANNEL_MASK);
        output.push(payload_len as u8);
    } else {
        output.push(channel & COMPACT_CHANNEL_MASK | COMPACT_LONG_LENGTH_FLAG);
        output.extend_from_slice(&(payload_len as u16).to_le_bytes());
    }
}

/// Classify a fully built outbound packet for compact sending.
/// Unreliable packets with a 6-bit channel shed their 2-byte header and
/// become compact entries. Channeled/Ack packets ride as raw entries: the
/// complete packet bytes travel verbatim, exactly as BasisVR v54+
/// `SendUserData` emits them. Anything else keeps the Merged path via
/// `build_send_datagrams`.
fn compact_unreliable_entry(packet: &[u8]) -> Option<(u8, &[u8])> {
    if packet.len() < 2 {
        return None;
    }
    if PacketProperty::from_byte(packet[0]) != Some(PacketProperty::Unreliable) {
        return None;
    }
    let channel = packet[1];
    if channel & !COMPACT_CHANNEL_MASK != 0 {
        return None;
    }
    Some((channel, &packet[2..]))
}

/// Classify a fully built Channeled/Ack packet as a raw compact entry.
/// Both decoders require raw payloads to be at least 4 bytes (the LiteNetLib
/// channeled header) with a long-form length if and only if the packet
/// exceeds 255 bytes.
fn compact_raw_entry(packet: &[u8]) -> Option<&[u8]> {
    if packet.len() < LITENETLIB_CHANNELED_HEADER_SIZE || packet.len() > u16::MAX as usize {
        return None;
    }
    match PacketProperty::from_byte(packet[0]) {
        Some(PacketProperty::Channeled) | Some(PacketProperty::Ack) => Some(packet),
        _ => None,
    }
}

fn push_compact_raw_entry(output: &mut Vec<u8>, packet: &[u8]) {
    if packet.len() <= u8::MAX as usize {
        output.push(COMPACT_RAW_PACKET_FLAG);
        output.push(packet.len() as u8);
    } else {
        output.push(COMPACT_RAW_PACKET_FLAG | COMPACT_LONG_LENGTH_FLAG);
        output.extend_from_slice(&(packet.len() as u16).to_le_bytes());
    }
    output.extend_from_slice(packet);
}

/// Pack pre-built packets into CompactMerged datagrams capped at `mtu` bytes.
/// Unreliable packets become compact entries and Channeled/Ack packets ride
/// as raw entries; callers must have verified every packet with
/// `compact_unreliable_entry`/`compact_raw_entry`. A single-packet batch is
/// returned unwrapped, and a packet that cannot share a datagram travels as
/// its original bytes.
fn build_compact_merged_datagrams(
    connection_number: u8,
    mtu: usize,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    if packets.len() <= 1 {
        return packets;
    }

    let mut datagrams = Vec::new();
    let mut current = Vec::with_capacity(mtu);
    let mut current_count = 0usize;
    current.push(PacketProperty::CompactMerged as u8 | (connection_number << 5));

    // Sealed datagrams keep their buffer; the fresh accumulator reserves a
    // full MTU up front so multi-datagram batches do not regrow it entry by
    // entry after every seal.
    let seal_compact =
        |current: &mut Vec<u8>, current_count: &mut usize, datagrams: &mut Vec<Vec<u8>>| {
            if *current_count == 1 {
                datagrams.push(unpack_single_compact_packet(current));
            } else if *current_count > 1 {
                datagrams.push(std::mem::replace(current, Vec::with_capacity(mtu)));
            }
            current.clear();
            current.push(PacketProperty::CompactMerged as u8 | (connection_number << 5));
            *current_count = 0;
        };
    for packet in packets {
        // Framed entry: compact Unreliable form or verbatim raw form.
        enum CompactFrame<'a> {
            Unreliable { channel: u8, payload: &'a [u8] },
            Raw(&'a [u8]),
        }
        let frame = compact_unreliable_entry(&packet)
            .map(|(channel, payload)| CompactFrame::Unreliable { channel, payload })
            .or_else(|| compact_raw_entry(&packet).map(CompactFrame::Raw));
        let Some(frame) = frame else {
            // Not compact-eligible: seal the in-progress compact datagram (if
            // any) and pass the packet through untouched. Whole-batch callers
            // via `build_send_datagrams` never hit this; it keeps direct calls
            // correct.
            if current_count > 0 {
                seal_compact(&mut current, &mut current_count, &mut datagrams);
            }
            datagrams.push(packet);
            continue;
        };
        let framed_len = match frame {
            CompactFrame::Unreliable { payload, .. } => {
                compact_entry_header_len(payload.len()) + payload.len()
            }
            CompactFrame::Raw(raw) => compact_entry_header_len(raw.len()) + raw.len(),
        };
        if current_count > 0 && current.len() + framed_len > mtu {
            seal_compact(&mut current, &mut current_count, &mut datagrams);
        }

        if framed_len + 1 > mtu {
            if current_count > 0 {
                seal_compact(&mut current, &mut current_count, &mut datagrams);
            }
            datagrams.push(packet);
            continue;
        }

        match frame {
            CompactFrame::Unreliable { channel, payload } => {
                push_compact_entry_header(&mut current, channel, payload.len());
                current.extend_from_slice(payload);
            }
            CompactFrame::Raw(raw) => push_compact_raw_entry(&mut current, raw),
        }
        current_count += 1;
    }

    if current_count == 1 {
        datagrams.push(unpack_single_compact_packet(&current));
    } else if current_count > 1 {
        datagrams.push(current);
    }
    datagrams
}

/// Inverse of the single-entry case above: recover the original packet bytes
/// from a one-entry CompactMerged datagram, mirroring
/// `unpack_single_merged_packet`.
fn unpack_single_compact_packet(compact: &[u8]) -> Vec<u8> {
    compact_single_entry(compact).unwrap_or_else(|| compact.to_vec())
}

/// Decode the sole entry of a one-entry CompactMerged datagram back into the
/// original packet bytes: the verbatim packet for raw Channeled/Ack entries,
/// or the rebuilt Unreliable packet (header + channel + payload) for compact
/// entries.
fn compact_single_entry(compact: &[u8]) -> Option<Vec<u8>> {
    if compact.is_empty() {
        return None;
    }
    if PacketProperty::from_byte(compact[0]) != Some(PacketProperty::CompactMerged) {
        return None;
    }
    let mut position = 1usize;
    if compact.len() - position < 2 {
        return None;
    }
    let tag = compact[position];
    position += 1;
    let is_raw = tag & COMPACT_RAW_PACKET_FLAG != 0;
    if is_raw && tag & COMPACT_CHANNEL_MASK != 0 {
        return None;
    }
    let channel = tag & COMPACT_CHANNEL_MASK;
    let payload_len = if tag & COMPACT_LONG_LENGTH_FLAG != 0 {
        if compact.len() - position < 2 {
            return None;
        }
        let len = u16::from_le_bytes([compact[position], compact[position + 1]]) as usize;
        position += 2;
        if len <= u8::MAX as usize {
            return None;
        }
        len
    } else {
        let len = compact[position] as usize;
        position += 1;
        len
    };
    if position + payload_len != compact.len() {
        return None;
    }
    if is_raw {
        let raw = &compact[position..position + payload_len];
        if raw.len() < LITENETLIB_CHANNELED_HEADER_SIZE
            || !matches!(
                PacketProperty::from_byte(raw[0]),
                Some(PacketProperty::Channeled) | Some(PacketProperty::Ack)
            )
        {
            return None;
        }
        return Some(raw.to_vec());
    }
    let connection_number = (compact[0] & 0x60) >> 5;
    let mut packet = Vec::with_capacity(payload_len + 2);
    packet.push(PacketProperty::Unreliable as u8 | (connection_number << 5));
    packet.push(channel);
    packet.extend_from_slice(&compact[position..position + payload_len]);
    Some(packet)
}

/// Send-path datagram packer: CompactMerged when the send toggle is on and
/// every packet is either a compact-eligible Unreliable packet or a
/// raw-eligible Channeled/Ack packet (Unreliable entries still save bytes
/// alongside raw ones), classic Merged otherwise. Single-packet batches pass
/// through unwrapped either way.
fn build_send_datagrams(
    connection_number: u8,
    mtu: usize,
    compact_send: bool,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    if packets.len() <= 1 {
        return packets;
    }
    let all_compact = compact_send
        && packets.iter().all(|packet| {
            compact_unreliable_entry(packet).is_some() || compact_raw_entry(packet).is_some()
        });
    if all_compact {
        build_compact_merged_datagrams(connection_number, mtu, packets)
    } else {
        build_merged_datagrams(connection_number, mtu, packets)
    }
}

fn send_raw_dontwait(
    socket: &std::net::UdpSocket,
    bytes: &[u8],
    addr: SocketAddr,
) -> std::io::Result<usize> {
    #[cfg(target_os = "linux")]
    {
        use rustix::net::{addr::SocketAddrArg, sendto, SendFlags};
        sendto(socket, bytes, SendFlags::DONTWAIT, &addr.as_any()).map_err(std::io::Error::from)
    }
    #[cfg(not(target_os = "linux"))]
    {
        socket.send_to(bytes, addr)
    }
}

fn bind_std_udp_socket(
    addr: SocketAddr,
    nonblocking: bool,
) -> std::io::Result<std::net::UdpSocket> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if matches!(addr, SocketAddr::V6(_)) {
        let _ = socket.set_only_v6(false);
    }
    let _ = socket.set_recv_buffer_size(SOCKET_BUFFER_SIZE);
    let _ = socket.set_send_buffer_size(SOCKET_BUFFER_SIZE);
    let _ = socket.set_ttl(SOCKET_TTL);
    socket.set_nonblocking(nonblocking)?;
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

fn udp_receive_worker_count() -> usize {
    if let Ok(value) = std::env::var("BASIS_UDP_RECEIVE_WORKERS") {
        if let Ok(parsed) = value.parse::<usize>() {
            return parsed.clamp(1, 64);
        }
    }
    // One receive task drains ready datagrams in batches from the single bound
    // UDP socket, avoiding multi-worker Tokio epoll wakeup storms on the same fd.
    1
}

// Runtime teardown cancels this task and drops the sender. Register the
// notification before spawning so even shutdown before the first poll is seen.
#[cfg(target_os = "linux")]
fn spawn_receiver_sentinel(shutdown: Arc<Notify>, mut drop_tx: tokio::sync::oneshot::Sender<()>) {
    let stopping = shutdown.notified_owned();
    tokio::spawn(async move {
        tokio::select! {
            _ = stopping => {}
            _ = drop_tx.closed() => {}
        }
    });
}

#[cfg(target_os = "linux")]
fn blocking_read_thread(
    handle: TransportHandle,
    tx: mpsc::Sender<ServerEvent>,
    raw_socket: Arc<std::net::UdpSocket>,
    rt_handle: tokio::runtime::Handle,
    mut drop_rx: tokio::sync::oneshot::Receiver<()>,
) {
    let mut buf = vec![0u8; 64 * 1024];
    while !handle.shutdown.load(Ordering::Relaxed) {
        let received = raw_socket.recv_from(&mut buf);
        // A busy socket may never time out. Check for runtime teardown before
        // dispatching a packet that arrived while the thread was blocked.
        if !matches!(
            drop_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ) {
            break;
        }
        match received {
            Ok((len, remote_addr)) => {
                if handle.statistics_enabled() {
                    handle
                        .stats
                        .raw_packets_received
                        .fetch_add(1, Ordering::Relaxed);
                    handle
                        .stats
                        .raw_bytes_received
                        .fetch_add(len as u64, Ordering::Relaxed);
                }
                let bytes = &mut buf[..len];
                let result = match try_dispatch_sync_datagram(&handle, &tx, remote_addr, bytes) {
                    Ok(false) => rt_handle.block_on(dispatch_async_datagram(
                        &handle,
                        &tx,
                        remote_addr,
                        bytes,
                    )),
                    Ok(true) => Ok(()),
                    Err(err) => Err(err),
                };
                if let Err(err) = result {
                    warn!("transport packet processing failed: {err}");
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) => {}
            Err(err) => {
                cold_recv_error(&tx, err);
            }
        }
    }
}

/// Handle the common datagrams without entering Tokio on the blocking receiver.
/// False means the buffer is untouched and needs asynchronous dispatch.
#[inline]
fn try_dispatch_sync_datagram(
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
    let Some(opened) = peer.inbound_seal.lock().open_in_place(bytes) else {
        return Ok(true);
    };
    if property == PacketProperty::Pong {
        receive_pong(&peer, opened);
    } else if let Some(frame) = parse_message_packet(property, opened) {
        *peer.last_seen.lock() = Instant::now();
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
    matches_connection(handle, &peer, connection_number).then_some(peer)
}

#[inline]
fn receive_pong(peer: &PeerState, bytes: &[u8]) {
    if is_valid_pong(bytes) {
        *peer.last_seen.lock() = Instant::now();
    }
}

async fn read_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let Some(socket) = handle.socket.as_ref() else {
        return;
    };
    const MAX_RECV_BURST: usize = 32;
    let mut buf = vec![0u8; 64 * 1024];
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        let ready = tokio::select! {
            _ = &mut stopping => break,
            ready = socket.readable() => ready,
        };
        if let Err(err) = ready {
            cold_recv_error(&tx, err);
            continue;
        }
        for _ in 0..MAX_RECV_BURST {
            if handle.shutdown.load(Ordering::Relaxed) {
                break;
            }
            match socket.try_recv_from(&mut buf) {
                Ok((len, remote_addr)) => {
                    if handle.statistics_enabled() {
                        handle
                            .stats
                            .raw_packets_received
                            .fetch_add(1, Ordering::Relaxed);
                        handle
                            .stats
                            .raw_bytes_received
                            .fetch_add(len as u64, Ordering::Relaxed);
                    }
                    if let Err(err) =
                        process_packet_in_place(&handle, &tx, remote_addr, &mut buf[..len]).await
                    {
                        warn!("transport packet processing failed: {err}");
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(err) => {
                    cold_recv_error(&tx, err);
                    break;
                }
            }
        }
    }
}

/// Socket receive errors are rare next to per-datagram work; ICMP-driven ConnectionReset
/// storms still skip the network-error event, matching the historical loop behavior.
#[cold]
fn cold_recv_error(tx: &mpsc::Sender<ServerEvent>, err: std::io::Error) {
    if err.kind() == std::io::ErrorKind::ConnectionReset {
        return;
    }
    // A diagnostic must never pin every UDP receive worker behind the
    // application event channel. Network errors are best-effort events.
    let _ = tx.try_send(ServerEvent::NetworkError(err.to_string()));
}

#[cfg(test)]
async fn process_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
) -> Result<()> {
    let mut owned = bytes.to_vec();
    process_packet_in_place(handle, tx, remote_addr, &mut owned).await
}

async fn process_packet_in_place(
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

async fn dispatch_async_datagram(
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
        Some(peer) => peer.inbound_seal.lock().open_in_place(bytes),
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
            .test_stale_connection_count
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
            if !handle.pre_auth_limiter.lock().allow(
                remote_addr.ip(),
                pre_auth::Kind::Connection,
                Instant::now(),
            ) {
                return Ok(());
            }
            match parse_connect_request(bytes) {
                ConnectRequestParse::Ok(parsed) => {
                    if let Some(existing_peer_id) = handle.by_addr.get(&remote_addr).map(|p| *p) {
                        if let Some(existing_peer) = handle.peers.get(&existing_peer_id) {
                            if parsed.connect_time == existing_peer.connect_time {
                                let accept = build_connect_accept(
                                    existing_peer.connection_number,
                                    existing_peer.connect_time,
                                    existing_peer.id,
                                );
                                handle
                                    .send_control_reply(accept.as_slice(), remote_addr)
                                    .await?;
                                return Ok(());
                            }
                            if parsed.connect_time < existing_peer.connect_time {
                                return Ok(());
                            }
                        }
                    }
                    let request = ConnectionRequest {
                        remote_addr,
                        payload: Bytes::copy_from_slice(parsed.payload),
                        connection_number,
                        connect_time: parsed.connect_time,
                        local_peer_id: parsed.local_peer_id,
                    };
                    let retired_session = {
                        // Commit replacement teardown only once both admission and event
                        // capacity are reserved. Serialize against concurrent accepts.
                        let _allocation = handle.peer_allocation.lock();
                        let old_peer_id = handle.by_addr.get(&remote_addr).map(|p| *p);
                        if old_peer_id.is_some_and(|id| {
                            handle
                                .peers
                                .get(&id)
                                .is_some_and(|peer| parsed.connect_time <= peer.connect_time)
                        }) {
                            return Ok(());
                        }
                        let now = Instant::now();
                        let mut pending = handle.pending_requests.lock();
                        pending.retain(|_, request| request.expires_at > now);
                        // Coalesce retries while queued. A newer generation can retry once
                        // this request finishes or expires, rather than adding unlimited events.
                        if pending.contains_key(&remote_addr)
                            || pending.len() >= pre_auth::MAX_PENDING_REQUESTS
                        {
                            return Ok(());
                        }
                        let event_count = if old_peer_id.is_some() { 2 } else { 1 };
                        let lifecycle_senders = handle.lifecycle_senders();
                        let mut connection_permit = None;
                        let mut disconnect_permit = None;
                        let mut legacy_permits = None;
                        if let Some(senders) = lifecycle_senders.as_ref() {
                            let Some(permit) = try_reserve_lifecycle_event(&senders.connections)?
                            else {
                                return Ok(());
                            };
                            connection_permit = Some(permit);
                            if old_peer_id.is_some() {
                                let Some(permit) =
                                    try_reserve_lifecycle_event(&senders.disconnects)?
                                else {
                                    return Ok(());
                                };
                                disconnect_permit = Some(permit);
                            }
                        } else {
                            let Some(permits) = reserve_pre_auth_events(tx, event_count)? else {
                                return Ok(());
                            };
                            legacy_permits = Some(permits);
                        }
                        pending.insert(
                            remote_addr,
                            PendingRequestInfo {
                                connect_time: parsed.connect_time,
                                connection_number,
                                expires_at: now + pre_auth::REQUEST_TTL,
                            },
                        );
                        let mut retired_session = None;
                        if let Some(id) = old_peer_id {
                            if let Some((_, old_peer)) = handle.peers.remove(&id) {
                                old_peer.read_gate.close_admission();
                                handle.by_addr.remove(&old_peer.addr);
                                handle.retire_peer_id(id);
                                let session = PeerSession {
                                    peer: id,
                                    state: old_peer,
                                };
                                let event = ServerEvent::PeerDisconnected {
                                    peer: id,
                                    session: session.clone(),
                                    reason: DisconnectReason::Remote,
                                };
                                if let Some(permit) = disconnect_permit.take() {
                                    permit.send(event);
                                } else if let Some(permits) = &mut legacy_permits {
                                    permits.next().unwrap().send(event);
                                }
                                retired_session = Some(session);
                            }
                        }
                        if let Some(permit) = connection_permit {
                            permit.send(ServerEvent::ConnectionRequest(request));
                        } else if let Some(permits) = &mut legacy_permits {
                            permits
                                .next()
                                .unwrap()
                                .send(ServerEvent::ConnectionRequest(request));
                        }
                        retired_session
                    };
                    if let Some(session) = retired_session {
                        session.state.clear_ordered_reorder();
                    }
                }
                ConnectRequestParse::InvalidProtocol => {
                    send_simple_property(handle, remote_addr, PacketProperty::InvalidProtocol)
                        .await?;
                }
                ConnectRequestParse::Malformed => {}
            }
        }
        PacketProperty::Disconnect => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            let peer_id = &peer.id;
            if !disconnect_matches(peer, bytes, connection_number) {
                return Ok(());
            }
            // Reserve outside the lock, then publish removal and its event together.
            // A concurrent replacement must not overtake this disconnect event.
            let lifecycle_senders = handle.lifecycle_senders();
            let disconnect_tx = lifecycle_senders
                .as_ref()
                .map_or(tx, |senders| &senders.disconnects);
            let permit = match disconnect_tx.try_reserve() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Full(())) => {
                    #[cfg(test)]
                    handle.test_event_full_count.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    return Err(TransportError::EventChannelClosed);
                }
            };
            let session = {
                let _allocation = handle.peer_allocation.lock();
                if handle.by_addr.get(&remote_addr).map(|p| *p) != Some(*peer_id)
                    || !handle.peers.get(peer_id).is_some_and(|current| {
                        Arc::ptr_eq(&current, peer)
                            && disconnect_matches(&current, bytes, connection_number)
                    })
                {
                    return Ok(());
                }
                peer.read_gate.close_admission();
                handle.peers.remove(peer_id);
                handle.by_addr.remove(&remote_addr);
                handle.retire_peer_id(*peer_id);
                PeerSession {
                    peer: *peer_id,
                    state: peer.clone(),
                }
            };
            session.state.clear_ordered_reorder();
            permit.send(ServerEvent::PeerDisconnected {
                peer: *peer_id,
                session,
                reason: DisconnectReason::Remote,
            });
            send_simple_property(handle, remote_addr, PacketProperty::ShutdownOk).await?;
        }
        PacketProperty::Ping => {
            let Some(peer) = active_peer else {
                return Ok(());
            };
            if !is_valid_ping(bytes) {
                return Ok(());
            }
            *peer.last_seen.lock() = Instant::now();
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
            *peer.last_seen.lock() = Instant::now();
            send_mtu_ok(handle, remote_addr, bytes).await?;
        }
        PacketProperty::MtuOk => {
            if let Some(peer) = active_peer {
                if let Some(mtu) = peer
                    .mtu_probe
                    .lock()
                    .accept_response(bytes, peer.connection_number)
                {
                    peer.confirmed_mtu.store(mtu, Ordering::Relaxed);
                    *peer.last_seen.lock() = Instant::now();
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
                if !is_valid_ack_packet(bytes) {
                    return Ok(());
                }
                *peer.last_seen.lock() = Instant::now();
                process_ack(peer, bytes, Some(&handle.stats));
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

struct MessageFrame<'a> {
    channel: u8,
    delivery: DeliveryMethod,
    channel_id: u8,
    sequence: u16,
    payload: &'a [u8],
    fragment: Option<IncomingFragment>,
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
        ) || fragment.total < 2
            || fragment.total as usize > MAX_INCOMING_FRAGMENT_PARTS
            || fragment.part >= fragment.total
            || payload.is_empty()
            || payload.len()
                > LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1]
                    - LITENETLIB_FRAGMENTED_HEADER_SIZE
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
    *peer.last_seen.lock() = Instant::now();
    let make_event = || frame.event(peer);
    let result = match delivery {
        DeliveryMethod::ReliableOrdered => admit_reliable_ordered(
            handle, tx, peer.id, peer, channel_id, sequence, make_event, fragment,
        ),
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

async fn dispatch_reliable_sequenced(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    make_event: impl FnOnce() -> ServerEvent,
) -> Result<()> {
    if !handle.is_current_peer_state(peer.id, peer) {
        return Ok(());
    }
    match tx.try_reserve() {
        Ok(permit) => {
            let Some((ack_sequence, is_new)) =
                queue_reliable_sequenced_ack(peer, channel_id, sequence)
            else {
                return Ok(());
            };
            // The sequence is already committed. Publish the reserved event
            // even if its ACK fails, since a duplicate only retries the ACK.
            if is_new && handle.is_current_peer_state(peer.id, peer) {
                let event = make_event();
                if !handle.route_realtime(&event, peer) {
                    permit.send(event);
                }
            }
            let ack =
                build_reliable_sequenced_ack(peer.connection_number, channel_id, ack_sequence);
            handle.send_control_reply(&ack, peer.addr).await?;
        }
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle.test_event_full_count.fetch_add(1, Ordering::Relaxed);
            let ack_sequence = {
                let mut sequences = peer.remote_sequenced_sequence.lock();
                let current = sequences.get(&channel_id).copied().unwrap_or_default();
                if relative_sequence(sequence, current) <= 0 {
                    current
                } else if handle.route_realtime(&make_event(), peer) {
                    sequences.insert(channel_id, sequence);
                    sequence
                } else {
                    // No ordinary event slot and no realtime consumer. Leave it unACKed.
                    return Ok(());
                }
            };
            let ack =
                build_reliable_sequenced_ack(peer.connection_number, channel_id, ack_sequence);
            handle.send_control_reply(&ack, peer.addr).await?;
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return Err(TransportError::EventChannelClosed)
        }
    }
    Ok(())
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

#[allow(clippy::too_many_arguments)]
fn admit_reliable_ordered(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    make_event: impl FnOnce() -> ServerEvent,
    fragment: Option<IncomingFragment>,
) -> Result<()> {
    if peer
        .read_gate
        .ordered_callback_active
        .load(Ordering::Acquire)
        || !handle.is_current_peer_state(peer_id, peer)
    {
        return Ok(());
    }
    let mut receive = OrderedReceiveGuard::lock(peer);
    if peer
        .read_gate
        .ordered_callback_active
        .load(Ordering::Acquire)
        || peer.read_gate.is_closed()
        || !handle.is_current_peer_state(peer_id, peer)
    {
        return Ok(());
    }
    let distance = {
        let state = receive.entry(channel_id).or_default();
        if state.is_committed(sequence) || state.future.contains_key(&sequence) {
            let acked = peer
                .read_gate
                .with_open(
                    || handle.is_current_peer_state(peer_id, peer),
                    || queue_ack(peer, channel_id, sequence),
                )
                .is_some();
            if !acked {
                return Ok(());
            }
            #[cfg(test)]
            handle
                .test_ordered_duplicate_count
                .fetch_add(1, Ordering::Relaxed);
            if handle.extended_statistics_enabled() {
                handle
                    .stats
                    .ordered_reorder_duplicates
                    .fetch_add(1, Ordering::Relaxed);
            }
            // Only committed history may be re-ACKed. An initial wrapped value of
            // MAX_SEQUENCE - 1 is not a duplicate of the initial expected 0.
            return Ok(());
        }
        relative_sequence(sequence, state.expected)
    };
    if distance == 0 {
        let event = make_event();
        if let Some(fragment) = fragment {
            let ServerEvent::Message { payload, .. } = event else {
                return Ok(());
            };
            let mut incoming = peer.incoming_fragments.lock();
            let Some(budget) = incoming
                .take_completion_budget(channel_id, fragment)
                .or_else(|| {
                    handle
                        .reorder_budget
                        .try_reserve(&peer.reorder_usage, payload.len())
                })
            else {
                if handle.extended_statistics_enabled() {
                    handle
                        .stats
                        .ordered_reorder_budget_rejections
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Ok(());
            };
            let buffered_parts = buffered_fragment_parts(&receive, channel_id, fragment);
            let inserted = incoming.insert(
                channel_id,
                fragment,
                payload,
                budget,
                &handle.reorder_budget,
                &peer.reorder_usage,
                &buffered_parts,
            );
            drop(incoming);
            match inserted {
                Err(FragmentInsertError::Invalid(_, _)) => {
                    return Err(TransportError::InvalidFragment(peer_id));
                }
                Err(FragmentInsertError::Limit(_, _)) => {
                    // Capacity can become available when another assembly completes. Leave
                    // this sequence uncommitted and unACKed so LiteNetLib retransmits it.
                    return Ok(());
                }
                Err(FragmentInsertError::Budget(_, _)) => return Ok(()),
                Ok(None) => {
                    let state = receive.entry(channel_id).or_default();
                    if peer
                        .read_gate
                        .with_open(
                            || handle.is_current_peer_state(peer_id, peer),
                            || {
                                state.commit(sequence);
                                queue_ack(peer, channel_id, sequence);
                            },
                        )
                        .is_none()
                    {
                        return Ok(());
                    }
                    drain_ordered_state(
                        handle,
                        tx,
                        peer_id,
                        peer,
                        channel_id,
                        &mut receive,
                        MAX_ORDERED_DRAIN_PER_PEER_PER_PASS,
                    )?;
                }
                Ok(Some((payload, budgets))) => {
                    let event =
                        ordered_event_with_payload(peer_id, peer, channel_id, payload.clone());
                    let realtime_consumed = receive.route_realtime(handle, &event, peer);
                    if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
                        return Ok(());
                    }
                    let state = receive.entry(channel_id).or_default();
                    let delivery = deliver_ordered_event_with_realtime(
                        handle,
                        tx,
                        peer_id,
                        peer,
                        channel_id,
                        sequence,
                        state,
                        event,
                        realtime_consumed,
                    );
                    let delivered = match delivery {
                        Ok(delivered) => delivered,
                        Err(TransportError::EventChannelClosed) => {
                            if peer
                                .read_gate
                                .with_open(
                                    || handle.is_current_peer_state(peer_id, peer),
                                    || {
                                        state.future.insert(
                                            sequence,
                                            RetainedOrderedMessage {
                                                payload,
                                                fragment: None,
                                                _budgets: budgets,
                                            },
                                        );
                                        peer.mark_ordered_reorder_active();
                                        queue_ack(peer, channel_id, sequence);
                                    },
                                )
                                .is_some()
                            {
                                return Ok(());
                            }
                            return Ok(());
                        }
                        Err(err) => return Err(err),
                    };
                    if delivered {
                        drain_ordered_state(
                            handle,
                            tx,
                            peer_id,
                            peer,
                            channel_id,
                            &mut receive,
                            MAX_ORDERED_DRAIN_PER_PEER_PER_PASS,
                        )?;
                    } else if peer
                        .read_gate
                        .with_open(
                            || handle.is_current_peer_state(peer_id, peer),
                            || {
                                state.future.insert(
                                    sequence,
                                    RetainedOrderedMessage {
                                        payload,
                                        fragment: None,
                                        _budgets: budgets,
                                    },
                                );
                                peer.mark_ordered_reorder_active();
                                queue_ack(peer, channel_id, sequence);
                            },
                        )
                        .is_some()
                    {
                        // The completed fragment remains retained because normal event
                        // admission is currently full.
                    }
                }
            }
            let has_buffered = receive.values().any(|state| !state.future.is_empty());
            peer.ordered_reorder_active
                .store(has_buffered, Ordering::Release);
            return Ok(());
        }
        // The guard temporarily releases the cursor around realtime callbacks. While the
        // callback runs, ordered admission is gated so no later sequence can overtake it.
        let realtime_consumed = receive.route_realtime(handle, &event, peer);
        if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
            return Ok(());
        }
        let state = receive.entry(channel_id).or_default();
        if deliver_ordered_event_with_realtime(
            handle,
            tx,
            peer_id,
            peer,
            channel_id,
            sequence,
            state,
            event,
            realtime_consumed,
        )? {
            drain_ordered_state(
                handle,
                tx,
                peer_id,
                peer,
                channel_id,
                &mut receive,
                MAX_ORDERED_DRAIN_PER_PEER_PER_PASS,
            )?;
            let has_buffered = receive.values().any(|state| !state.future.is_empty());
            peer.ordered_reorder_active
                .store(has_buffered, Ordering::Release);
        }
    } else if distance > 0 && distance as usize <= MAX_ORDERED_REORDER_AHEAD {
        let state = receive.entry(channel_id).or_default();
        if state.future.len() >= MAX_ORDERED_REORDER_AHEAD {
            #[cfg(test)]
            handle
                .test_ordered_rejected_count
                .fetch_add(1, Ordering::Relaxed);
            if handle.extended_statistics_enabled() {
                handle
                    .stats
                    .ordered_reorder_budget_rejections
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(());
        }
        let ServerEvent::Message { payload, .. } = make_event() else {
            return Ok(());
        };
        let Some(budget) = handle
            .reorder_budget
            .try_reserve(&peer.reorder_usage, payload.len())
        else {
            #[cfg(test)]
            handle
                .test_ordered_rejected_count
                .fetch_add(1, Ordering::Relaxed);
            if handle.extended_statistics_enabled() {
                handle
                    .stats
                    .ordered_reorder_budget_rejections
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(());
        };
        if peer
            .read_gate
            .with_open(
                || handle.is_current_peer_state(peer_id, peer),
                || {
                    state.future.insert(
                        sequence,
                        RetainedOrderedMessage {
                            payload,
                            fragment,
                            _budgets: vec![budget],
                        },
                    );
                    peer.mark_ordered_reorder_active();
                    queue_ack(peer, channel_id, sequence);
                },
            )
            .is_none()
        {
            return Ok(());
        }
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .ordered_reorder_buffered
                .fetch_add(1, Ordering::Relaxed);
        }
    } else {
        #[cfg(test)]
        handle
            .test_ordered_rejected_count
            .fetch_add(1, Ordering::Relaxed);
    }
    // Future packets inside the receive window are retained and ACKed only after budget
    // admission. Old values outside committed history remain unACKed and are retried.
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn deliver_ordered_event(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    state: &mut OrderedReceiveState,
    event: ServerEvent,
) -> Result<bool> {
    let realtime_consumed = handle.route_realtime(&event, peer);
    deliver_ordered_event_with_realtime(
        handle,
        tx,
        peer_id,
        peer,
        channel_id,
        sequence,
        state,
        event,
        realtime_consumed,
    )
}

#[allow(clippy::too_many_arguments)]
fn deliver_ordered_event_with_realtime(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    state: &mut OrderedReceiveState,
    event: ServerEvent,
    realtime_consumed: bool,
) -> Result<bool> {
    let admission = handle.ordered_admission.read().clone();
    if let Some(queues) = admission {
        if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
            return Ok(false);
        }
        if realtime_consumed {
            #[cfg(test)]
            peer.read_gate.wait_before_ordered_commit();
            return Ok(peer
                .read_gate
                .with_open(
                    || handle.is_current_peer_state(peer_id, peer),
                    || {
                        state.commit(sequence);
                        queue_ack(peer, channel_id, sequence);
                    },
                )
                .is_some());
        }
        let channel = match &event {
            ServerEvent::Message { channel, .. } => *channel,
            _ => return Ok(false),
        };
        let Some(lease) = queues.budget.reserve(peer, channel) else {
            return Ok(false);
        };
        let sender = if channel == queues.budget.limits.critical_channel {
            &queues.critical
        } else {
            &queues.regular
        };
        let permit = match sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => return Ok(false),
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(TransportError::EventChannelClosed);
            }
        };
        #[cfg(test)]
        peer.read_gate.wait_before_ordered_commit();
        return Ok(peer
            .read_gate
            .with_open(
                || handle.is_current_peer_state(peer_id, peer),
                || {
                    state.commit(sequence);
                    queue_ack(peer, channel_id, sequence);
                    permit.send(OrderedEvent {
                        event,
                        admission: Some(lease),
                    });
                },
            )
            .is_some());
    }
    let ordered_sender = handle.ordered_event_sender.read().clone();
    let tx = ordered_sender.as_ref().unwrap_or(tx);
    let permit = match tx.try_reserve() {
        Ok(permit) => Some(permit),
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle.test_event_full_count.fetch_add(1, Ordering::Relaxed);
            None
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return Err(TransportError::EventChannelClosed);
        }
    };
    if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
        return Ok(false);
    }
    if permit.is_none() && !realtime_consumed {
        // Full queue and no realtime owner: leave cursor and ACK bitmap unchanged.
        return Ok(false);
    }
    #[cfg(test)]
    peer.read_gate.wait_before_ordered_commit();
    Ok(peer
        .read_gate
        .with_open(
            || handle.is_current_peer_state(peer_id, peer),
            || {
                state.commit(sequence);
                queue_ack(peer, channel_id, sequence);
                if let Some(permit) = permit.filter(|_| !realtime_consumed) {
                    permit.send(event);
                }
            },
        )
        .is_some())
}

fn ordered_event_with_payload(
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    payload: Bytes,
) -> ServerEvent {
    ServerEvent::Message {
        peer: peer_id,
        session: PeerSession {
            peer: peer_id,
            state: peer.clone(),
        },
        channel: channel_id / 4,
        delivery: DeliveryMethod::ReliableOrdered,
        payload,
    }
}

fn drain_ordered_state<'a>(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &'a Arc<PeerState>,
    channel_id: u8,
    receive: &mut OrderedReceiveGuard<'a>,
    max_messages: usize,
) -> Result<usize> {
    let mut drained = 0;
    while drained < max_messages {
        let (sequence, retained) = {
            let state = receive.entry(channel_id).or_default();
            let sequence = state.expected;
            let Some(retained) = state.future.remove(&sequence) else {
                break;
            };
            (sequence, retained)
        };
        let (payload, budgets) = if let Some(fragment) = retained.fragment {
            let Some(budget) = retained._budgets.into_iter().next() else {
                break;
            };
            let buffered_parts = buffered_fragment_parts(receive, channel_id, fragment);
            match peer.incoming_fragments.lock().insert(
                channel_id,
                fragment,
                retained.payload,
                budget,
                &handle.reorder_budget,
                &peer.reorder_usage,
                &buffered_parts,
            ) {
                Ok(None) => {
                    let state = receive.entry(channel_id).or_default();
                    if peer
                        .read_gate
                        .with_open(
                            || handle.is_current_peer_state(peer_id, peer),
                            || state.commit(sequence),
                        )
                        .is_none()
                    {
                        break;
                    }
                    drained += 1;
                    if handle.extended_statistics_enabled() {
                        handle
                            .stats
                            .ordered_reorder_drained
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                }
                Ok(Some(assembled)) => assembled,
                Err(FragmentInsertError::Limit(payload, budget)) => {
                    receive.entry(channel_id).or_default().future.insert(
                        sequence,
                        RetainedOrderedMessage {
                            payload,
                            fragment: Some(fragment),
                            _budgets: vec![budget],
                        },
                    );
                    // Preserve the expected fragment until capacity is released; a later
                    // dispatch pass can retry it without treating resource pressure as bad
                    // protocol data.
                    break;
                }
                Err(FragmentInsertError::Invalid(payload, budget)) => {
                    receive.entry(channel_id).or_default().future.insert(
                        sequence,
                        RetainedOrderedMessage {
                            payload,
                            fragment: Some(fragment),
                            _budgets: vec![budget],
                        },
                    );
                    return Err(TransportError::InvalidFragment(peer_id));
                }
                Err(FragmentInsertError::Budget(payload, budget)) => {
                    receive.entry(channel_id).or_default().future.insert(
                        sequence,
                        RetainedOrderedMessage {
                            payload,
                            fragment: Some(fragment),
                            _budgets: vec![budget],
                        },
                    );
                    break;
                }
            }
        } else {
            (retained.payload, retained._budgets)
        };
        let event = ordered_event_with_payload(peer_id, peer, channel_id, payload.clone());
        let realtime_consumed = receive.route_realtime(handle, &event, peer);
        if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
            break;
        }
        let state = receive.entry(channel_id).or_default();
        let delivery = deliver_ordered_event_with_realtime(
            handle,
            tx,
            peer_id,
            peer,
            channel_id,
            sequence,
            state,
            event,
            realtime_consumed,
        );
        let delivered = match delivery {
            Ok(delivered) => delivered,
            Err(TransportError::EventChannelClosed) => {
                if !peer.read_gate.is_closed() && handle.is_current_peer_state(peer_id, peer) {
                    receive.entry(channel_id).or_default().future.insert(
                        sequence,
                        RetainedOrderedMessage {
                            payload,
                            fragment: None,
                            _budgets: budgets,
                        },
                    );
                    peer.mark_ordered_reorder_active();
                }
                return Err(TransportError::EventChannelClosed);
            }
            Err(err) => return Err(err),
        };
        if !delivered {
            if !peer.read_gate.is_closed() && handle.is_current_peer_state(peer_id, peer) {
                state.future.insert(
                    sequence,
                    RetainedOrderedMessage {
                        payload,
                        fragment: None,
                        _budgets: budgets,
                    },
                );
            }
            break;
        }
        drop(budgets);
        drained += 1;
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .ordered_reorder_drained
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(drained)
}

fn drain_ordered_peer(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    max_messages: usize,
) -> Result<usize> {
    if peer
        .read_gate
        .ordered_callback_active
        .load(Ordering::Acquire)
        || !peer.ordered_reorder_active.load(Ordering::Acquire)
        || !handle.is_current_peer_state(peer_id, peer)
    {
        return Ok(0);
    }
    let mut receive = OrderedReceiveGuard::lock(peer);
    if peer
        .read_gate
        .ordered_callback_active
        .load(Ordering::Acquire)
        || peer.read_gate.is_closed()
    {
        return Ok(0);
    }
    let mut remaining = max_messages;
    let mut drained = 0;
    let channels = receive.keys().copied().collect::<Vec<_>>();
    for channel_id in channels {
        if remaining == 0 {
            break;
        }
        let count = match drain_ordered_state(
            handle,
            tx,
            peer_id,
            peer,
            channel_id,
            &mut receive,
            remaining,
        ) {
            Ok(count) => count,
            Err(TransportError::EventChannelClosed) => continue,
            Err(err) => return Err(err),
        };
        drained += count;
        remaining -= count;
    }
    let has_buffered = receive.values().any(|state| !state.future.is_empty());
    peer.ordered_reorder_active
        .store(has_buffered, Ordering::Release);
    Ok(drained)
}

#[allow(clippy::too_many_arguments)]
fn admit_reliable_unordered(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    make_event: impl FnOnce() -> ServerEvent,
    fragment: Option<IncomingFragment>,
) -> Result<()> {
    if !handle.is_current_peer_state(peer_id, peer) {
        return Ok(());
    }
    let mut receive = peer.remote_unordered_sequence.lock();
    if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
        return Ok(());
    }
    let state = receive.entry(channel_id).or_default();
    if state.contains(sequence) {
        queue_ack(peer, channel_id, sequence);
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .unordered_duplicates
                .fetch_add(1, Ordering::Relaxed);
        }
        return Ok(());
    }
    let distance = relative_sequence(sequence, state.expected);
    if distance < 0 || distance as usize >= DEFAULT_WINDOW_SIZE {
        return Ok(());
    }
    if let Some(fragment) = fragment {
        // Fragment assemblies reserve their full completion capacity before ACK. Keep
        // fragmented ReliableUnordered admission at the channel's contiguous receive edge:
        // otherwise a later message can reserve scarce bytes first and pin an earlier
        // unACKed packet at the sender's window base. The wire delivery mode stays unordered;
        // this only delays fragment ACKs until prior channel sequences are admitted.
        if distance != 0 {
            return Ok(());
        }
        // A full consumer queue leaves this datagram unACKed; the sender retries it.
        let permit = match tx.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => return Ok(()),
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(TransportError::EventChannelClosed);
            }
        };
        let ServerEvent::Message {
            channel, payload, ..
        } = make_event()
        else {
            return Ok(());
        };
        let mut incoming = peer.incoming_fragments.lock();
        let Some(budget) = incoming
            .take_completion_budget(channel_id, fragment)
            .or_else(|| {
                handle
                    .reorder_budget
                    .try_reserve(&peer.reorder_usage, payload.len())
            })
        else {
            return Ok(());
        };
        let inserted = incoming.insert(
            channel_id,
            fragment,
            payload,
            budget,
            &handle.reorder_budget,
            &peer.reorder_usage,
            &[],
        );
        drop(incoming);
        match inserted {
            Err(FragmentInsertError::Invalid(_, _)) => {
                return Err(TransportError::InvalidFragment(peer_id));
            }
            Err(FragmentInsertError::Limit(_, _)) => {
                // Keep the receive cursor and ACK unchanged while current assemblies use
                // the peer's bounded budget. The sender will retry after capacity frees.
                return Ok(());
            }
            Err(FragmentInsertError::Budget(_, _)) => return Ok(()),
            Ok(None) => {
                state.commit(sequence);
                queue_ack(peer, channel_id, sequence);
            }
            Ok(Some((payload, budgets))) => {
                let event = ServerEvent::Message {
                    peer: peer_id,
                    session: PeerSession {
                        peer: peer_id,
                        state: peer.clone(),
                    },
                    channel,
                    delivery: DeliveryMethod::ReliableUnordered,
                    payload,
                };
                let consumed = handle.route_realtime(&event, peer);
                if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
                    return Ok(());
                }
                state.commit(sequence);
                queue_ack(peer, channel_id, sequence);
                if !consumed {
                    permit.send(event);
                }
                drop(budgets);
            }
        }
        return Ok(());
    }
    let permit = match tx.try_reserve() {
        Ok(permit) => Some(permit),
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle.test_event_full_count.fetch_add(1, Ordering::Relaxed);
            None
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return Err(TransportError::EventChannelClosed);
        }
    };
    let event = make_event();
    let consumed = handle.route_realtime(&event, peer);
    if peer.read_gate.is_closed()
        || !handle.is_current_peer_state(peer_id, peer)
        || (permit.is_none() && !consumed)
    {
        return Ok(());
    }
    state.commit(sequence);
    queue_ack(peer, channel_id, sequence);
    if let Some(permit) = permit.filter(|_| !consumed) {
        permit.send(event);
    }
    Ok(())
}

fn server_info_payload(bytes: &[u8]) -> Option<&[u8]> {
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

// Reserve without awaiting: unauthenticated work cannot stall receive workers or
// occupy more than this prefix of the shared queue. Authenticated event semantics stay unchanged.
fn enqueue_pre_auth_event(tx: &mpsc::Sender<ServerEvent>, event: ServerEvent) -> Result<bool> {
    let Some(mut permits) = reserve_pre_auth_events(tx, 1)? else {
        return Ok(false);
    };
    permits.next().unwrap().send(event);
    Ok(true)
}

fn reserve_pre_auth_events(
    tx: &mpsc::Sender<ServerEvent>,
    count: usize,
) -> Result<Option<mpsc::PermitIterator<'_, ServerEvent>>> {
    match tx.try_reserve_many(count) {
        Ok(permits) => {
            if tx.capacity()
                < tx.max_capacity()
                    .saturating_sub(pre_auth::MAX_PENDING_REQUESTS)
            {
                return Ok(None);
            }
            Ok(Some(permits))
        }
        Err(mpsc::error::TrySendError::Full(_)) => Ok(None),
        Err(mpsc::error::TrySendError::Closed(_)) => Err(TransportError::EventChannelClosed),
    }
}

fn try_reserve_lifecycle_event(
    tx: &mpsc::Sender<ServerEvent>,
) -> Result<Option<mpsc::Permit<'_, ServerEvent>>> {
    match tx.try_reserve() {
        Ok(permit) => Ok(Some(permit)),
        Err(mpsc::error::TrySendError::Full(())) => Ok(None),
        Err(mpsc::error::TrySendError::Closed(())) => cold_event_channel_closed(),
    }
}

fn enqueue_lossy_event(tx: &mpsc::Sender<ServerEvent>, event: ServerEvent) -> Result<()> {
    match tx.try_send(event) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
        Err(mpsc::error::TrySendError::Closed(_)) => cold_event_channel_closed(),
    }
}

#[cold]
fn cold_event_channel_closed<T>() -> Result<T> {
    Err(TransportError::EventChannelClosed)
}

#[derive(Debug, Clone, Copy)]
struct ParsedConnectRequest<'a> {
    payload: &'a [u8],
    connect_time: i64,
    local_peer_id: i32,
}

#[derive(Debug, Clone, Copy)]
enum ConnectRequestParse<'a> {
    Ok(ParsedConnectRequest<'a>),
    InvalidProtocol,
    Malformed,
}

fn parse_connect_request(bytes: &[u8]) -> ConnectRequestParse<'_> {
    if bytes.len() < 18 {
        return ConnectRequestParse::Malformed;
    }
    let protocol = i32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    if protocol != LITENETLIB_PROTOCOL_ID {
        return ConnectRequestParse::InvalidProtocol;
    }
    let connection_number = (bytes[0] & 0x60) >> 5;
    if connection_number >= 4 {
        return ConnectRequestParse::Malformed;
    }
    let Ok(connect_time_bytes) = bytes[5..13].try_into() else {
        return ConnectRequestParse::Malformed;
    };
    let Ok(local_peer_id_bytes) = bytes[13..17].try_into() else {
        return ConnectRequestParse::Malformed;
    };
    let connect_time = i64::from_le_bytes(connect_time_bytes);
    let local_peer_id = i32::from_le_bytes(local_peer_id_bytes);
    let addr_len = bytes[17] as usize;
    if addr_len != 16 && addr_len != 28 {
        return ConnectRequestParse::Malformed;
    }
    let payload_start = 18 + addr_len;
    if bytes.len() < payload_start {
        return ConnectRequestParse::Malformed;
    }
    ConnectRequestParse::Ok(ParsedConnectRequest {
        payload: &bytes[payload_start..],
        connect_time,
        local_peer_id,
    })
}

async fn send_simple_property(
    handle: &TransportHandle,
    remote_addr: SocketAddr,
    property: PacketProperty,
) -> Result<()> {
    handle
        .send_control_reply(&[property as u8], remote_addr)
        .await
}

fn build_connect_accept(connection_number: u8, connect_time: i64, peer_id: PeerId) -> NetWriter {
    let mut writer = NetWriter::with_capacity(15);
    writer.put_u8(PacketProperty::ConnectAccept as u8 | (connection_number << 5));
    writer.put_i64(connect_time);
    writer.put_u8(connection_number);
    writer.put_u8(0);
    writer.put_i32(peer_id as i32);
    writer
}

fn disconnect_matches(peer: &PeerState, bytes: &[u8], connection_number: u8) -> bool {
    if bytes.len() < 9 || connection_number != peer.connection_number {
        return false;
    }
    i64::from_le_bytes(
        bytes[1..9]
            .try_into()
            .expect("disconnect header length checked"),
    ) == peer.connect_time
}

fn parse_message_packet(property: PacketProperty, bytes: &[u8]) -> Option<MessageFrame<'_>> {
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

struct BuiltPacket {
    bytes: Vec<u8>,
    completion_generation: u64,
    /// Assigned for reliable deliveries so the caller can record the in-flight entry without
    /// re-deriving it from `reliable_key`.
    sequence: u16,
    reliable_key: Option<(u8, u16)>,
}

thread_local! {
    static UNRELIABLE_SEND_SCRATCH: std::cell::RefCell<(Vec<u8>, Vec<u8>)> =
        const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
}

fn with_unreliable_send_scratch<R>(f: impl FnOnce(&mut Vec<u8>, &mut Vec<u8>) -> R) -> R {
    const MAX_RETAINED_SCRATCH_CAP: usize = 16 * 1024;
    UNRELIABLE_SEND_SCRATCH.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            let (primary, single) = &mut *guard;
            let result = f(primary, single);
            if primary.capacity() > MAX_RETAINED_SCRATCH_CAP {
                *primary = Vec::new();
            }
            if single.capacity() > MAX_RETAINED_SCRATCH_CAP {
                *single = Vec::new();
            }
            result
        } else {
            let mut primary = Vec::new();
            let mut single = Vec::new();
            f(&mut primary, &mut single)
        }
    })
}

#[inline]
fn write_bare_unreliable_packet<T: UnreliablePacket>(
    output: &mut Vec<u8>,
    connection_number: u8,
    packet: &T,
) {
    let payload = packet.payload();
    output.clear();
    let needed = payload.len() + 2;
    if output.capacity() < needed {
        output.reserve(needed);
    }
    output.push(PacketProperty::Unreliable as u8 | (connection_number << 5));
    output.push(packet.channel());
    extend_payload_with_patch(output, payload, packet.interval_patch());
}

#[inline]
fn extend_payload_with_patch(output: &mut Vec<u8>, payload: &[u8], patch: Option<(usize, u8)>) {
    let payload_start = output.len();
    output.extend_from_slice(payload);
    if let Some((offset, value)) = patch {
        if offset < payload.len() {
            output[payload_start + offset] = value;
        }
    }
}

fn build_outbound_packet(
    state: &PeerState,
    channel: u8,
    delivery: DeliveryMethod,
    payload: &[u8],
) -> BuiltPacket {
    match delivery {
        DeliveryMethod::Unreliable => {
            let mut writer = NetWriter::with_capacity(payload.len() + 2);
            writer.put_u8(PacketProperty::Unreliable as u8 | (state.connection_number << 5));
            writer.put_u8(channel);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence: 0,
                reliable_key: None,
            }
        }
        DeliveryMethod::Sequenced => {
            let channel_id = DeliveryMethod::channel_id(channel, delivery);
            let sequence =
                next_sequenced_channel_sequence(&state.next_sequenced_sequence, channel_id);
            let mut writer = NetWriter::with_capacity(payload.len() + 4);
            writer.put_u8(PacketProperty::Channeled as u8 | (state.connection_number << 5));
            writer.put_u16(sequence);
            writer.put_u8(channel_id);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence: 0,
                reliable_key: None,
            }
        }
        _ => {
            let channel_id = DeliveryMethod::channel_id(channel, delivery);
            let sequence = next_channel_sequence(&state.next_reliable_sequence, channel_id);
            let mut writer = NetWriter::with_capacity(payload.len() + 4);
            writer.put_u8(PacketProperty::Channeled as u8 | (state.connection_number << 5));
            writer.put_u16(sequence);
            writer.put_u8(channel_id);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence,
                reliable_key: Some((channel_id, sequence)),
            }
        }
    }
}

fn next_channel_sequence(sequences: &parking_lot::Mutex<HashMap<u8, u16>>, channel_id: u8) -> u16 {
    let mut sequences = sequences.lock();
    let sequence = sequences.entry(channel_id).or_insert(0);
    let current = *sequence;
    *sequence = sequence.wrapping_add(1) % MAX_SEQUENCE;
    current
}

fn next_sequenced_channel_sequence(
    sequences: &parking_lot::Mutex<HashMap<u8, u16>>,
    channel_id: u8,
) -> u16 {
    let mut sequences = sequences.lock();
    let sequence = sequences.entry(channel_id).or_insert(0);
    *sequence = sequence.wrapping_add(1) % MAX_SEQUENCE;
    *sequence
}

/// Apply an incoming ACK window.
///
/// Any in-flight packet the ACK covers is released, wherever it sits in the channel's deque.
/// That leniency is load-bearing, not laziness: ACKs are individual UDP datagrams, so one can
/// be lost. If this only released a prefix, a single dropped ACK would leave the oldest packet
/// unacknowledged forever, every later ACK would compare negative against it, and the send
/// window would deadlock permanently. The window is at most `DEFAULT_WINDOW_SIZE` deep, so
/// scanning it is cheap -- and it is per channel, unlike the previous whole-peer scan.
fn process_ack(peer: &PeerState, bytes: &[u8], stats: Option<&TransportStats>) {
    if bytes.len() < LITENETLIB_CHANNELED_HEADER_SIZE {
        return cold_rejected_ack();
    }
    let channel_id = bytes[3];
    let sequenced = channel_id % 4 == DeliveryMethod::ReliableSequenced as u8;
    let expected_size = if sequenced {
        LITENETLIB_CHANNELED_HEADER_SIZE
    } else {
        LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2
    };
    if bytes.len() != expected_size {
        return cold_rejected_ack();
    }
    let ack_window_start = u16::from_le_bytes([bytes[1], bytes[2]]);
    if sequenced {
        if ack_window_start >= MAX_SEQUENCE {
            return cold_rejected_ack();
        }
        let mut pending = peer.pending_reliable.lock();
        let Some(queue) = pending.get_mut(&channel_id) else {
            return cold_rejected_ack();
        };
        let Some(ack_index) = queue
            .iter()
            .position(|item| item.sequence == ack_window_start)
        else {
            return cold_rejected_ack();
        };
        for _ in 0..=ack_index {
            queue.pop_front();
        }
        let released = ack_index + 1;
        if queue.is_empty() {
            pending.remove(&channel_id);
        }
        drop(pending);
        peer.pending_total.fetch_sub(released, Ordering::Relaxed);
        if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
            stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
            stats
                .reliable_acks_released
                .fetch_add(released as u64, Ordering::Relaxed);
        }
        return;
    }
    let ack_bits = &bytes[4..];
    let mut pending = peer.pending_reliable.lock();
    let Some(queue) = pending.get_mut(&channel_id) else {
        drop(pending);
        cold_ack_unknown_channel(stats);
        return;
    };
    // LiteNetLib `ReliableChannel.ProcessAck` bounds check, reproduced exactly: the ACK's
    // window start has to be a legal sequence and has to sit within one window *ahead* of our
    // own oldest unacknowledged packet. Anything else is a stale or forged ACK and is dropped
    // whole, rather than partially believed.
    if ack_window_start >= MAX_SEQUENCE {
        return cold_rejected_ack();
    }
    let local_window_start = queue.front().map(|item| item.sequence).unwrap_or(0);
    let window_rel = relative_sequence(local_window_start, ack_window_start);
    if window_rel < 0 || window_rel as usize >= DEFAULT_WINDOW_SIZE {
        return;
    }
    let mut released = 0usize;
    queue.retain(|item| {
        // C# stops walking pending sequences once they are beyond this ACK window. Without
        // this bound, an old ACK for bits 0..9 would also release sequences 128..137 because
        // the absolute 128-bit bitmap aliases them.
        let relative = relative_sequence(item.sequence, ack_window_start);
        // ACK bits are *absolute*: bit `sequence % DEFAULT_WINDOW_SIZE`, not an offset from
        // `window_start`. That is what LiteNetLib does on both sides, and the window start is
        // only the bounds check above. Modulo-128 is a bijection across any 128 consecutive
        // sequences, so within the window a set bit identifies exactly one sequence.
        let acknowledged = relative < DEFAULT_WINDOW_SIZE as i32
            && ack_bit(ack_bits, item.sequence as usize % DEFAULT_WINDOW_SIZE);
        if acknowledged {
            released += 1;
        }
        !acknowledged
    });
    if queue.is_empty() {
        pending.remove(&channel_id);
    }
    drop(pending);
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
        stats
            .reliable_acks_released
            .fetch_add(released as u64, Ordering::Relaxed);
    }
    if released > 0 {
        peer.pending_total.fetch_sub(released, Ordering::Relaxed);
    }
}

/// Malformed, forged, or stale ACK datagrams are rare next to valid ACK traffic; the
/// rejection stays out of the per-ACK path.
#[cold]
fn cold_rejected_ack() {}

/// An ACK naming a channel with nothing in flight is rare once a connection is steady; the
/// unknown-channel counters stay out of the per-ACK path.
#[cold]
fn cold_ack_unknown_channel(stats: Option<&TransportStats>) {
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
        stats
            .reliable_acks_unknown_channel
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
fn ack_bit(ack_bits: &[u8], bit: usize) -> bool {
    ack_bits
        .get(bit / 8)
        .map(|byte| (byte & (1 << (bit % 8))) != 0)
        .unwrap_or(false)
}

fn queue_ack(peer: &PeerState, channel_id: u8, sequence: u16) {
    if sequence >= MAX_SEQUENCE {
        return;
    }
    let mut acks = peer.outgoing_acks.lock();
    let ack = acks.entry(channel_id).or_insert_with(|| AckState {
        // LiteNetLib starts `_remoteWindowStart` and the ACK's sequence field at 0 and only
        // ever moves them by sliding. Seeding from the first packet seen would differ on the
        // wire, and the peer rejects an ACK whose window start is not within one window of its
        // own oldest unacknowledged packet -- so this has to match the C# exactly.
        window_start: 0,
        bits: vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
        dirty: false,
    });

    let rel = relative_sequence(sequence, ack.window_start);
    if rel < 0 {
        // Older than the window. LiteNetLib drops such a packet before it ever reaches its ACK
        // bookkeeping (`if (relate < 0) return false;`), and believing it here would set a bit
        // that aliases an in-window sequence, so refuse it rather than corrupt the window.
        return;
    }
    if rel as usize >= DEFAULT_WINDOW_SIZE {
        // LiteNetLib `ReliableChannel.ProcessPacket`: a packet from beyond the window slides it
        // forward just far enough to bring the newcomer back inside, clearing the bits that fall
        // out on the way. The window never jumps to the newest sequence.
        let shift = rel as usize - DEFAULT_WINDOW_SIZE + 1;
        for _ in 0..shift {
            let index = ack.window_start as usize % DEFAULT_WINDOW_SIZE;
            if let Some(byte) = ack.bits.get_mut(index / 8) {
                *byte &= !(1 << (index % 8));
            }
            ack.window_start = ack.window_start.wrapping_add(1) % MAX_SEQUENCE;
        }
    }

    // Absolute bit index, matching LiteNetLib. `window_start` is written into the ACK header
    // purely so the peer can bound-check; the bits themselves are not relative to it.
    let index = sequence as usize % DEFAULT_WINDOW_SIZE;
    if let Some(byte) = ack.bits.get_mut(index / 8) {
        *byte |= 1 << (index % 8);
    }
    ack.dirty = true;
    peer.mark_reliable_active();
}

/// Record the newest valid inbound ReliableSequenced packet and return the sequence the C#
/// SequencedChannel expects in its header-only ACK. Old/duplicate packets re-ACK the current
/// sequence; invalid values are rejected by the caller before application dispatch.
fn queue_reliable_sequenced_ack(
    peer: &PeerState,
    channel_id: u8,
    sequence: u16,
) -> Option<(u16, bool)> {
    if sequence >= MAX_SEQUENCE {
        return None;
    }
    let mut sequences = peer.remote_sequenced_sequence.lock();
    let current = sequences.entry(channel_id).or_insert(0);
    let is_new = relative_sequence(sequence, *current) > 0;
    if is_new {
        *current = sequence;
    }
    Some((*current, is_new))
}

fn build_reliable_sequenced_ack(connection_number: u8, channel_id: u8, sequence: u16) -> [u8; 4] {
    let mut packet = [0; LITENETLIB_CHANNELED_HEADER_SIZE];
    packet[0] = PacketProperty::Ack as u8 | (connection_number << 5);
    packet[1..3].copy_from_slice(&sequence.to_le_bytes());
    packet[3] = channel_id;
    packet
}

fn build_ack_packet(
    connection_number: u8,
    channel_id: u8,
    window_start: u16,
    bits: &[u8],
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(4 + bits.len());
    packet.push(PacketProperty::Ack as u8 | (connection_number << 5));
    packet.extend_from_slice(&window_start.to_le_bytes());
    packet.push(channel_id);
    packet.extend_from_slice(bits);
    packet
}

const NAT_INTRODUCE_REQUEST_HASH: u64 =
    fnv1_64("LiteNetLib.NatPunchModule+NatIntroduceRequestPacket");
const NAT_INTRODUCE_RESPONSE_HASH: u64 =
    fnv1_64("LiteNetLib.NatPunchModule+NatIntroduceResponsePacket");

const fn fnv1_64(text: &str) -> u64 {
    let bytes = text.as_bytes();
    let mut hash = 14_695_981_039_346_656_037u64;
    let mut index = 0usize;
    while index < bytes.len() {
        hash ^= bytes[index] as u64;
        hash = hash.wrapping_mul(1_099_511_628_211u64);
        index += 1;
    }
    hash
}

fn parse_nat_introduce_request(bytes: &[u8]) -> Option<(SocketAddr, String)> {
    if bytes.len() < 8 {
        return None;
    }
    let hash = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    if hash != NAT_INTRODUCE_REQUEST_HASH {
        return None;
    }
    let mut position = 8usize;
    let local_addr = read_litenet_endpoint(bytes, &mut position)?;
    let token = read_litenet_string(bytes, &mut position)?;
    Some((local_addr, token))
}

fn build_nat_introduce_response(
    internal: SocketAddr,
    external: SocketAddr,
    token: &str,
    prediction_count: u8,
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(1 + 8 + 2 * 19 + token.len() + 2);
    packet.push(PacketProperty::NatMessage as u8);
    packet.extend_from_slice(&NAT_INTRODUCE_RESPONSE_HASH.to_le_bytes());
    write_litenet_endpoint(&mut packet, internal);
    write_litenet_endpoint(&mut packet, external);
    write_litenet_string(&mut packet, token);
    // Current LiteNetLib appends NatIntroduceResponsePacket.PredictionCount.
    packet.push(prediction_count);
    packet
}

fn read_litenet_endpoint(bytes: &[u8], position: &mut usize) -> Option<SocketAddr> {
    let family = *bytes.get(*position)?;
    *position += 1;
    match family {
        0 => {
            let octets: [u8; 4] = bytes.get(*position..*position + 4)?.try_into().ok()?;
            *position += 4;
            let port = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?);
            *position += 2;
            Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(octets)), port))
        }
        1 => {
            let octets: [u8; 16] = bytes.get(*position..*position + 16)?.try_into().ok()?;
            *position += 16;
            let port = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?);
            *position += 2;
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        _ => None,
    }
}

fn write_litenet_endpoint(packet: &mut Vec<u8>, endpoint: SocketAddr) {
    // Dual-stack receives map IPv4 peers to IPv6; advertise their actual family so
    // clients with separate IPv4 and IPv6-only sockets choose the IPv4 send socket.
    match endpoint.ip().to_canonical() {
        IpAddr::V4(addr) => {
            packet.push(0);
            packet.extend_from_slice(&addr.octets());
        }
        IpAddr::V6(addr) => {
            packet.push(1);
            packet.extend_from_slice(&addr.octets());
        }
    }
    packet.extend_from_slice(&endpoint.port().to_le_bytes());
}

fn read_litenet_string(bytes: &[u8], position: &mut usize) -> Option<String> {
    let size = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?) as usize;
    *position += 2;
    if size == 0 {
        return Some(String::new());
    }
    let len = size.checked_sub(1)?;
    let raw = bytes.get(*position..*position + len)?;
    *position += len;
    std::str::from_utf8(raw).ok().map(str::to_owned)
}

fn write_litenet_string(packet: &mut Vec<u8>, value: &str) {
    if value.is_empty() {
        packet.extend_from_slice(&0u16.to_le_bytes());
        return;
    }
    let bytes = value.as_bytes();
    let len_plus = (bytes.len() + 1).min(u16::MAX as usize) as u16;
    packet.extend_from_slice(&len_plus.to_le_bytes());
    packet.extend_from_slice(&bytes[..len_plus as usize - 1]);
}

async fn send_pong(
    handle: &TransportHandle,
    remote_addr: SocketAddr,
    connection_number: u8,
    sequence: u16,
) -> Result<()> {
    let mut writer = NetWriter::with_capacity(11);
    writer.put_u8(PacketProperty::Pong as u8 | (connection_number << 5));
    writer.put_u16(sequence);
    writer.put_i64(dotnet_utc_ticks());
    handle
        .send_control_reply(writer.as_slice(), remote_addr)
        .await
}

fn build_ping_packet(connection_number: u8, sequence: u16) -> Vec<u8> {
    let mut writer = NetWriter::with_capacity(3);
    writer.put_u8(PacketProperty::Ping as u8 | (connection_number << 5));
    writer.put_u16(sequence);
    writer.into_vec()
}

async fn send_mtu_ok(
    handle: &TransportHandle,
    remote_addr: SocketAddr,
    mtu_check_packet: &[u8],
) -> Result<()> {
    if mtu_check_packet.is_empty() {
        return Ok(());
    }
    let mut packet = mtu_check_packet.to_vec();
    packet[0] = (packet[0] & 0xe0) | PacketProperty::MtuOk as u8;
    handle.send_control_reply(&packet, remote_addr).await
}

// The complete wrapper is checked before any entry can modify connection state.
async fn process_merged_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    bytes: &[u8],
    peer: &Arc<PeerState>,
) -> Result<()> {
    if !is_well_formed_merged(bytes) {
        return Ok(());
    }
    let mut entries = &bytes[1..];
    while !entries.is_empty() && !peer.read_gate.is_closed() {
        let size = usize::from(u16::from_le_bytes([entries[0], entries[1]]));
        let packet = &entries[2..2 + size];
        entries = &entries[2 + size..];
        if !is_nested_merged_packet(packet)
            && !dispatch_server_info(handle, tx, remote_addr, packet)?
        {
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

fn is_nested_merged_packet(bytes: &[u8]) -> bool {
    bytes.first().is_some_and(|header| {
        matches!(
            PacketProperty::from_byte(*header),
            Some(PacketProperty::Merged | PacketProperty::CompactMerged)
        )
    })
}

fn is_well_formed_merged(bytes: &[u8]) -> bool {
    let mut position = 1usize;
    let mut valid_packets = 0usize;
    while position < bytes.len() {
        if bytes.len() - position < 2 {
            return false;
        }
        let size = u16::from_le_bytes([bytes[position], bytes[position + 1]]) as usize;
        position += 2;
        if size == 0 || size > bytes.len() - position {
            return false;
        }
        let packet = &bytes[position..position + size];
        if !is_nested_merged_packet(packet) {
            if !is_valid_merged_packet(packet) {
                return false;
            }
            valid_packets += 1;
        }
        position += size;
    }
    valid_packets > 0
}

enum CompactEntry<'a> {
    Raw(&'a [u8]),
    Unreliable(u8, &'a [u8]),
}

fn next_compact_entry<'a>(entries: &mut &'a [u8]) -> Option<CompactEntry<'a>> {
    let (&tag, tail) = entries.split_first()?;
    let (len, rest) = if tag & COMPACT_LONG_LENGTH_FLAG != 0 {
        let (length, rest) = tail.split_at_checked(2)?;
        let len = usize::from(u16::from_le_bytes([length[0], length[1]]));
        if len <= u8::MAX as usize {
            return None;
        }
        (len, rest)
    } else {
        let (&len, rest) = tail.split_first()?;
        (usize::from(len), rest)
    };
    let (payload, rest) = rest.split_at_checked(len)?;
    let channel = tag & COMPACT_CHANNEL_MASK;
    let entry = if tag & COMPACT_RAW_PACKET_FLAG != 0 {
        if channel != 0 || compact_raw_entry(payload).is_none() {
            return None;
        }
        CompactEntry::Raw(payload)
    } else {
        CompactEntry::Unreliable(channel, payload)
    };
    *entries = rest;
    Some(entry)
}

fn is_well_formed_compact_merged(bytes: &[u8]) -> bool {
    let Some(mut entries) = bytes.get(1..).filter(|tail| !tail.is_empty()) else {
        return false;
    };
    while !entries.is_empty() {
        if next_compact_entry(&mut entries).is_none() {
            return false;
        }
    }
    true
}

fn is_valid_ack_packet(bytes: &[u8]) -> bool {
    if bytes.len() < LITENETLIB_CHANNELED_HEADER_SIZE {
        return false;
    }
    let channel_id = bytes[3];
    let sequenced = channel_id % 4 == DeliveryMethod::ReliableSequenced as u8;
    let expected_size = if sequenced {
        LITENETLIB_CHANNELED_HEADER_SIZE
    } else {
        LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2
    };
    bytes.len() == expected_size && u16::from_le_bytes([bytes[1], bytes[2]]) < MAX_SEQUENCE
}

fn is_valid_ping(bytes: &[u8]) -> bool {
    bytes.len() == 3
}

fn is_valid_pong(bytes: &[u8]) -> bool {
    bytes.len() == 11
}

fn is_valid_mtu_check(bytes: &[u8], connection_number: u8) -> bool {
    let Some(&size) = LITENETLIB_MTU_STEPS
        .iter()
        .find(|&&size| bytes.len() == size)
    else {
        return false;
    };
    bytes[0] == (PacketProperty::MtuCheck as u8 | (connection_number << 5))
        && bytes[1..5] == (size as i32).to_le_bytes()
        && bytes[13..size - 4].iter().all(|&byte| byte == 0)
        && bytes[size - 4..] == (size as i32).to_le_bytes()
}

async fn process_compact_merged_packet(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    remote_addr: SocketAddr,
    connection_number: u8,
    bytes: &[u8],
    peer: &Arc<PeerState>,
) -> Result<()> {
    if !matches_connection(handle, peer, connection_number) || !is_well_formed_compact_merged(bytes)
    {
        return Ok(());
    }
    let mut entries = &bytes[1..];
    while !peer.read_gate.is_closed() {
        match next_compact_entry(&mut entries) {
            Some(CompactEntry::Raw(packet)) => {
                dispatch_inner_wire_frame(handle, tx, remote_addr, packet, peer).await?
            }
            Some(CompactEntry::Unreliable(channel, payload)) => {
                dispatch_message(handle, tx, peer, MessageFrame::unreliable(channel, payload))
                    .await?
            }
            None => break,
        }
    }
    Ok(())
}

fn is_valid_merged_packet(bytes: &[u8]) -> bool {
    let Some(property) = bytes
        .first()
        .and_then(|header| PacketProperty::from_byte(*header))
    else {
        return false;
    };
    let header_size = match property {
        PacketProperty::Unreliable => 2,
        PacketProperty::Channeled | PacketProperty::Ack => 4,
        PacketProperty::Ping => 3,
        PacketProperty::Pong => 11,
        PacketProperty::ConnectRequest => 18,
        PacketProperty::ConnectAccept => 15,
        PacketProperty::Disconnect => 9,
        _ => 1,
    };
    bytes.len() >= header_size
}

async fn timeout_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let mut tick = time::interval(Duration::from_millis(200).min(handle.disconnect_timeout));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut cursor = 0u32;
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        tokio::select! {
            _ = &mut stopping => break,
            _ = tick.tick() => {}
        }
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        let now = Instant::now();
        handle
            .pending_requests
            .lock()
            .retain(|_, request| request.expires_at > now);
        handle.pre_auth_limiter.lock().cleanup(now);
        let end = handle.timeout_scan_end.load(Ordering::Relaxed) as u32;
        for _ in 0..TIMEOUT_SCAN_BUDGET.min(end) {
            let peer_id = cursor as PeerId;
            cursor += 1;
            if cursor == end {
                cursor = 0;
            }
            let expired = handle.peers.get(&peer_id).is_some_and(|peer| {
                now.duration_since(*peer.last_seen.lock()) > handle.disconnect_timeout
            });
            if !expired {
                continue;
            }
            let lifecycle_senders = handle.lifecycle_senders();
            let disconnect_tx = lifecycle_senders
                .as_ref()
                .map_or(&tx, |senders| &senders.disconnects);
            let permit = match disconnect_tx.try_reserve() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Full(())) => continue,
                Err(mpsc::error::TrySendError::Closed(())) => return,
            };
            let retired = {
                let _allocation = handle.peer_allocation.lock();
                // Queue backpressure may have delayed this timeout. Recheck liveness
                // and generation (a recycled ID has a fresh timestamp) before removal.
                if !handle.peers.get(&peer_id).is_some_and(|peer| {
                    Instant::now().duration_since(*peer.last_seen.lock())
                        > handle.disconnect_timeout
                }) {
                    continue;
                }
                handle.peers.remove(&peer_id).map(|(_, peer)| {
                    peer.read_gate.close_admission();
                    handle.by_addr.remove(&peer.addr);
                    handle.retire_peer_id(peer_id);
                    peer
                })
            };
            if let Some(peer) = retired {
                peer.clear_ordered_reorder();
                permit.send(ServerEvent::PeerDisconnected {
                    peer: peer_id,
                    session: PeerSession {
                        peer: peer_id,
                        state: peer,
                    },
                    reason: DisconnectReason::Timeout,
                });
            }
        }
    }
}

/// Fill reliable send windows and flush pending ACKs.
///
/// This is the only reliable path that has to run fast: a peer can move at most
/// `DEFAULT_WINDOW_SIZE` messages per channel per pass, so the pass interval *is* the
/// reliable throughput ceiling. Everything that does not need millisecond resolution
/// (retransmits, keepalive pings) lives in `reliable_maintenance_loop` instead, so this loop
/// no longer has to touch peers that have nothing to send.
async fn reliable_dispatch_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let mut tick = time::interval(RELIABLE_DISPATCH_INTERVAL);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut builder = MergedDatagramBuilder::new();
    // Reuse the snapshot and per-peer scratch allocations across passes. Only retain strong peer
    // references for peers that currently have work; the map scan itself keeps its guards short-lived.
    let mut peers: Vec<(PeerId, Arc<PeerState>)> = Vec::new();
    let mut built_acks: Vec<Vec<u8>> = Vec::new();
    let mut newly_queued: Vec<(u8, OutgoingReliable)> = Vec::new();
    let mut active_last_pass = true;
    while !handle.shutdown.load(Ordering::Relaxed) {
        if active_last_pass
            || handle
                .reliable_dispatch_wake
                .dirty
                .swap(false, Ordering::AcqRel)
        {
            tick.tick().await;
        } else {
            let notified = handle.reliable_dispatch_wake.notify.notified();
            if handle
                .reliable_dispatch_wake
                .dirty
                .swap(false, Ordering::AcqRel)
            {
                tick.reset();
            } else {
                tokio::select! {
                    _ = notified => {
                        handle.reliable_dispatch_wake.dirty.store(false, Ordering::Release);
                        tick.reset();
                    }
                    _ = time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .reliable_dispatch_passes
                .fetch_add(1, Ordering::Relaxed);
        }

        // Do not retain DashMap references while invoking realtime callbacks or looking the
        // peer up again: a pending removal writer could otherwise deadlock on the same shard.
        snapshot_active_peers(&handle.peers, &mut peers);
        active_last_pass = !peers.is_empty();
        for (peer_id, peer_state) in peers.iter() {
            let peer_id = *peer_id;
            if peer_state.ordered_reorder_active.load(Ordering::Acquire) {
                match drain_ordered_peer(
                    &handle,
                    &tx,
                    peer_id,
                    peer_state,
                    MAX_ORDERED_DRAIN_PER_PEER_PER_PASS,
                ) {
                    Ok(_) => {}
                    Err(TransportError::EventChannelClosed) => {
                        // Preserve this live session and its bounded ordered backlog. Closing
                        // one route must not invalidate read leases and sends for other routes.
                    }
                    Err(TransportError::InvalidFragment(_)) => {
                        let session = PeerSession {
                            peer: peer_id,
                            state: peer_state.clone(),
                        };
                        if let Err(err) = handle.reject_fragment_session(&tx, &session).await {
                            warn!("ordered receive drain rejection failed: {err}");
                        }
                    }
                    Err(err) => warn!("ordered receive drain failed: {err}"),
                }
            }
            if !peer_state.reliable_active.load(Ordering::Acquire) {
                continue;
            }
            let Some(_send_turn) = try_peer_send_turn(peer_state) else {
                continue;
            };
            if handle.extended_statistics_enabled() {
                handle
                    .stats
                    .reliable_peers_visited
                    .fetch_add(1, Ordering::Relaxed);
            }
            let addr = peer_state.addr;
            let connection_number = peer_state.connection_number;
            builder.reset(
                connection_number,
                peer_state.confirmed_mtu.load(Ordering::Relaxed),
            );
            if !retry_peer_datagrams(peer_state, &handle, addr) {
                continue;
            }

            // 1. Release ACKs that have new bits. Unchanged windows are skipped entirely, so a
            //    quiet channel costs one bool check instead of a packet rebuild.
            {
                built_acks.clear();
                let mut acks = peer_state.outgoing_acks.lock();
                acks.retain(|channel_id, ack| {
                    if !ack.dirty {
                        return true;
                    }
                    ack.dirty = false;
                    built_acks.push(build_ack_packet(
                        connection_number,
                        *channel_id,
                        ack.window_start,
                        &ack.bits,
                    ));
                    true
                });
                drop(acks);
                for packet in built_acks.drain(..) {
                    builder.push(&packet);
                }
            }

            // 2. Move queued payloads into the free part of each channel's send window. Window
            // occupancy is a deque length, so this is O(channels) rather than a per-pass
            // HashMap built by walking every in-flight packet of the peer.
            newly_queued.clear();
            {
                let pending = peer_state.pending_reliable.lock();
                let mut outgoing = peer_state.outgoing_reliable.lock();
                // Keep the datagram batch in one-to-one correspondence with tracked in-flight
                // packets. Without an aggregate budget, 128 slots from every channel could be
                // moved here before record_pending_reliable evicts past its per-peer cap.
                let mut remaining = MAX_PENDING_RELIABLE_PER_PEER
                    .saturating_sub(peer_state.pending_total.load(Ordering::Relaxed));
                for (channel_id, queue) in outgoing.iter_mut() {
                    if remaining == 0 {
                        break;
                    }
                    let next_sequence = peer_state
                        .next_reliable_sequence
                        .lock()
                        .get(channel_id)
                        .copied()
                        .unwrap_or(0);
                    let empty = VecDeque::new();
                    let in_flight = pending.get(channel_id).unwrap_or(&empty);
                    let capacity = reliable_window_capacity(
                        next_sequence,
                        in_flight.front().map(|item| item.sequence),
                    );
                    if capacity == 0 && !queue.is_empty() && handle.extended_statistics_enabled() {
                        handle
                            .stats
                            .reliable_window_stalls
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let count = capacity.min(queue.len()).min(remaining);
                    remaining = remaining.saturating_sub(count);
                    newly_queued.extend(queue.drain(..count).map(|payload| (*channel_id, payload)));
                }
            }

            if !newly_queued.is_empty() {
                let released_bytes = newly_queued
                    .iter()
                    .map(|(_, payload)| payload.payload.len())
                    .sum::<usize>();
                peer_state
                    .queued_reliable_bytes
                    .fetch_sub(released_bytes, Ordering::Relaxed);
                peer_state
                    .queued_reliable_packets
                    .fetch_sub(newly_queued.len(), Ordering::Relaxed);
                for (channel_id, payload) in newly_queued.drain(..) {
                    let built = build_queued_reliable_packet(peer_state, channel_id, payload);
                    let completion_generation = built.completion_generation;
                    record_pending_reliable_at_generation(
                        peer_state,
                        channel_id,
                        built.sequence,
                        built.bytes,
                        completion_generation,
                        Some(&handle.stats),
                        |bytes| builder.push_with_generation(bytes, completion_generation),
                    );
                }
            }

            // 3. Nothing queued and nothing in flight: stop being visited.
            if peer_state
                .outgoing_reliable
                .lock()
                .values()
                .all(|queue| queue.is_empty())
                && peer_state.pending_total.load(Ordering::Relaxed) == 0
            {
                peer_state.refresh_reliable_active();
            }

            // A single UDP send must not park the global dispatcher. Preserve unsent datagrams
            // on this peer and let later peers progress; the next pass retries this peer first.
            builder.flush_for_peer(peer_state, &handle, addr);
        }
    }
}

/// Copy only peers with dispatchable work. DashMap guards are dropped before this returns,
/// so callers can safely invoke callbacks and perform further peer-map lookups.
fn snapshot_active_peers(
    peers: &DashMap<PeerId, Arc<PeerState>>,
    snapshot: &mut Vec<(PeerId, Arc<PeerState>)>,
) {
    snapshot.clear();
    for peer in peers.iter() {
        let state = peer.value();
        if state.ordered_reorder_active.load(Ordering::Acquire)
            || state.reliable_active.load(Ordering::Acquire)
        {
            snapshot.push((*peer.key(), Arc::clone(state)));
        }
    }
}

/// Retransmit overdue reliable packets and emit keepalive pings. Both are coarse-grained by
/// nature (150 ms and 1500 ms), so keeping them out of the dispatch loop is what allows that
/// loop to run at 2 ms without also re-walking every in-flight packet 500 times a second.
async fn reliable_maintenance_loop(handle: TransportHandle) {
    let mut retransmit_tick = time::interval(RELIABLE_MAINTENANCE_INTERVAL);
    retransmit_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut ping_tick = time::interval_at(
        time::Instant::now() + handle.ping_interval,
        handle.ping_interval,
    );
    ping_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut builder = MergedDatagramBuilder::new();
    let mut retransmits: Vec<(Vec<u8>, u64)> = Vec::new();
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        let ping_due = tokio::select! {
            _ = &mut stopping => break,
            _ = ping_tick.tick() => true,
            _ = retransmit_tick.tick() => false,
        };
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        if ping_due {
            send_keepalive_pings(&handle, &mut builder);
            continue;
        }
        let now = Instant::now();

        for peer in handle.peers.iter() {
            let addr = peer.addr;
            let connection_number = peer.connection_number;
            // Hold the state lock through the nonblocking send so a response cannot replace the
            // pending token between preparation and send bookkeeping.
            if handle.discover_mtu {
                let _ = try_send_mtu_probe(
                    &mut peer.mtu_probe.lock(),
                    now,
                    connection_number,
                    |probe| handle.try_send_raw_to(probe, addr),
                );
            }
            builder.reset(
                connection_number,
                peer.confirmed_mtu.load(Ordering::Relaxed),
            );
            let Some(_send_turn) = try_peer_send_turn(&peer) else {
                continue;
            };
            if !retry_peer_datagrams(&peer, &handle, addr) {
                continue;
            }

            if peer.reliable_active.load(Ordering::Acquire) {
                retransmits.clear();
                let mut pending = peer.pending_reliable.lock();
                for queue in pending.values_mut() {
                    for item in queue.iter_mut() {
                        if now.duration_since(item.last_sent) >= RELIABLE_RETRANSMIT_AFTER {
                            item.last_sent = now;
                            retransmits.push((item.bytes.clone(), item.completion_generation));
                        }
                    }
                }
                drop(pending);
                if !retransmits.is_empty() {
                    if handle.extended_statistics_enabled() {
                        handle
                            .stats
                            .reliable_retransmits
                            .fetch_add(retransmits.len() as u64, Ordering::Relaxed);
                    }
                    for (bytes, generation) in retransmits.drain(..) {
                        builder.push_with_generation(&bytes, generation);
                    }
                }
            }

            builder.flush_for_peer(&peer, &handle, addr);
        }
    }
}

fn send_keepalive_pings(handle: &TransportHandle, builder: &mut MergedDatagramBuilder) {
    for peer in handle.peers.iter() {
        let addr = peer.addr;
        let Some(_send_turn) = try_peer_send_turn(&peer) else {
            continue;
        };
        if !retry_peer_datagrams(&peer, handle, addr) {
            continue;
        }
        let sequence = peer.next_ping_sequence.fetch_add(1, Ordering::Relaxed);
        let packet = build_ping_packet(peer.connection_number, sequence);
        builder.reset(
            peer.connection_number,
            peer.confirmed_mtu.load(Ordering::Relaxed),
        );
        builder.push(&packet);
        builder.flush_for_peer(&peer, handle, addr);
    }
}

#[derive(Debug)]
struct StagedDatagram {
    bytes: Vec<u8>,
    // ACKs and keepalives have no reliable admission to wait for.
    oldest_generation: u64,
}

impl StagedDatagram {
    // A socket refusal retained this datagram across send turns. Its reliable frames
    // now start a fresh ACK interval. Previously sent frames keep their own deadlines.
    fn record_socket_recovery(&self, peer: &PeerState) {
        if self.oldest_generation == u64::MAX {
            return;
        }
        let sent_at = Instant::now();
        let mut pending = peer.pending_reliable.lock();
        let mut mark = |frame: &[u8]| {
            let Some(([tag, lo, hi, channel], _)) = frame.split_first_chunk::<4>() else {
                return;
            };
            if PacketProperty::from_byte(*tag) == Some(PacketProperty::Channeled) {
                let sequence = u16::from_le_bytes([*lo, *hi]);
                if let Some(item) = pending
                    .get_mut(channel)
                    .and_then(|queue| queue.iter_mut().find(|item| item.sequence == sequence))
                {
                    item.last_sent = sent_at;
                }
            }
        };
        // The local reliable builder emits either one bare packet or classic Merged.
        if self
            .bytes
            .first()
            .and_then(|b| PacketProperty::from_byte(*b))
            == Some(PacketProperty::Merged)
        {
            let mut entries = &self.bytes[1..];
            while let Some((size, rest)) = entries.split_first_chunk::<2>() {
                let Some((frame, tail)) =
                    rest.split_at_checked(usize::from(u16::from_le_bytes(*size)))
                else {
                    break;
                };
                mark(frame);
                entries = tail;
            }
        } else {
            mark(&self.bytes);
        }
    }
}

/// Accumulates one peer's packets into MTU-sized merged datagrams, reusing its buffers across
/// peers and passes. The previous code allocated a `Vec` per packet, then copied every packet
/// a second time into a global regroup `HashMap`, then allocated a third time while framing.
struct MergedDatagramBuilder {
    oldest_generation: u64,
    mtu: usize,
    connection_number: u8,
    current: Vec<u8>,
    datagrams: Vec<StagedDatagram>,
    count: usize,
}

impl MergedDatagramBuilder {
    fn new() -> Self {
        Self {
            oldest_generation: u64::MAX,
            mtu: LITENETLIB_INITIAL_MTU,
            connection_number: 0,
            current: Vec::with_capacity(MAX_MERGED_PACKET_SIZE),
            datagrams: Vec::new(),
            count: 0,
        }
    }

    fn reset(&mut self, connection_number: u8, mtu: usize) {
        self.oldest_generation = u64::MAX;
        self.mtu = mtu;
        self.connection_number = connection_number;
        self.current.clear();
        self.datagrams.clear();
        self.count = 0;
    }

    fn start_datagram(&mut self) {
        self.current.clear();
        self.current
            .push(PacketProperty::Merged as u8 | (self.connection_number << 5));
        self.count = 0;
    }

    fn push(&mut self, packet: &[u8]) {
        self.push_with_generation(packet, u64::MAX);
    }

    fn push_with_generation(&mut self, packet: &[u8], generation: u64) {
        let framed_len = 2 + packet.len();
        if self.count > 0 && self.current.len() + framed_len > self.mtu {
            self.seal_datagram();
        }
        if framed_len + 1 > self.mtu {
            // A single packet that cannot fit alongside others travels on its own.
            if self.count > 0 {
                self.seal_datagram();
            }
            self.datagrams.push(StagedDatagram {
                bytes: packet.to_vec(),
                oldest_generation: generation,
            });
            return;
        }
        if self.count == 0 && self.current.is_empty() {
            self.start_datagram();
        }
        self.oldest_generation = self.oldest_generation.min(generation);
        self.current
            .extend_from_slice(&(packet.len() as u16).to_le_bytes());
        self.current.extend_from_slice(packet);
        self.count += 1;
    }

    /// Move the in-progress datagram aside, unwrapping the single-packet case exactly as
    /// `unpack_single_merged_packet` did.
    fn seal_datagram(&mut self) {
        if self.count == 0 {
            return;
        }
        let bytes = if self.count == 1 {
            let bytes = unpack_single_merged_packet(&self.current);
            self.current.clear();
            bytes
        } else {
            std::mem::replace(&mut self.current, Vec::with_capacity(self.mtu))
        };
        self.datagrams.push(StagedDatagram {
            bytes,
            oldest_generation: self.oldest_generation,
        });
        self.oldest_generation = u64::MAX;
        self.count = 0;
    }

    fn flush_for_peer(
        &mut self,
        peer: &PeerState,
        handle: &TransportHandle,
        addr: SocketAddr,
    ) -> bool {
        self.seal_datagram();
        if !self.datagrams.is_empty() {
            append_pending_datagrams(peer, self.datagrams.drain(..));
        }
        let sent_all = peer_send_turn(peer, |datagram| {
            handle.try_send_raw_to(&datagram.bytes, addr)
        });
        if !sent_all {
            peer.mark_reliable_active();
        }
        sent_all
    }

    #[cfg(test)]
    fn flush_with(&mut self, peer: &PeerState, mut try_send: impl FnMut(&[u8]) -> bool) -> bool {
        self.seal_datagram();
        append_pending_datagrams(peer, self.datagrams.drain(..));
        peer_send_turn(peer, |datagram| Ok(try_send(&datagram.bytes)))
    }
}

/// Attempt a peer's queued UDP datagrams without waiting for socket writability. A WouldBlock
/// leaves the entire unsent suffix queued for its next fair turn; permanent socket errors retain
/// the historical drop behavior because UDP cannot be partially sent.
fn retry_peer_datagrams(peer: &PeerState, handle: &TransportHandle, addr: SocketAddr) -> bool {
    peer_send_turn(peer, |datagram| {
        let sent = handle.try_send_raw_to(&datagram.bytes, addr)?;
        if sent {
            datagram.record_socket_recovery(peer);
        }
        Ok(sent)
    })
}

fn append_pending_datagrams(peer: &PeerState, datagrams: impl IntoIterator<Item = StagedDatagram>) {
    let mut pending = peer.pending_datagrams.lock();
    let mut bytes = peer.pending_datagram_bytes.load(Ordering::Relaxed);
    for datagram in datagrams {
        if pending.len() >= MAX_PENDING_DATAGRAMS_PER_PEER
            || bytes.saturating_add(datagram.bytes.len()) > MAX_PENDING_DATAGRAM_BYTES_PER_PEER
        {
            // Reliable payloads have a retransmit copy in pending_reliable. Preserve the
            // existing FIFO and shed only newly built transmissions under exceptional pressure.
            continue;
        }
        bytes += datagram.bytes.len();
        pending.push_back(datagram);
    }
    peer.pending_datagram_bytes.store(bytes, Ordering::Relaxed);
}

fn try_peer_send_turn(peer: &PeerState) -> Option<parking_lot::MutexGuard<'_, ()>> {
    peer.reliable_send_turn.try_lock()
}

fn peer_send_turn(
    peer: &PeerState,
    mut try_send: impl FnMut(&StagedDatagram) -> Result<bool>,
) -> bool {
    let mut pending = peer.pending_datagrams.lock();
    while let Some(datagram) = pending.front() {
        match try_send(datagram) {
            Ok(true) | Err(_) => {
                if let Some(datagram) = pending.pop_front() {
                    let _ = peer.pending_datagram_bytes.try_update(
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                        |bytes| Some(bytes.saturating_sub(datagram.bytes.len())),
                    );
                }
            }
            Ok(false) => return false,
        }
    }
    true
}

/// Compare LiteNetLib sequence numbers across the wrapping sequence space.
pub fn relative_sequence(seq: u16, expected: u16) -> i32 {
    let seq = seq as i32;
    let expected = expected as i32;
    let diff = seq - expected;
    if diff <= -((MAX_SEQUENCE / 2) as i32) {
        diff + MAX_SEQUENCE as i32
    } else if diff >= (MAX_SEQUENCE / 2) as i32 {
        diff - MAX_SEQUENCE as i32
    } else {
        diff
    }
}

/// LiteNetLib connection and pong timestamps use .NET UTC ticks.
pub fn dotnet_utc_ticks() -> i64 {
    const TICKS_AT_UNIX_EPOCH: i64 = 621_355_968_000_000_000;
    let unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    TICKS_AT_UNIX_EPOCH + unix.as_secs() as i64 * 10_000_000 + (unix.subsec_nanos() / 100) as i64
}

pub fn any_addr(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port)
}

pub fn channel_name(channel: u8) -> &'static str {
    match channel {
        channels::AUTH_IDENTITY => "AuthIdentity",
        channels::META_DATA => "MetaData",
        channels::DISCONNECTION => "Disconnection",
        channels::VOICE => "Voice",
        channels::PLAYER_AVATAR_HIGH => "PlayerAvatarHigh",
        channels::CHAT => "Chat",
        channels::ADMIN => "Admin",
        _ => "Unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reliable_channel_idle_covers_queued_inflight_and_staged_packets() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        // Assemble state without races from background dispatch, as in queue-depth tests.
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        let session = handle.peer_session(peer.id).unwrap();
        let channel = channels::DISCONNECTION;
        let delivery = DeliveryMethod::ReliableOrdered;
        let channel_id = DeliveryMethod::channel_id(channel, delivery);
        assert!(handle.reliable_channel_idle(&session, channel, delivery));
        assert!(handle.reliable_idle(&session));
        enqueue_reliable_payload(&peer, channel, delivery, &[7]);
        assert!(!handle.reliable_channel_idle(&session, channel, delivery));
        assert!(!handle.reliable_idle(&session));
        assert!(handle.reliable_channel_idle(&session, channels::CHAT, delivery));
        let turn = try_peer_send_turn(&peer).unwrap();
        let queued = peer
            .outgoing_reliable
            .lock()
            .get_mut(&channel_id)
            .unwrap()
            .pop_front()
            .unwrap();
        // This is the real dispatch gap: the outgoing queue is empty but the packet is local.
        assert!(!handle.reliable_channel_idle(&session, channel, delivery));
        assert!(!handle.reliable_idle(&session));
        let built = build_queued_reliable_packet(&peer, channel_id, queued);
        let sequence = built.sequence;
        record_pending_reliable(&peer, channel_id, sequence, built.bytes, None);
        drop(turn);
        assert!(!handle.reliable_channel_idle(&session, channel, delivery));
        assert!(!handle.reliable_idle(&session));
        let mut bits = vec![0; 17];
        let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
        bits[bit / 8] |= 1 << (bit % 8);
        process_ack(
            &peer,
            &build_ack_packet(peer.connection_number, channel_id, 0, &bits),
            None,
        );
        assert!(handle.reliable_channel_idle(&session, channel, delivery));
        assert!(handle.reliable_idle(&session));
        let ownership_channel = channels::REMOVE_CURRENT_OWNER_REQUEST;
        let ownership_id = DeliveryMethod::channel_id(ownership_channel, delivery);
        enqueue_reliable_payload(&peer, ownership_channel, delivery, &[8]);
        assert!(handle.reliable_channel_idle(&session, channel, delivery));
        assert!(
            !handle.reliable_idle(&session),
            "another reliable channel is still queued"
        );
        let ownership = peer
            .outgoing_reliable
            .lock()
            .get_mut(&ownership_id)
            .unwrap()
            .pop_front()
            .unwrap();
        let ownership = build_queued_reliable_packet(&peer, ownership_id, ownership);
        let ownership_sequence = ownership.sequence;
        record_pending_reliable(
            &peer,
            ownership_id,
            ownership_sequence,
            ownership.bytes,
            None,
        );
        assert!(handle.reliable_channel_idle(&session, channel, delivery));
        assert!(
            !handle.reliable_idle(&session),
            "another reliable channel still awaits ACK"
        );
        let mut ownership_bits = vec![0; 17];
        let ownership_bit = ownership_sequence as usize % DEFAULT_WINDOW_SIZE;
        ownership_bits[ownership_bit / 8] |= 1 << (ownership_bit % 8);
        process_ack(
            &peer,
            &build_ack_packet(peer.connection_number, ownership_id, 0, &ownership_bits),
            None,
        );
        assert!(handle.reliable_idle(&session));
        peer.pending_datagrams.lock().push_back(StagedDatagram {
            bytes: vec![0],
            oldest_generation: u64::MAX,
        });
        assert!(!handle.reliable_channel_idle(&session, channel, delivery));
        assert!(!handle.reliable_idle(&session));
        assert!(!handle.reliable_channel_idle(&session, channels::CHAT, delivery));
        peer.pending_datagrams.lock().clear();
        let replacement = test_peer_state(peer.id);
        handle.peers.insert(peer.id, replacement.clone());
        assert!(handle.reliable_channel_idle(&session, channel, delivery));
        assert!(handle.reliable_idle(&session));
        let replacement_session = handle.peer_session(peer.id).unwrap();
        enqueue_reliable_payload(&replacement, channel, delivery, &[8]);
        assert!(!handle.reliable_channel_idle(&replacement_session, channel, delivery));
        replacement.read_gate.close_admission();
        let _turn = try_peer_send_turn(&replacement).unwrap();
        assert!(handle.reliable_channel_idle(&replacement_session, channel, delivery));
        assert!(handle.reliable_idle(&replacement_session));
    }

    #[tokio::test]
    async fn reliable_fence_waits_for_prior_packets_but_ignores_later_traffic() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let peer = test_peer_state(3);
        handle.peers.insert(peer.id, peer.clone());
        let session = handle.peer_session(peer.id).unwrap();
        let channel = channels::CHAT;
        let delivery = DeliveryMethod::ReliableOrdered;
        assert!(handle.queue_reliable_ordered_session(&session, channel, b"before"));
        let fence = handle.reliable_fence(&session).unwrap();
        assert!(!handle.reliable_idle_through(&session, fence));

        // Continuous later traffic receives newer generations and cannot hold this fence open.
        assert!(handle.queue_reliable_ordered_session(&session, channel, b"after-1"));
        assert!(handle.queue_reliable_ordered_session(&session, channel, b"after-2"));
        let channel_id = DeliveryMethod::channel_id(channel, delivery);
        let old = peer
            .outgoing_reliable
            .lock()
            .get_mut(&channel_id)
            .unwrap()
            .pop_front()
            .unwrap();
        let built = build_queued_reliable_packet(&peer, channel_id, old);
        let sequence = built.sequence;
        let generation = built.completion_generation;
        assert!(record_pending_reliable_at_generation(
            &peer,
            channel_id,
            sequence,
            built.bytes,
            generation,
            None,
            |_| {},
        ));
        let mut builder = MergedDatagramBuilder::new();
        builder.reset(peer.connection_number, 32);
        builder.push_with_generation(&[0xaa; 24], generation);
        // The later datagram shares the dispatch turn but can remain blocked after the retry.
        builder.push_with_generation(&[0xbb; 24], fence + 1);
        assert!(!builder.flush_with(&peer, |_| false));
        assert!(!handle.reliable_idle_through(&session, fence));

        let mut bits = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
        let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
        bits[bit / 8] |= 1 << (bit % 8);
        process_ack(
            &peer,
            &build_ack_packet(peer.connection_number, channel_id, 0, &bits),
            None,
        );
        assert!(
            !handle.reliable_idle_through(&session, fence),
            "a pre-fence retry staged in the socket backlog still holds the fence"
        );
        assert!(!peer_send_turn(&peer, |datagram| Ok(
            datagram.bytes[0] == 0xaa
        )));
        assert_eq!(peer.pending_datagrams.lock().len(), 1);
        assert!(
            handle.reliable_idle_through(&session, fence),
            "a later datagram from the same turn must not hold the older fence"
        );
        assert!(!handle.reliable_idle(&session));
    }

    #[test]
    fn blocked_peer_retains_reliable_and_ack_datagrams_without_stalling_next_peer() {
        let blocked = test_peer_state(1);
        let later = test_peer_state(2);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let built = build_queued_reliable_packet(
            &blocked,
            channel_id,
            OutgoingReliable {
                completion_generation: 0,
                payload: vec![0x5a],
                fragment: None,
            },
        );
        record_pending_reliable(
            &blocked,
            channel_id,
            built.sequence,
            built.bytes.clone(),
            None,
        );

        // Match dispatch's ACK collection: once encoded, the ACK is no longer dirty. The
        // datagram itself must remain queued until the kernel accepts it.
        queue_ack(&blocked, channel_id, 7);
        let ack_packet = {
            let mut acks = blocked.outgoing_acks.lock();
            let ack = acks.get_mut(&channel_id).unwrap();
            assert!(ack_bit(&ack.bits, 7));
            let packet = build_ack_packet(
                blocked.connection_number,
                channel_id,
                ack.window_start,
                &ack.bits,
            );
            ack.dirty = false;
            packet
        };

        let mut blocked_batch = MergedDatagramBuilder::new();
        blocked_batch.push(&built.bytes);
        blocked_batch.push(&ack_packet);
        let mut attempted = None;
        let _blocked_turn = try_peer_send_turn(&blocked).expect("first peer turn is free");
        assert!(!blocked_batch.flush_with(&blocked, |datagram| {
            attempted = Some(datagram.to_vec());
            false // deterministic kernel WouldBlock
        }));
        assert_eq!(blocked.pending_datagrams.lock().len(), 1);
        assert!(blocked.reliable_active.load(Ordering::Acquire));
        assert_eq!(
            blocked.pending_reliable.lock()[&channel_id][0].bytes,
            built.bytes
        );

        // The dispatcher can visit another peer immediately while the first peer remains
        // blocked. This is the head-of-line condition the old awaited flush could not pass.
        assert!(try_peer_send_turn(&blocked).is_none());
        let mut later_batch = MergedDatagramBuilder::new();
        later_batch.push(&[0x33]);
        let mut later_sent = false;
        let _later_turn = try_peer_send_turn(&later).expect("later peer has its own turn");
        assert!(later_batch.flush_with(&later, |_| {
            later_sent = true;
            true
        }));
        assert!(later_sent);

        // On the next fair turn, retry the exact retained datagram and then allow its reliable
        // packet to be retired by the matching ACK.
        drop(_blocked_turn);
        let _blocked_retry_turn = try_peer_send_turn(&blocked).expect("next peer turn is free");
        let mut retried = None;
        assert!(peer_send_turn(&blocked, |datagram| {
            retried = Some(datagram.bytes.clone());
            Ok(true)
        }));
        assert_eq!(retried, attempted);
        assert!(blocked.pending_datagrams.lock().is_empty());
        assert!(!blocked.outgoing_acks.lock()[&channel_id].dirty);

        let mut ack = build_ack_packet(
            blocked.connection_number,
            channel_id,
            built.sequence,
            &[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
        );
        // Keep only the bit for the sent sequence set.
        ack[4..].fill(0);
        ack[4 + (built.sequence as usize / 8)] |= 1 << (built.sequence % 8);
        process_ack(&blocked, &ack, None);
        assert_eq!(blocked.total_pending(), 0);
    }

    #[tokio::test]
    async fn reliable_retry_uses_the_socket_recovery_time_for_its_unsent_suffix() {
        let peer = test_peer_state(1);
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let addr = receiver.local_addr().unwrap();
        handle.wait_writable().await;
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let mut builder = MergedDatagramBuilder::new();
        builder.reset(0, 64);
        // Seq 0 represents an earlier packet still waiting for its ACK. The blocked suffix
        // contains two small reliable frames (in one datagram) and a bare reliable frame.
        for seq in 0..4u16 {
            let mut bytes = vec![PacketProperty::Channeled as u8, seq as u8, 0, channel_id];
            bytes.resize(if seq == 3 { 99 } else { 10 }, seq as u8);
            record_pending_reliable(&peer, channel_id, seq, bytes.clone(), None);
            if seq != 0 {
                builder.push_with_generation(&bytes, 1);
            }
        }
        handle.test_blocked_send_addrs.write().insert(addr);
        assert!(!builder.flush_for_peer(&peer, &handle, addr));
        assert_eq!(peer.pending_datagrams.lock().len(), 2);

        // Model a blocked socket for longer than the retry interval without a sleep.
        let expired = Instant::now() - 2 * RELIABLE_RETRANSMIT_AFTER;
        for item in peer.pending_reliable.lock().get_mut(&channel_id).unwrap() {
            item.last_sent = expired;
        }
        assert!(!retry_peer_datagrams(&peer, &handle, addr));
        handle.test_blocked_send_addrs.write().remove(&addr);
        let before_recovery = Instant::now();
        assert!(retry_peer_datagrams(&peer, &handle, addr));
        let mut wire = [0; 128];
        let received = receiver.recv(&mut wire).await.unwrap();
        assert_eq!(
            PacketProperty::from_byte(wire[0]),
            Some(PacketProperty::Merged)
        );
        assert_eq!(received, 25);
        let received = receiver.recv(&mut wire).await.unwrap();
        assert_eq!(received, 99);
        assert_eq!(wire[1], 3);

        let pending = peer.pending_reliable.lock();
        assert_eq!(pending[&channel_id][0].last_sent, expired);
        for item in pending[&channel_id].iter().skip(1) {
            assert!(
                item.last_sent >= before_recovery,
                "sequence {} was already overdue on its first successful socket send",
                item.sequence
            );
        }
    }

    #[tokio::test]
    async fn blocked_udp_send_preserves_dispatch_fairness_and_ack_delivery() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let client_a = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_b = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let addr_a = client_a.local_addr().unwrap();
        let addr_b = client_b.local_addr().unwrap();
        let peer_a = handle
            .accept(&ConnectionRequest {
                remote_addr: addr_a,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer_b = handle
            .accept(&ConnectionRequest {
                remote_addr: addr_b,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 2,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let state_a = handle.peers.get(&peer_a).unwrap().clone();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

        // Clear the two ConnectAccept packets before the actual dispatcher starts.
        let mut buf = vec![0; 65_535];
        for client in [&client_a, &client_b] {
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
                .await
                .expect("ConnectAccept timed out")
                .unwrap();
        }

        // This test-only fault injection makes try_send_to report WouldBlock for exactly one
        // peer while the real reliable dispatcher, maintenance loop, and UDP receive loops run.
        handle.test_blocked_send_addrs.write().insert(addr_a);
        handle
            .send(
                peer_a,
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                &[0x5a],
            )
            .await
            .unwrap();
        handle
            .send(
                peer_b,
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                &[0x6b],
            )
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut b_received = false;
        while Instant::now() < deadline && !b_received {
            if let Ok(Ok((len, _))) =
                tokio::time::timeout(Duration::from_millis(100), client_b.recv_from(&mut buf)).await
            {
                let mut seen = HashSet::new();
                let mut arrived = Vec::new();
                collect_reliable_sequences(&buf[..len], &mut seen, &mut arrived);
                b_received = !arrived.is_empty();
            }
        }
        assert!(
            b_received,
            "the later peer must receive despite peer A's WouldBlock"
        );
        assert_eq!(state_a.pending_datagrams.lock().len(), 1);
        assert_eq!(state_a.total_queued(), 0);

        // While A is blocked, its incoming reliable packet queues a server ACK. The dispatcher
        // must leave that ACK dirty and avoid growing A's retained batch on subsequent turns.
        let inbound = vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 0x31];
        client_a
            .send_to(&inbound, handle.local_addr().unwrap())
            .await
            .unwrap();
        let ack_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < ack_deadline
            && !state_a
                .outgoing_acks
                .lock()
                .get(&channel_id)
                .is_some_and(|ack| ack.dirty)
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(state_a.outgoing_acks.lock()[&channel_id].dirty);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(state_a.pending_datagrams.lock().len(), 1);

        // Acknowledge B's first send, then allow A's send queue to recover.
        let mut ack_b = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack_b.extend_from_slice(&[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
        client_b
            .send_to(&ack_b, handle.local_addr().unwrap())
            .await
            .unwrap();
        handle.test_blocked_send_addrs.write().remove(&addr_a);

        let mut a_received_reliable = false;
        let mut a_received_ack = false;
        let retry_deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < retry_deadline && !(a_received_reliable && a_received_ack) {
            if let Ok(Ok((len, _))) =
                tokio::time::timeout(Duration::from_millis(100), client_a.recv_from(&mut buf)).await
            {
                let packet = &buf[..len];
                let mut seen = HashSet::new();
                let mut arrived = Vec::new();
                collect_reliable_sequences(packet, &mut seen, &mut arrived);
                a_received_reliable |= !arrived.is_empty();
                a_received_ack |= packet_has_ack(packet, channel_id, 0);
            }
        }
        assert!(
            a_received_reliable,
            "peer A's reliable datagram must be retried"
        );
        assert!(
            a_received_ack,
            "peer A's pending ACK must be delivered after recovery"
        );

        let mut ack_a = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack_a.extend_from_slice(&[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
        client_a
            .send_to(&ack_a, handle.local_addr().unwrap())
            .await
            .unwrap();
        let clear_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < clear_deadline && handle.pending_reliable_count() != 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(handle.pending_reliable_count(), 0);
        assert!(state_a.pending_datagrams.lock().is_empty());
        handle.shutdown();
    }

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
    fn payload_patch_is_applied_during_copy() {
        let payload = Bytes::from_static(&[1, 2, 3, 4]);
        let mut output = vec![0xaa, 0xbb];
        extend_payload_with_patch(&mut output, &payload, Some((2, 9)));
        assert_eq!(output, [0xaa, 0xbb, 1, 2, 9, 4]);

        let mut unchanged = Vec::new();
        extend_payload_with_patch(&mut unchanged, &payload, Some((99, 9)));
        assert_eq!(unchanged, payload);
    }

    #[test]
    fn multiple_small_packets_are_sent_as_litenetlib_merged_datagram() {
        let datagrams = build_merged_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            vec![
                vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1],
                vec![PacketProperty::Channeled as u8, 1, 0, 0x8a, 2],
            ],
        );

        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0], PacketProperty::Merged as u8);
        assert_eq!(u16::from_le_bytes([datagrams[0][1], datagrams[0][2]]), 5);
        assert_eq!(
            &datagrams[0][3..8],
            &[PacketProperty::Channeled as u8, 0, 0, 0x8a, 1]
        );
        assert_eq!(u16::from_le_bytes([datagrams[0][8], datagrams[0][9]]), 5);
        assert_eq!(
            &datagrams[0][10..15],
            &[PacketProperty::Channeled as u8, 1, 0, 0x8a, 2]
        );
    }

    #[test]
    fn single_packet_batch_is_not_wrapped_as_merged() {
        let packet = vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1];
        let datagrams = build_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![packet.clone()]);
        assert_eq!(datagrams, vec![packet]);
    }

    #[test]
    fn compact_merged_unreliable_batch_uses_short_and_long_framing() {
        let small = {
            let mut packet = vec![PacketProperty::Unreliable as u8, channels::CHAT];
            packet.extend_from_slice(&[1, 2, 3]);
            packet
        };
        let large_payload = vec![7u8; 300];
        let large = {
            let mut packet = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
            packet.extend_from_slice(&large_payload);
            packet
        };
        let datagrams = build_compact_merged_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            vec![small.clone(), large.clone()],
        );
        assert_eq!(datagrams.len(), 1);
        let datagram = &datagrams[0];
        assert_eq!(
            datagram[0],
            PacketProperty::CompactMerged as u8,
            "outer header must be CompactMerged"
        );
        // Short entry: [channel][u8 len][payload].
        assert_eq!(datagram[1], channels::CHAT);
        assert_eq!(datagram[2], 3);
        assert_eq!(&datagram[3..6], &[1, 2, 3]);
        // Long entry: [channel | LONG][u16 len][payload].
        assert_eq!(datagram[6], channels::AVATAR | COMPACT_LONG_LENGTH_FLAG);
        assert_eq!(u16::from_le_bytes([datagram[7], datagram[8]]), 300);
        assert_eq!(&datagram[9..309], large_payload.as_slice());
        // Compact must be smaller than classic Merged for the same batch.
        let merged = build_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![small, large]);
        assert_eq!(merged.len(), 1);
        assert!(datagram.len() < merged[0].len());
    }

    #[test]
    fn compact_single_packet_batch_is_unwrapped_to_bare_unreliable() {
        let mut packet = vec![PacketProperty::Unreliable as u8 | (2 << 5), channels::CHAT];
        packet.extend_from_slice(&[9, 9]);
        let datagrams =
            build_compact_merged_datagrams(2, MAX_MERGED_PACKET_SIZE, vec![packet.clone()]);
        assert_eq!(datagrams, vec![packet]);
    }

    #[test]
    fn compact_oversized_packet_travels_as_original_bytes() {
        let big_payload = vec![5u8; MAX_MERGED_PACKET_SIZE];
        let mut big = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
        big.extend_from_slice(&big_payload);
        let mut small = vec![PacketProperty::Unreliable as u8, channels::CHAT];
        small.extend_from_slice(&[1]);
        let datagrams = build_compact_merged_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            vec![small.clone(), big.clone()],
        );
        assert_eq!(datagrams.len(), 2);
        assert_eq!(datagrams[0], small);
        assert_eq!(datagrams[1], big);
    }

    #[test]
    fn send_datagrams_prefers_compact_for_unreliable_and_mixed() {
        let unreliable = |channel: u8, payload: &[u8]| {
            let mut packet = vec![PacketProperty::Unreliable as u8, channel];
            packet.extend_from_slice(payload);
            packet
        };
        let all_unreliable = vec![
            unreliable(channels::CHAT, &[1, 2, 3]),
            unreliable(channels::AVATAR, &[4, 5]),
        ];
        let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, all_unreliable);
        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);

        // A Sequenced-style Channeled packet rides as a raw entry alongside
        // compact Unreliable entries instead of forcing legacy Merged.
        let mixed = vec![
            unreliable(channels::CHAT, &[1, 2, 3]),
            vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 2],
        ];
        let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, mixed);
        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);

        // Packets outside the compact/raw alphabet (Ping here) still fall
        // back to legacy Merged.
        let unencodable = vec![
            unreliable(channels::CHAT, &[1, 2, 3]),
            vec![PacketProperty::Ping as u8, 0, 0],
        ];
        let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, unencodable);
        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::Merged as u8);

        let single = vec![unreliable(channels::CHAT, &[1])];
        let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, single.clone());
        assert_eq!(datagrams, single);

        // The send toggle forces legacy Merged even for compact-eligible input.
        let datagrams = build_send_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            false,
            vec![
                unreliable(channels::CHAT, &[1, 2, 3]),
                unreliable(channels::AVATAR, &[4, 5]),
            ],
        );
        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::Merged as u8);
    }

    #[test]
    fn compact_mixed_batch_frames_raw_channeled_verbatim() {
        let unreliable = vec![PacketProperty::Unreliable as u8, channels::CHAT, 1, 2, 3];
        let channeled = vec![PacketProperty::Channeled as u8, 9, 0, 0x8a, 4, 5];
        let large_payload = vec![8u8; 300];
        let mut large = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
        large.extend_from_slice(&large_payload);
        let datagrams = build_compact_merged_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            vec![unreliable.clone(), channeled.clone(), large.clone()],
        );
        assert_eq!(datagrams.len(), 1);
        let datagram = &datagrams[0];
        assert_eq!(datagram[0] & 0x1f, PacketProperty::CompactMerged as u8);
        // Compact short entry: [channel][u8 len][payload].
        assert_eq!(&datagram[1..6], &[channels::CHAT, 3, 1, 2, 3]);
        // Raw entry: [RAW][u8 len][verbatim Channeled packet].
        assert_eq!(datagram[6], COMPACT_RAW_PACKET_FLAG);
        assert_eq!(datagram[7], channeled.len() as u8);
        assert_eq!(&datagram[8..8 + channeled.len()], channeled.as_slice());
        // Compact long entry: [channel | LONG][u16 len][payload].
        let tail = 8 + channeled.len();
        assert_eq!(datagram[tail], channels::AVATAR | COMPACT_LONG_LENGTH_FLAG);
        assert_eq!(
            u16::from_le_bytes([datagram[tail + 1], datagram[tail + 2]]),
            300
        );
        assert_eq!(
            &datagram[tail + 3..tail + 3 + 300],
            large_payload.as_slice()
        );
        // The Unreliable entries still save bytes next to the raw entry:
        // classic Merged pays a u16 length plus the full inner headers.
        let merged = build_merged_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            vec![unreliable, channeled, large],
        );
        assert_eq!(merged.len(), 1);
        assert!(datagram.len() < merged[0].len());
    }

    #[test]
    fn compact_single_raw_packet_batch_passes_through_untouched() {
        let channeled = vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1];
        let datagrams =
            build_compact_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![channeled.clone()]);
        assert_eq!(datagrams, vec![channeled.clone()]);
        let datagrams =
            build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, vec![channeled.clone()]);
        assert_eq!(datagrams, vec![channeled]);
    }

    /// The dispatch loop frames packets with `MergedDatagramBuilder` instead of
    /// `build_merged_datagrams`. The two must stay byte-identical or real clients break, so
    /// pin the equivalence across the size boundaries that exercise every branch: several
    /// packets per datagram, an exact fit, an oversized single packet, and the single-packet
    /// unwrap.
    #[test]
    fn merged_datagram_builder_matches_reference_framing() {
        let cases: Vec<Vec<Vec<u8>>> = vec![
            vec![],
            vec![vec![1, 2, 3]],
            vec![vec![1, 2, 3], vec![4, 5]],
            vec![vec![7u8; 600], vec![8u8; 600]],
            vec![vec![9u8; 1190]],
            vec![vec![9u8; 1190], vec![1]],
            vec![vec![1u8; 400]; 8],
            vec![vec![0xabu8; 1300], vec![0xcd, 0xef]],
        ];
        for (case_index, packets) in cases.iter().enumerate() {
            for connection_number in [0u8, 3] {
                let reference = build_merged_datagrams(
                    connection_number,
                    MAX_MERGED_PACKET_SIZE,
                    packets.clone(),
                );
                let mut builder = MergedDatagramBuilder::new();
                builder.reset(connection_number, MAX_MERGED_PACKET_SIZE);
                for packet in packets.iter() {
                    builder.push(packet);
                }
                builder.seal_datagram();
                let built: Vec<_> = builder.datagrams.drain(..).map(|d| d.bytes).collect();
                assert_eq!(
                    built, reference,
                    "framing diverged for case {case_index} at connection number {connection_number}"
                );
            }
        }
    }

    /// Regression: an ACK must release exactly the packets it covers, from the oldest
    /// outwards, and must never release a packet that is still in flight. A single wrong bit
    /// here silently corrupts the reliable window for the life of the connection.
    #[test]
    fn ack_releases_only_acknowledged_prefix_of_the_window() {
        let state = test_peer_state(11);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        for sequence in 0..10u16 {
            state
                .pending_reliable
                .lock()
                .entry(channel_id)
                .or_default()
                .push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![sequence as u8],
                    last_sent: Instant::now(),
                });
            state.pending_total.fetch_add(1, Ordering::Relaxed);
        }

        // Acknowledge sequences 0..=3 with the client's convention: `window_start` is the
        // oldest sequence the window covers and bits are set at `sequence % WINDOW_SIZE`.
        let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack.extend_from_slice(&[0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
        for sequence in 0..=3u16 {
            let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
            ack[4 + bit / 8] |= 1 << (bit % 8);
        }
        ack[1..3].copy_from_slice(&0u16.to_le_bytes());
        process_ack(&state, &ack, None);

        let pending = state.pending_reliable.lock();
        let queue = &pending[&channel_id];
        assert_eq!(
            queue.len(),
            6,
            "only the acknowledged prefix may be released"
        );
        assert_eq!(
            queue.iter().map(|item| item.sequence).collect::<Vec<_>>(),
            vec![4, 5, 6, 7, 8, 9]
        );
    }

    #[test]
    fn ack_out_of_order_does_not_release_newer_packets() {
        let state = test_peer_state(12);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        for sequence in 0..5u16 {
            state
                .pending_reliable
                .lock()
                .entry(channel_id)
                .or_default()
                .push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![sequence as u8],
                    last_sent: Instant::now(),
                });
            state.pending_total.fetch_add(1, Ordering::Relaxed);
        }

        // An ACK for a sequence the peer has not reached yet must not disturb the window.
        let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack.extend_from_slice(&[0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
        let bit = 9usize % DEFAULT_WINDOW_SIZE;
        ack[4 + bit / 8] |= 1 << (bit % 8);
        ack[1..3].copy_from_slice(&9u16.to_le_bytes());
        process_ack(&state, &ack, None);

        assert_eq!(state.pending_reliable.lock()[&channel_id].len(), 5);
    }

    #[test]
    fn reliable_sequenced_ack_bytes_match_csharp_header_only_semantics() {
        let peer = test_peer_state(19);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);

        assert_eq!(
            queue_reliable_sequenced_ack(&peer, channel_id, 1),
            Some((1, true))
        );
        assert_eq!(
            build_reliable_sequenced_ack(2, channel_id, 1),
            [PacketProperty::Ack as u8 | (2 << 5), 1, 0, channel_id]
        );
        assert_eq!(
            queue_reliable_sequenced_ack(&peer, channel_id, 1),
            Some((1, false)),
            "a duplicate re-ACKs the current remote sequence"
        );
        assert_eq!(
            queue_reliable_sequenced_ack(&peer, channel_id, 0),
            Some((1, false)),
            "an older update does not move the sequenced ACK backward"
        );
        assert_eq!(
            queue_reliable_sequenced_ack(&peer, channel_id, MAX_SEQUENCE),
            None,
            "the C# rejects sequence values outside 0..32768"
        );

        peer.remote_sequenced_sequence
            .lock()
            .insert(channel_id, MAX_SEQUENCE - 1);
        assert_eq!(
            queue_reliable_sequenced_ack(&peer, channel_id, 0),
            Some((0, true)),
            "the ACK sequence advances correctly across 32767 to 0"
        );
    }

    #[test]
    fn reliable_sequenced_starts_at_one_and_ack_zero_cannot_retire_it() {
        let peer = test_peer_state(24);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
        let built = build_queued_reliable_packet(
            &peer,
            channel_id,
            OutgoingReliable {
                completion_generation: 0,
                payload: vec![0x5a],
                fragment: None,
            },
        );

        assert_eq!(built.sequence, 1);
        assert_eq!(
            u16::from_le_bytes([built.bytes[1], built.bytes[2]]),
            1,
            "LiteNetLib SequencedChannel increments before its first send"
        );

        record_pending_reliable(&peer, channel_id, built.sequence, built.bytes, None);
        let ack_zero = [PacketProperty::Ack as u8, 0, 0, channel_id];
        process_ack(&peer, &ack_zero, None);
        assert_eq!(
            peer.pending_total.load(Ordering::Relaxed),
            1,
            "the receiver's initial ACK sequence 0 must not retire the first real update"
        );

        let ack_one = [PacketProperty::Ack as u8, 1, 0, channel_id];
        process_ack(&peer, &ack_one, None);
        assert_eq!(peer.pending_total.load(Ordering::Relaxed), 0);

        let sequenced =
            build_outbound_packet(&peer, channels::CHAT, DeliveryMethod::Sequenced, &[0x33]);
        assert_eq!(
            u16::from_le_bytes([sequenced.bytes[1], sequenced.bytes[2]]),
            1,
            "unreliable Sequenced uses the same C# SequencedChannel numbering"
        );
    }

    #[test]
    fn dirty_ack_keeps_peer_reliable_active_until_it_is_flushed() {
        let peer = test_peer_state(25);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

        assert!(!peer.reliable_active.load(Ordering::Acquire));
        queue_ack(&peer, channel_id, 0);
        assert!(peer.reliable_active.load(Ordering::Acquire));

        peer.refresh_reliable_active();
        assert!(
            peer.reliable_active.load(Ordering::Acquire),
            "dirty ACK work must keep the dispatch loop visiting this peer"
        );

        peer.outgoing_acks
            .lock()
            .get_mut(&channel_id)
            .unwrap()
            .dirty = false;
        peer.refresh_reliable_active();
        assert!(!peer.reliable_active.load(Ordering::Acquire));
    }

    #[test]
    fn pending_overflow_preserves_unacknowledged_packets() {
        let peer = test_peer_state(26);
        let base = Instant::now();

        {
            let mut pending = peer.pending_reliable.lock();
            for channel_id in 0..32u8 {
                let queue = pending.entry(channel_id).or_default();
                for sequence in 0..DEFAULT_WINDOW_SIZE as u16 {
                    queue.push_back(PendingReliable {
                        completion_generation: 0,
                        sequence,
                        bytes: vec![channel_id, sequence as u8],
                        last_sent: base
                            + Duration::from_millis(channel_id as u64)
                            + Duration::from_micros(sequence as u64),
                    });
                }
            }
        }
        peer.pending_total
            .store(MAX_PENDING_RELIABLE_PER_PEER, Ordering::Relaxed);

        record_pending_reliable(&peer, 250, 0, vec![0xaa], None);

        let pending = peer.pending_reliable.lock();
        let actual_total: usize = pending.values().map(VecDeque::len).sum();
        assert_eq!(actual_total, MAX_PENDING_RELIABLE_PER_PEER);
        assert_eq!(
            peer.pending_total.load(Ordering::Relaxed),
            actual_total,
            "the O(1) counter must stay equal to the actual queue population"
        );
        assert_eq!(pending[&0].len(), DEFAULT_WINDOW_SIZE);
        for channel_id in 1..32u8 {
            assert_eq!(
                pending[&channel_id].len(),
                DEFAULT_WINDOW_SIZE,
                "searching for the oldest packet must not pop other channel fronts"
            );
        }
        assert!(!pending.contains_key(&250));
    }

    #[test]
    fn invalid_inbound_reliable_sequence_does_not_dirty_an_ack_window() {
        let peer = test_peer_state(20);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        queue_ack(&peer, channel_id, MAX_SEQUENCE);
        assert!(peer.outgoing_acks.lock().is_empty());
        assert!(!peer.reliable_active.load(Ordering::Acquire));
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
        assert!(is_well_formed_merged(&valid_merged));
        assert!(!is_well_formed_merged(&valid_merged[..5]));
        let valid_compact = [PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x42];
        assert!(is_well_formed_compact_merged(&valid_compact));
        assert!(!is_well_formed_compact_merged(&valid_compact[..3]));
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
        *peer.last_seen.lock() = old_seen;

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
        assert_eq!(*peer.last_seen.lock(), old_seen);

        process_packet(
            &handle,
            &tx,
            client_addr,
            &[PacketProperty::Ping as u8 | (2 << 5), 1, 2],
        )
        .await
        .unwrap();
        assert!(*peer.last_seen.lock() > old_seen);
        handle.shutdown();
    }

    #[test]
    fn reliable_queue_and_pending_datagrams_obey_byte_budgets() {
        let peer = test_peer_state(27);
        let payload = vec![0x5a; LITENETLIB_INITIAL_MTU];
        for _ in 0..(MAX_QUEUED_RELIABLE_BYTES_PER_PEER / payload.len()) {
            assert!(enqueue_reliable_payload(
                &peer,
                channels::CHAT,
                DeliveryMethod::ReliableSequenced,
                &payload,
            ));
        }
        assert_eq!(
            peer.queued_reliable_bytes.load(Ordering::Relaxed),
            MAX_QUEUED_RELIABLE_BYTES_PER_PEER
        );
        assert!(!enqueue_reliable_payload(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableSequenced,
            &[1],
        ));

        let staged = |bytes| StagedDatagram {
            bytes,
            oldest_generation: u64::MAX,
        };
        append_pending_datagrams(
            &peer,
            [
                staged(vec![0; MAX_PENDING_DATAGRAM_BYTES_PER_PEER]),
                staged(vec![1]),
            ],
        );
        assert_eq!(
            peer.pending_datagram_bytes.load(Ordering::Relaxed),
            MAX_PENDING_DATAGRAM_BYTES_PER_PEER
        );
        assert_eq!(
            peer.pending_datagrams
                .lock()
                .iter()
                .map(|d| d.bytes.len())
                .sum::<usize>(),
            MAX_PENDING_DATAGRAM_BYTES_PER_PEER
        );

        let count_limited = test_peer_state(28);
        append_pending_datagrams(
            &count_limited,
            (0..MAX_PENDING_DATAGRAMS_PER_PEER).map(|_| staged(vec![0])),
        );
        append_pending_datagrams(&count_limited, [staged(vec![1])]);
        assert_eq!(
            count_limited.pending_datagrams.lock().len(),
            MAX_PENDING_DATAGRAMS_PER_PEER
        );
    }

    #[tokio::test]
    async fn reliable_batch_admission_is_atomic_for_both_public_batch_paths() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: UdpSocket::bind(loopback_addr(0))
                    .await
                    .unwrap()
                    .local_addr()
                    .unwrap(),
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let initial_packets = MAX_QUEUED_RELIABLE_PACKETS_PER_PEER - 128;
        {
            let mut outgoing = peer.outgoing_reliable.lock();
            let queue = outgoing.entry(channel_id).or_default();
            queue.extend((0..initial_packets).map(|_| OutgoingReliable {
                completion_generation: 0,
                payload: vec![0],
                fragment: None,
            }));
        }
        peer.queued_reliable_bytes
            .store(initial_packets, Ordering::Relaxed);
        peer.queued_reliable_packets
            .store(initial_packets, Ordering::Relaxed);
        handle.set_extended_statistics_enabled(true);

        let fragmented = vec![7; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES];
        let byte_batch = [
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                Bytes::from_static(b"first"),
            ),
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                Bytes::copy_from_slice(&fragmented),
            ),
        ];
        assert!(matches!(
            handle.try_send_many_bytes(peer_id, &byte_batch),
            Err(TransportError::ReliableQueueFull)
        ));
        let slice_batch = [
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                b"first".as_slice(),
            ),
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                fragmented.as_slice(),
            ),
        ];
        assert!(matches!(
            handle.send_many_slices(peer_id, &slice_batch).await,
            Err(TransportError::ReliableQueueFull)
        ));
        assert_eq!(
            peer.queued_reliable_packets.load(Ordering::Relaxed),
            initial_packets
        );
        assert_eq!(
            peer.queued_reliable_bytes.load(Ordering::Relaxed),
            initial_packets
        );
        assert_eq!(
            peer.outgoing_reliable.lock()[&channel_id].len(),
            initial_packets
        );
        assert_eq!(peer.next_fragment_id.load(Ordering::Relaxed), 0);
        assert!(peer.next_reliable_sequence.lock().is_empty());
        assert_eq!(handle.stats_snapshot().reliable_window_fills, 0);

        let success_id = handle
            .accept(&ConnectionRequest {
                remote_addr: UdpSocket::bind(loopback_addr(0))
                    .await
                    .unwrap()
                    .local_addr()
                    .unwrap(),
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 2,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let small_fragment = vec![3; RELIABLE_FRAGMENT_PAYLOAD_SIZE + 7];
        let success_batch = [
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                b"ok".as_slice(),
            ),
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                small_fragment.as_slice(),
            ),
        ];
        handle
            .send_many_slices(success_id, &success_batch)
            .await
            .unwrap();
        let success_bytes = [(
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            Bytes::from_static(b"next"),
        )];
        assert_eq!(
            handle
                .try_send_many_bytes(success_id, &success_bytes)
                .unwrap(),
            0
        );
        let success_peer = handle.peers.get(&success_id).unwrap().clone();
        assert_eq!(
            success_peer.total_queued() + success_peer.total_pending(),
            4
        );
        assert_eq!(success_peer.next_fragment_id.load(Ordering::Relaxed), 1);
        handle.shutdown();
    }

    #[test]
    fn concurrent_reliable_batch_admission_never_exceeds_packet_budget() {
        let peer = test_peer_state(29);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let initial_packets = MAX_QUEUED_RELIABLE_PACKETS_PER_PEER - 4;
        {
            let mut outgoing = peer.outgoing_reliable.lock();
            let queue = outgoing.entry(channel_id).or_default();
            queue.extend((0..initial_packets).map(|_| OutgoingReliable {
                completion_generation: 0,
                payload: vec![0],
                fragment: None,
            }));
        }
        peer.queued_reliable_bytes
            .store(initial_packets, Ordering::Relaxed);
        peer.queued_reliable_packets
            .store(initial_packets, Ordering::Relaxed);

        let successful = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..32 {
                let peer = peer.clone();
                let successful = &successful;
                scope.spawn(move || {
                    if enqueue_reliable_batch(
                        &peer,
                        &[(channels::CHAT, DeliveryMethod::ReliableOrdered, &[1])],
                    ) {
                        successful.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
        });
        assert_eq!(successful.load(Ordering::Relaxed), 4);
        assert_eq!(
            peer.queued_reliable_packets.load(Ordering::Relaxed),
            MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
        );
        assert_eq!(
            peer.outgoing_reliable.lock()[&channel_id].len(),
            MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
        );
    }

    /// Regression: ACKs are individual UDP datagrams, so any one of them can be dropped. If
    /// only a prefix were released, one lost ACK would pin the oldest packet forever, every
    /// later ACK would compare negative against it, and the send window would deadlock
    /// permanently -- the queue would grow without bound while retransmits ran flat out.
    ///
    /// This reproduces that: skip the ACK for sequence 0, then deliver the rest, and require
    /// the window to keep opening.
    #[test]
    fn a_single_dropped_ack_does_not_deadlock_the_window() {
        let state = test_peer_state(13);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        for sequence in 0..8u16 {
            state
                .pending_reliable
                .lock()
                .entry(channel_id)
                .or_default()
                .push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![sequence as u8],
                    last_sent: Instant::now(),
                });
            state.pending_total.fetch_add(1, Ordering::Relaxed);
        }

        // The C# client never observes sequence 0, but observes 1..=7, and its window slides
        // past 0 on arrival -- so its ACK covers 1..=7 and nothing acknowledges sequence 0.
        let mut reference = CsReliableChannel::default();
        for sequence in 1..8u16 {
            assert!(reference.process(sequence));
        }
        let (window_start, bits) = reference.encode_ack().unwrap();
        let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack.extend_from_slice(&bits);
        ack[1..3].copy_from_slice(&window_start.to_le_bytes());
        process_ack(&state, &ack, None);

        let remaining = state
            .pending_reliable
            .lock()
            .get(&channel_id)
            .map(VecDeque::len)
            .unwrap_or(0);
        assert_eq!(
            remaining, 1,
            "only the unacknowledged packet may remain; a dropped ACK must not stall the window"
        );
        assert_eq!(state.pending_total.load(Ordering::Relaxed), 1);
    }

    /// An ACK produced by the C# reference must release exactly the sequences it covers, once
    /// the window has slid well past the start of the sequence space.
    ///
    /// This is the interop proof in the decode direction: the Unity client's own ACK encoding,
    /// fed to the server's `process_ack`, has to drain the window regardless of where in the
    /// sequence space the channel has got to. The state here is the one a real connection is
    /// actually in -- the client has received 0..=200 (bar one lost packet), so earlier ACKs
    /// already released everything below 195, and this ACK is what releases the tail.
    #[test]
    fn csharp_reference_ack_releases_its_sequences_at_large_offsets() {
        let state = test_peer_state(21);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        // Only the tail is still in flight, because the earlier ACKs released the rest.
        for sequence in 195..=200u16 {
            state
                .pending_reliable
                .lock()
                .entry(channel_id)
                .or_default()
                .push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![sequence as u8],
                    last_sent: Instant::now(),
                });
            state.pending_total.fetch_add(1, Ordering::Relaxed);
        }

        // The C# received everything except sequence 198.
        let mut reference = CsReliableChannel::default();
        for sequence in (0..=200u16).filter(|s| *s != 198) {
            assert!(reference.process(sequence));
        }
        let (window_start, bits) = reference.encode_ack().expect("channel has seen packets");
        assert_eq!(
            window_start, 73,
            "the reference window must have slid off a 128 boundary for this test to mean anything"
        );

        let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        ack.extend_from_slice(&bits);
        ack[1..3].copy_from_slice(&window_start.to_le_bytes());
        process_ack(&state, &ack, None);

        let remaining = state
            .pending_reliable
            .lock()
            .get(&channel_id)
            .map(VecDeque::len)
            .unwrap_or(0);
        assert_eq!(
            remaining, 1,
            "a C#-shaped windowed ACK must release the sequences it covers regardless of the \
             absolute sequence values"
        );
    }

    /// The reverse direction: the ACKs the server emits must be byte-identical to what the C#
    /// would emit. A Unity client cannot drain its own send window otherwise, and this is the
    /// only thing that catches it -- decode-side tests pass either way.
    #[test]
    fn outgoing_acks_match_the_csharp_reference_byte_for_byte() {
        const COUNT: u16 = 201;
        let state = test_peer_state(22);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

        let mut reference = CsReliableChannel::default();
        for sequence in 0..COUNT {
            queue_ack(&state, channel_id, sequence);
            reference.process(sequence);
        }
        let (expected_start, expected_bits) = reference.encode_ack().unwrap();
        let packet = {
            let acks = state.outgoing_acks.lock();
            let ack = &acks[&channel_id];
            build_ack_packet(0, channel_id, ack.window_start, &ack.bits)
        };
        assert_eq!(
            &packet[1..3],
            &expected_start.to_le_bytes(),
            "ACK header window start must match the C#"
        );
        assert_eq!(
            &packet[4..],
            &expected_bits[..],
            "ACK bit set must match the C# byte for byte"
        );
    }

    /// Golden vectors captured by running the **verbatim** `ReliableChannel.cs` from
    /// `Packages/com.basis.server/LiteNetLib` against a stub peer, and dumping the ACK datagrams
    /// it puts on the wire.
    ///
    /// These are the whole point of the exercise: the expected bytes come from the C# itself, not
    /// from this codebase's reading of it. Regenerate them by replaying the same sequences
    /// through that file. `build_ack_packet` must reproduce every one of them exactly, because a
    /// Unity client drops an ACK whose size or layout is off and cannot drain its send window.
    #[test]
    fn outgoing_acks_match_golden_vectors_from_the_csharp() {
        fn hex(bytes: &[u8]) -> String {
            bytes.iter().map(|b| format!("{b:02x}")).collect()
        }
        fn ack_for(state: &PeerState, channel_id: u8) -> String {
            let acks = state.outgoing_acks.lock();
            let ack = &acks[&channel_id];
            hex(&build_ack_packet(
                0,
                channel_id,
                ack.window_start,
                &ack.bits,
            ))
        }

        // Six contiguous from zero: the window never slides, so it stays at 0.
        let state = test_peer_state(31);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        for sequence in 0..6u16 {
            queue_ack(&state, channel_id, sequence);
        }
        assert_eq!(
            ack_for(&state, channel_id),
            "0200004a3f00000000000000000000000000000000"
        );

        // 201 contiguous with 198 lost. The window slides twice to 73, which is not a multiple
        // of 128, and bit 70 stays clear. This is the case that separates absolute bit indexing
        // from window-relative indexing, and it is why a lone client can look fine while the
        // window wedges under load.
        let state = test_peer_state(32);
        for sequence in (0..=200u16).filter(|s| *s != 198) {
            queue_ack(&state, channel_id, sequence);
        }
        assert_eq!(
            ack_for(&state, channel_id),
            "0249004affffffffffffffffbfffffffffffffff00"
        );

        // Out of order with unfilled gaps: the window start must not move.
        let state = test_peer_state(33);
        for sequence in [0u16, 1, 2, 5, 6, 9] {
            queue_ack(&state, channel_id, sequence);
        }
        assert_eq!(
            ack_for(&state, channel_id),
            "0200004a6702000000000000000000000000000000"
        );

        // An arrival from beyond the window slides it by the minimum, landing the newcomer on
        // the top bit rather than jumping the start to it.
        let state = test_peer_state(34);
        for sequence in 0..4u16 {
            queue_ack(&state, channel_id, sequence);
        }
        queue_ack(&state, channel_id, DEFAULT_WINDOW_SIZE as u16 + 3);
        assert_eq!(
            ack_for(&state, channel_id),
            "0204004a0800000000000000000000000000000000"
        );

        // Retransmits of sequences still inside the window must stay acknowledged. A window that
        // slid on contiguous arrivals would strand the sender's oldest packet for good.
        let state = test_peer_state(35);
        for sequence in 0..8u16 {
            queue_ack(&state, channel_id, sequence);
        }
        queue_ack(&state, channel_id, 0);
        queue_ack(&state, channel_id, 3);
        assert_eq!(
            ack_for(&state, channel_id),
            "0200004aff00000000000000000000000000000000"
        );
    }

    /// The decode direction, pinned to what the C# actually accepts.
    ///
    /// Captured the same way: with 128 packets in flight and the sender's window start moved to
    /// 64 by a first ACK, the C# drains completely on an ACK whose bits are absolute
    /// (`sequence % 128`) and drains **nothing** on the same coverage expressed relative to the
    /// window start. Reading those bits the second way is a silent stall, not a visible error,
    /// which is why it is worth asserting.
    #[test]
    fn decoding_matches_what_the_csharp_accepts() {
        fn ack(channel_id: u8, window_start: u16, first: u16, last: u16) -> Vec<u8> {
            let mut bits = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
            for sequence in first..=last {
                let index = sequence as usize % DEFAULT_WINDOW_SIZE;
                bits[index / 8] |= 1 << (index % 8);
            }
            let mut packet = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
            packet.extend_from_slice(&bits);
            packet[1..3].copy_from_slice(&window_start.to_le_bytes());
            packet
        }
        fn queue(state: &PeerState, channel_id: u8, from: u16, to: u16) {
            for sequence in from..=to {
                state
                    .pending_reliable
                    .lock()
                    .entry(channel_id)
                    .or_default()
                    .push_back(PendingReliable {
                        completion_generation: 0,
                        sequence,
                        bytes: vec![sequence as u8],
                        last_sent: Instant::now(),
                    });
                state.pending_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn remaining(state: &PeerState, channel_id: u8) -> usize {
            state
                .pending_reliable
                .lock()
                .get(&channel_id)
                .map(VecDeque::len)
                .unwrap_or(0)
        }

        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let malformed = test_peer_state(38);
        queue(&malformed, channel_id, 0, 1);
        let valid_ack = ack(channel_id, 0, 0, 0);
        process_ack(&malformed, &valid_ack[..valid_ack.len() - 1], None);
        let mut overlong_ack = valid_ack.clone();
        overlong_ack.push(0);
        process_ack(&malformed, &overlong_ack, None);
        process_ack(&malformed, &ack(channel_id, MAX_SEQUENCE, 0, 0), None);
        assert_eq!(
            remaining(&malformed, channel_id),
            2,
            "the C# rejects malformed sizes and sequence values outside 0..32768"
        );

        // C# limits the send window by sequence span, not by the number of packets that still
        // need retransmission. ACKing 1..=127 while 0 is missing must not permit sequence 128.
        let hole = test_peer_state(39);
        queue(&hole, channel_id, 0, 127);
        process_ack(&hole, &ack(channel_id, 0, 1, 127), None);
        let mut outgoing = VecDeque::from([
            OutgoingReliable {
                completion_generation: 0,
                payload: vec![1],
                fragment: None,
            },
            OutgoingReliable {
                completion_generation: 0,
                payload: vec![2],
                fragment: None,
            },
        ]);
        {
            let pending = hole.pending_reliable.lock();
            let drained =
                dequeue_reliable_window(128, &pending[&channel_id], &mut outgoing, usize::MAX);
            assert!(drained.is_empty());
            assert_eq!(
                outgoing.len(),
                2,
                "the hole keeps the full sequence span occupied"
            );
        }
        process_ack(&hole, &ack(channel_id, 0, 0, 127), None);
        {
            let pending = hole.pending_reliable.lock();
            let drained = dequeue_reliable_window(128, &VecDeque::new(), &mut outgoing, usize::MAX);
            assert_eq!(
                drained.len(),
                2,
                "covering sequence 0 opens the queued window"
            );
            assert!(outgoing.is_empty());
            assert!(pending.get(&channel_id).is_none_or(VecDeque::is_empty));
        }
        assert_eq!(reliable_window_capacity(0, Some(MAX_SEQUENCE - 1)), 127);

        // A delayed duplicate ACK for the original 0..=9 window is still a valid ACK header
        // after the local start has advanced to 10, but its repeated low bits must not alias and
        // release the newly sent 128..=137 packets. C# stops scanning at relative sequence 128.
        let delayed = test_peer_state(40);
        queue(&delayed, channel_id, 0, 127);
        let old_ack = ack(channel_id, 0, 0, 9);
        process_ack(&delayed, &old_ack, None);
        assert_eq!(reliable_window_capacity(128, Some(10)), 10);
        queue(&delayed, channel_id, 128, 137);
        process_ack(&delayed, &old_ack, None);
        let pending = delayed.pending_reliable.lock();
        let delayed_queue = &pending[&channel_id];
        assert!(delayed_queue.iter().any(|item| item.sequence == 128));
        assert!(delayed_queue.iter().any(|item| item.sequence == 137));
        drop(pending);

        let absolute = test_peer_state(36);
        queue(&absolute, channel_id, 0, 127);
        process_ack(&absolute, &ack(channel_id, 0, 0, 63), None);
        process_ack(&absolute, &ack(channel_id, 64, 64, 127), None);
        assert_eq!(
            remaining(&absolute, channel_id),
            0,
            "absolute bits must drain the window"
        );

        // Same coverage, bits placed relative to the window start. The C# releases nothing here.
        let relative = test_peer_state(37);
        queue(&relative, channel_id, 0, 127);
        process_ack(&relative, &ack(channel_id, 0, 0, 63), None);
        process_ack(&relative, &ack(channel_id, 64, 0, 63), None);
        assert_eq!(remaining(&relative, channel_id), 64);
    }

    #[test]
    fn reliable_sequenced_ack_uses_header_only_and_retires_superseded_records() {
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
        let peer = test_peer_state(7);
        {
            let mut pending = peer.pending_reliable.lock();
            pending.insert(
                channel_id,
                (8..=10)
                    .map(|sequence| PendingReliable {
                        completion_generation: 0,
                        sequence,
                        bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id],
                        last_sent: Instant::now(),
                    })
                    .collect(),
            );
        }
        peer.pending_total.store(3, Ordering::Relaxed);

        // LiteNetLib's reliable SequencedChannel ACK packet has only its 4-byte header. An ACK
        // for sequence 9 supersedes older updates but leaves already-sent newer sequence 10.
        let mut ack = vec![PacketProperty::Ack as u8, 9, 0, channel_id];
        process_ack(&peer, &ack, None);
        assert_eq!(peer.pending_total.load(Ordering::Relaxed), 1);
        assert_eq!(
            peer.pending_reliable.lock()[&channel_id]
                .iter()
                .map(|item| item.sequence)
                .collect::<Vec<_>>(),
            vec![10]
        );

        // Header-only shape is specific to ReliableSequenced. A future ACK cannot retire any
        // in-flight work, and an overlong ACK is rejected before window processing.
        ack[1..3].copy_from_slice(&11u16.to_le_bytes());
        process_ack(&peer, &ack, None);
        assert_eq!(peer.pending_total.load(Ordering::Relaxed), 1);
        ack[1..3].copy_from_slice(&MAX_SEQUENCE.to_le_bytes());
        process_ack(&peer, &ack, None);
        assert_eq!(peer.pending_total.load(Ordering::Relaxed), 1);
        ack[1..3].copy_from_slice(&10u16.to_le_bytes());
        ack.push(0);
        process_ack(&peer, &ack, None);
        assert_eq!(peer.pending_total.load(Ordering::Relaxed), 1);
    }

    /// When a packet arrives from beyond the window, LiteNetLib slides the window by the
    /// minimum needed to bring the newcomer back inside -- the new sequence lands on the top
    /// bit, and the window start does *not* jump to it -- clearing the bits left behind.
    #[test]
    fn outgoing_ack_window_slides_exactly_like_the_csharp() {
        let state = test_peer_state(23);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

        let mut reference = CsReliableChannel::default();
        for sequence in 0..4u16 {
            queue_ack(&state, channel_id, sequence);
            reference.process(sequence);
        }
        // Far enough ahead to force a slide.
        let jumped = DEFAULT_WINDOW_SIZE as u16 + 3;
        queue_ack(&state, channel_id, jumped);
        reference.process(jumped);

        let (expected_start, expected_bits) = reference.encode_ack().unwrap();
        let acks = state.outgoing_acks.lock();
        let ack = &acks[&channel_id];
        assert_eq!(ack.window_start, expected_start);
        assert_eq!(
            ack.bits, expected_bits,
            "the slid window and its cleared bits must match the C#"
        );
        assert_eq!(
            expected_start, 4,
            "sliding brings the newcomer to the top of the window, it does not jump to it"
        );
        assert!(
            ack_bit(&ack.bits, jumped as usize % DEFAULT_WINDOW_SIZE),
            "the sequence that forced the slide is acknowledged at its absolute index"
        );
    }

    /// A literal transcription of the receive side of LiteNetLib's C# `ReliableChannel`
    /// (`Packages/com.basis.server/LiteNetLib/ReliableChannel.cs`), kept here as the reference
    /// implementation the Rust transport is held to.
    ///
    /// Having the C# semantics written out beside the Rust means the wire format is pinned to
    /// what the Unity client actually does, rather than to this codebase's assumptions about
    /// it. The two things that are easy to get wrong, and that this pins down, are:
    ///
    /// - ACK bits are **absolute** (`seq % 128`), not offsets from the window start. The window
    ///   start travels in the header only so the sender can bound-check the packet.
    /// - The window slides only when a packet arrives from beyond it, so a retransmit inside
    ///   the window re-sets its bit and is acknowledged again.
    #[derive(Default)]
    struct CsReliableChannel {
        /// `_remoteWindowStart`, and also `_outgoingAcks.Sequence`. Both start at 0 and move
        /// only by sliding.
        remote_window_start: u16,
        /// `_remoteSequence`: the next sequence expected in order.
        remote_sequence: u16,
        started: bool,
        bits: [u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
    }

    impl CsReliableChannel {
        /// C# `ReliableChannel.ProcessPacket`, non-ACK path. Returns whether the packet was
        /// newly received (a duplicate returns false but must still be acknowledged).
        fn process(&mut self, sequence: u16) -> bool {
            if sequence >= MAX_SEQUENCE {
                return false; // "Bad sequence"
            }
            // Note there is no first-packet special case: the C# initialises `_remoteWindowStart`
            // and `_remoteSequence` to 0 in the constructor and every packet, including the
            // first, goes through the window logic below. Per-channel sequences start at 0 in
            // practice, so a channel never sees a sequence far from its own window start.
            let relate = relative_sequence(sequence, self.remote_window_start);
            let relate_seq = relative_sequence(sequence, self.remote_sequence);
            if relate_seq > DEFAULT_WINDOW_SIZE as i32 {
                return false; // "Bad sequence"
            }
            if relate < 0 {
                return false; // "Too old packet doesn't ack"
            }
            if relate >= (DEFAULT_WINDOW_SIZE * 2) as i32 {
                return false; // "Some very new packet"
            }
            if relate >= DEFAULT_WINDOW_SIZE as i32 {
                // "If very new - move window"
                let new_window_start = (self.remote_window_start as i32 + relate
                    - DEFAULT_WINDOW_SIZE as i32
                    + 1) as u16
                    % MAX_SEQUENCE;
                while self.remote_window_start != new_window_start {
                    let leaving = self.remote_window_start as usize % DEFAULT_WINDOW_SIZE;
                    self.bits[leaving / 8] &= !(1 << (leaving % 8));
                    self.remote_window_start = (self.remote_window_start + 1) % MAX_SEQUENCE;
                }
            }
            if self.get_bit(sequence) {
                return false; // "ReliableInOrder duplicate"
            }
            // `_mustSendAcks = true` -- the ACK goes out for duplicates too, which is what lets
            // a lost ACK recover.
            self.started = true;
            self.set_bit(sequence);
            if sequence == self.remote_sequence {
                self.remote_sequence = (self.remote_sequence + 1) % MAX_SEQUENCE;
            }
            true
        }

        fn get_bit(&self, sequence: u16) -> bool {
            let index = sequence as usize % DEFAULT_WINDOW_SIZE;
            self.bits[index / 8] & (1 << (index % 8)) != 0
        }

        fn set_bit(&mut self, sequence: u16) {
            let index = sequence as usize % DEFAULT_WINDOW_SIZE;
            self.bits[index / 8] |= 1 << (index % 8);
        }

        /// The ACK datagram the C# would send: the window start for the header, then the whole
        /// accumulated bit set.
        fn encode_ack(&self) -> Option<(u16, Vec<u8>)> {
            if !self.started {
                return None;
            }
            Some((self.remote_window_start, self.bits.to_vec()))
        }
    }

    #[tokio::test]
    async fn idle_peer_reliable_receive_flushes_ack_without_server_reliable_send() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let server_addr = handle.local_addr().unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();

        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 0x1234_5678,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();

        let mut buf = vec![0u8; 65_535];
        let _ = tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await;
        assert!(
            !peer.reliable_active.load(Ordering::Acquire),
            "accepting an otherwise-idle peer must not require server reliable traffic"
        );

        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let packet = [PacketProperty::Channeled as u8, 0, 0, channel_id, 0x5a];
        client.send_to(&packet, server_addr).await.unwrap();

        let (len, _) = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let received = client.recv_from(&mut buf).await.unwrap();
                if buf[0] & 0x1f == PacketProperty::Ack as u8 {
                    break received;
                }
            }
        })
        .await
        .expect("idle peer ACK timed out");
        assert_eq!(buf[0] & 0x1f, PacketProperty::Ack as u8);
        assert_eq!(
            len,
            LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2
        );
        assert_eq!(u16::from_le_bytes([buf[1], buf[2]]), 0);
        assert_eq!(buf[3], channel_id);
        assert_ne!(buf[4] & 1, 0, "sequence 0 must be acknowledged");

        handle.shutdown();
    }

    #[tokio::test]
    /// End-to-end proof that a large reliable burst actually drains.
    ///
    /// This is the failure the 15 ms single-loop design produced: a burst far larger than the
    /// 128-deep window never emptied because the window could only be refilled once per pass.
    /// A real UDP socket stands in for the client, acknowledges every reliable packet it
    /// receives, and the test asserts the server-side queue reaches zero.
    async fn large_reliable_burst_drains_through_the_window() {
        const MESSAGES: usize = 5_000;
        const PAYLOAD: usize = 64;
        const CHANNEL: u8 = channels::CHAT;

        // NOTE: bind to loopback, not `any_addr(0)`. `bind_udp_socket` enables dual stack, and
        // on Windows binding the wildcard address with an ephemeral port fails with
        // AddrNotAvailable (10049). `any_addr(0)` is still correct for real servers.
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let server_addr = handle.local_addr().unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();

        // Register the peer directly instead of hand-rolling a ConnectRequest. The reliable
        // window is driven entirely by the peer tables plus the ACKs that arrive on the read
        // path, so the handshake is not what this test is exercising.
        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 0x1234_5678_9abc_def0i64,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();

        let mut buf = vec![0u8; 65_535];
        // Drain the ConnectAccept the server just sent so it cannot be mistaken for payload.
        let _ = tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await;

        // Queue the burst, then let the client acknowledge everything it receives.
        for index in 0..MESSAGES {
            handle
                .send(
                    peer.id,
                    CHANNEL,
                    DeliveryMethod::ReliableOrdered,
                    &[(index % 251) as u8; PAYLOAD],
                )
                .await
                .unwrap();
        }
        assert_eq!(handle.queued_reliable_count(), MESSAGES);

        let mut received = 0usize;
        let mut seen: HashSet<u16> = HashSet::new();
        let mut arrived: Vec<u16> = Vec::new();
        let mut reference = CsReliableChannel::default();
        let channel_id = DeliveryMethod::channel_id(CHANNEL, DeliveryMethod::ReliableOrdered);
        let mut sent_acks = 0usize;
        let mut dropped_acks = 0usize;
        let drain_deadline = Instant::now() + Duration::from_secs(60);
        // Keep reading until the burst is fully delivered AND the window has closed. The loop
        // must not stop at "received everything": packets whose ACK was dropped are still
        // in flight server-side and only clear once the retransmit is received and ACKed.
        while Instant::now() < drain_deadline {
            if received >= MESSAGES && handle.pending_reliable_count() == 0 {
                break;
            }
            let Ok(Ok((len, _))) =
                tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await
            else {
                continue;
            };
            arrived.clear();
            received += collect_reliable_sequences(&buf[..len], &mut seen, &mut arrived);
            for sequence in arrived.iter() {
                reference.process(*sequence);
            }
            // Acknowledge with the C# channel itself, so what the server has to understand here
            // is the real client's encoding and not a convenient approximation of it. Every
            // 17th ACK is deliberately dropped, because surviving that is the whole point --
            // ACKs are individual UDP datagrams and real ones get lost.
            if let Some((window_start, bits)) = reference.encode_ack() {
                sent_acks += 1;
                if !sent_acks.is_multiple_of(17) {
                    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
                    ack.extend_from_slice(&bits);
                    ack[1..3].copy_from_slice(&window_start.to_le_bytes());
                    client.send_to(&ack, server_addr).await.unwrap();
                } else {
                    dropped_acks += 1;
                }
            }
        }
        assert!(
            dropped_acks > 0,
            "the test must actually drop ACKs to be meaningful"
        );
        assert_eq!(
            received, MESSAGES,
            "client never received the whole reliable burst"
        );

        // Give the final ACKs time to land, then require both the outgoing queue and the
        // in-flight window to be empty.
        let empty_deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < empty_deadline
            && (handle.queued_reliable_count() > 0 || handle.pending_reliable_count() > 0)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let queued = handle.queued_reliable_count();
        let in_flight = handle.pending_reliable_count();
        let stats = handle.stats_snapshot();
        handle.shutdown();
        assert_eq!(
            (queued, in_flight),
            (0, 0),
            "reliable state failed to drain: {queued} queued, {in_flight} in flight after receiving all {MESSAGES}"
        );
        assert!(
            stats.reliable_window_fills >= MESSAGES as u64,
            "expected at least {MESSAGES} window fills, saw {}",
            stats.reliable_window_fills
        );
    }

    /// Walk one datagram, appending every reliable sequence it carried to `arrived` (so the
    /// caller can acknowledge retransmits as well as first-time packets) and returning how
    /// many were seen for the first time. Handles both the bare and the `Merged` framing.
    fn collect_reliable_sequences(
        datagram: &[u8],
        seen: &mut HashSet<u16>,
        arrived: &mut Vec<u16>,
    ) -> usize {
        let Some(&header) = datagram.first() else {
            return 0;
        };
        let property = header & 0x1f;
        if property == PacketProperty::Merged as u8 {
            let mut pos = 1usize;
            let mut fresh = 0usize;
            while pos + 2 <= datagram.len() {
                let size = u16::from_le_bytes([datagram[pos], datagram[pos + 1]]) as usize;
                pos += 2;
                if size == 0 || pos + size > datagram.len() {
                    break;
                }
                fresh += collect_reliable_sequences(&datagram[pos..pos + size], seen, arrived);
                pos += size;
            }
            return fresh;
        }
        if property != PacketProperty::Channeled as u8 || datagram.len() < 4 {
            return 0;
        }
        let sequence = u16::from_le_bytes([datagram[1], datagram[2]]);
        arrived.push(sequence);
        usize::from(seen.insert(sequence))
    }

    fn packet_has_ack(datagram: &[u8], channel_id: u8, sequence: u16) -> bool {
        let Some(&header) = datagram.first() else {
            return false;
        };
        match header & 0x1f {
            value if value == PacketProperty::Merged as u8 => {
                let mut pos = 1usize;
                while pos + 2 <= datagram.len() {
                    let size = u16::from_le_bytes([datagram[pos], datagram[pos + 1]]) as usize;
                    pos += 2;
                    if size == 0 || pos + size > datagram.len() {
                        break;
                    }
                    if packet_has_ack(&datagram[pos..pos + size], channel_id, sequence) {
                        return true;
                    }
                    pos += size;
                }
                false
            }
            value if value == PacketProperty::Ack as u8 => {
                datagram.len() >= 5
                    && datagram[3] == channel_id
                    && ack_bit(&datagram[4..], sequence as usize % DEFAULT_WINDOW_SIZE)
            }
            _ => false,
        }
    }

    #[tokio::test]
    async fn peer_ids_wrap_exhaust_and_reuse_only_after_cleanup() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.next_peer_id.store(u16::MAX, Ordering::SeqCst);
        assert_eq!(handle.allocate_peer_id().unwrap(), u16::MAX);
        assert_eq!(handle.allocate_peer_id().unwrap(), 0);
        handle.retire_peer_id(u16::MAX);
        // Mark the remaining namespace occupied without creating 65536 sockets.
        let peer = test_peer_state(1);
        for id in 0..=u16::MAX {
            handle.peers.insert(id, peer.clone());
        }
        assert!(matches!(
            handle.allocate_peer_id(),
            Err(TransportError::PeerIdExhausted)
        ));
        // Accept propagates exhaustion without publishing address or peer state.
        let request = ConnectionRequest {
            remote_addr: loopback_addr(42),
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        };
        assert!(matches!(
            handle.accept(&request).await,
            Err(TransportError::PeerIdExhausted)
        ));
        assert!(!handle.by_addr.contains_key(&request.remote_addr));
        handle.peers.remove(&7);
        // Even when it is absent from peers, retirement must protect queued references.
        handle.allocated_peer_ids.lock().insert(7);
        handle.retire_peer_id(7);
        assert!(matches!(
            handle.allocate_peer_id(),
            Err(TransportError::PeerIdExhausted)
        ));
        handle.recycle_peer_id(7);
        handle.recycle_peer_id(7);
        assert_eq!(handle.allocate_peer_id().unwrap(), 7);
        assert!(matches!(
            handle.allocate_peer_id(),
            Err(TransportError::PeerIdExhausted)
        ));
        handle.peers.clear();
        handle.shutdown();
    }

    #[tokio::test]
    async fn concurrent_accepts_publish_unique_ids() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for port in 10000..10032 {
            let handle = handle.clone();
            tasks.spawn(async move {
                handle
                    .accept(&ConnectionRequest {
                        remote_addr: loopback_addr(port),
                        payload: Bytes::new(),
                        connection_number: 0,
                        connect_time: 1,
                        local_peer_id: 0,
                    })
                    .await
                    .unwrap()
            });
        }
        let mut ids = HashSet::new();
        while let Some(result) = tasks.join_next().await {
            assert!(ids.insert(result.unwrap()));
        }
        assert_eq!(ids.len(), 32);
        assert_eq!(handle.peers.len(), 32);
        assert_eq!(handle.by_addr.len(), 32);
        handle.shutdown();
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

    #[tokio::test]
    async fn invalid_fragment_retires_session_and_publishes_cleanup_event() {
        let (handle, tx, _) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                .await
                .unwrap();
        let mut lifecycle = handle.enable_lifecycle_event_queues(4, 1).unwrap();
        let request_addr = loopback_addr(5001);
        process_packet(&handle, &tx, request_addr, &admission_packet(91))
            .await
            .unwrap();
        let request = match lifecycle.connections.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!("expected connection request"),
        };
        let session = handle.accept_session(&request).await.unwrap();
        let peer = session.state.clone();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

        // Retain unrelated reorder data so retirement also proves its budget is released.
        peer.remote_ordered_sequence.lock().insert(
            channel_id,
            OrderedReceiveState {
                future: HashMap::from([(
                    7,
                    RetainedOrderedMessage {
                        payload: Bytes::from_static(b"retained"),
                        fragment: None,
                        _budgets: vec![handle
                            .reorder_budget
                            .try_reserve(&peer.reorder_usage, 8)
                            .unwrap()],
                    },
                )]),
                ..OrderedReceiveState::default()
            },
        );
        peer.ordered_reorder_active.store(true, Ordering::Release);
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

        let fragment_packet = |sequence: u16, total: u16| {
            let mut packet = vec![PacketProperty::Channeled as u8 | 0x80, 0, 0, channel_id];
            packet[1..3].copy_from_slice(&sequence.to_le_bytes());
            packet.extend_from_slice(&5u16.to_le_bytes());
            packet.extend_from_slice(&0u16.to_le_bytes());
            packet.extend_from_slice(&total.to_le_bytes());
            packet.push(b'x');
            packet
        };
        process_packet(&handle, &tx, request_addr, &fragment_packet(0, 2))
            .await
            .unwrap();
        // A full lifecycle queue must delay retirement, not lose its notification.
        handle
            .lifecycle_senders()
            .unwrap()
            .disconnects
            .try_send(ServerEvent::NetworkError("hold lifecycle".into()))
            .unwrap();
        let malformed = fragment_packet(1, 3);
        tokio::time::timeout(
            Duration::from_secs(1),
            process_packet(&handle, &tx, request_addr, &malformed),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(handle.is_current_session(&session));
        assert!(matches!(
            lifecycle.disconnects.recv().await,
            Some(ServerEvent::NetworkError(_))
        ));
        // Uncommitted malformed input retries rejection after capacity becomes free.
        process_packet(&handle, &tx, request_addr, &malformed)
            .await
            .unwrap();

        let (event_peer, captured, reason) = match lifecycle.disconnects.recv().await.unwrap() {
            ServerEvent::PeerDisconnected {
                peer,
                session,
                reason,
            } => (peer, session, reason),
            _ => panic!("expected fragment rejection lifecycle event"),
        };
        assert_eq!(event_peer, session.peer_id());
        assert!(captured.same_connection(&session));
        assert!(matches!(reason, DisconnectReason::Rejected(_)));
        assert!(
            lifecycle.disconnects.try_recv().is_err(),
            "event must be emitted once"
        );
        assert!(handle.peer_session(event_peer).is_none());
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);

        assert!(handle.close_session_admission(&captured));
        captured.wait_for_read_leases().await;
        handle.recycle_peer_id(event_peer);
        let replacement_addr = loopback_addr(5002);
        process_packet(&handle, &tx, replacement_addr, &admission_packet(92))
            .await
            .unwrap();
        let replacement_request = match lifecycle.connections.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!("expected replacement connection request"),
        };
        let replacement = handle.accept_session(&replacement_request).await.unwrap();
        assert_eq!(replacement.peer_id(), event_peer);
        assert!(!handle
            .reject_fragment_session(&tx, &captured)
            .await
            .unwrap());
        assert!(handle.is_current_session(&replacement));
        assert!(lifecycle.disconnects.try_recv().is_err());
        handle.shutdown();
    }

    #[tokio::test]
    async fn invalid_fragment_headers_publish_rejection_instead_of_stalling() {
        let max_payload = LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1]
            - LITENETLIB_FRAGMENTED_HEADER_SIZE;
        for (case, (total, part, size, delivery)) in [
            (129u16, 0u16, 1, DeliveryMethod::ReliableOrdered),
            (1, 0, 1, DeliveryMethod::ReliableOrdered),
            (2, 2, 1, DeliveryMethod::ReliableUnordered),
            (2, 0, 0, DeliveryMethod::ReliableOrdered),
            (2, 0, max_payload + 1, DeliveryMethod::ReliableOrdered),
            (2, 0, 1, DeliveryMethod::ReliableSequenced),
        ]
        .into_iter()
        .enumerate()
        {
            let (handle, tx, _) =
                TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                    .await
                    .unwrap();
            let mut lifecycle = handle.enable_lifecycle_event_queues(4, 1).unwrap();
            let addr = loopback_addr(5100 + case as u16);
            process_packet(&handle, &tx, addr, &admission_packet(100 + case as i64))
                .await
                .unwrap();
            let Some(ServerEvent::ConnectionRequest(request)) = lifecycle.connections.recv().await
            else {
                panic!("expected connection request")
            };
            let session = handle.accept_session(&request).await.unwrap();
            let mut packet = vec![
                PacketProperty::Channeled as u8 | 0x80,
                0,
                0,
                DeliveryMethod::channel_id(channels::CHAT, delivery),
            ];
            packet.extend_from_slice(&5u16.to_le_bytes());
            packet.extend_from_slice(&part.to_le_bytes());
            packet.extend_from_slice(&total.to_le_bytes());
            packet.resize(LITENETLIB_FRAGMENTED_HEADER_SIZE + size, b'x');
            process_packet(&handle, &tx, addr, &packet).await.unwrap();
            let Some(ServerEvent::PeerDisconnected {
                session: retired,
                reason,
                ..
            }) = tokio::time::timeout(Duration::from_secs(1), lifecycle.disconnects.recv())
                .await
                .unwrap()
            else {
                panic!("expected invalid-header rejection")
            };
            assert!(retired.same_connection(&session));
            assert!(matches!(reason, DisconnectReason::Rejected(_)));
            assert!(handle.peer_session(session.peer_id()).is_none());
            assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
            assert!(handle.close_session_admission(&retired));
            retired.wait_for_read_leases().await;
            handle.recycle_peer_id(retired.peer_id());
            handle.shutdown();
        }
    }

    #[tokio::test]
    async fn pending_requests_coalesce_expire_and_recover_capacity() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let (tx, mut rx) = mpsc::channel(8192);
        let packet = admission_packet(1);
        for port in 1..=2000 {
            process_packet(&handle, &tx, loopback_addr(port), &packet)
                .await
                .unwrap();
        }
        assert_eq!(handle.pending_requests.lock().len(), 2000);
        assert_eq!(rx.len(), 2000);
        // A changed timestamp/port cannot bypass per-IP tokens, and each address
        // has only one queued request while core validation is pending.
        for time in 2..100 {
            process_packet(&handle, &tx, loopback_addr(1), &admission_packet(time))
                .await
                .unwrap();
        }
        assert_eq!(rx.len(), 2000);
        let first = match rx.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!(),
        };
        assert!(handle.is_pending_request(&first));
        handle
            .pending_requests
            .lock()
            .get_mut(&first.remote_addr)
            .unwrap()
            .expires_at = Instant::now();
        assert!(!handle.is_pending_request(&first));
        process_packet(&handle, &tx, first.remote_addr, &admission_packet(101))
            .await
            .unwrap();
        assert_eq!(
            handle.pending_requests.lock()[&first.remote_addr].connect_time,
            101
        );
        // Rejecting an old event must not remove the newer generation.
        handle.remove_pending_request(&first);
        assert!(handle
            .pending_requests
            .lock()
            .contains_key(&first.remote_addr));
        handle.pending_requests.lock().clear();
        {
            let mut pending = handle.pending_requests.lock();
            for port in 1..=pre_auth::MAX_PENDING_REQUESTS as u16 {
                pending.insert(
                    loopback_addr(port),
                    PendingRequestInfo {
                        connect_time: 1,
                        connection_number: 0,
                        expires_at: Instant::now() + pre_auth::REQUEST_TTL,
                    },
                );
            }
        }
        process_packet(&handle, &tx, loopback_addr(5000), &packet)
            .await
            .unwrap();
        assert_eq!(
            handle.pending_requests.lock().len(),
            pre_auth::MAX_PENDING_REQUESTS
        );
        assert!(!handle
            .pending_requests
            .lock()
            .contains_key(&loopback_addr(5000)));
        handle
            .pending_requests
            .lock()
            .values_mut()
            .for_each(|request| request.expires_at = Instant::now());
        process_packet(&handle, &tx, loopback_addr(5000), &packet)
            .await
            .unwrap();
        assert_eq!(handle.pending_requests.lock().len(), 1);
        handle.shutdown();
    }

    #[tokio::test]
    async fn replacement_preserves_live_peer_until_admission_capacity_is_reserved() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let addr = loopback_addr(5000);
        let request = ConnectionRequest {
            remote_addr: addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let (tx, mut rx) = mpsc::channel(8192);
        {
            let mut pending = handle.pending_requests.lock();
            for port in 1..=pre_auth::MAX_PENDING_REQUESTS as u16 {
                pending.insert(
                    loopback_addr(port),
                    PendingRequestInfo {
                        connect_time: 1,
                        connection_number: 0,
                        expires_at: Instant::now() + pre_auth::REQUEST_TTL,
                    },
                );
            }
        }
        process_packet(&handle, &tx, addr, &admission_packet(2))
            .await
            .unwrap();
        assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
        assert!(handle.peers.contains_key(&peer));
        assert!(!handle.retired_peer_ids.lock().contains(&peer));
        assert!(rx.try_recv().is_err());
        handle.pending_requests.lock().clear();

        // Pending capacity alone is insufficient: both events must fit in the
        // pre-auth prefix before tearing down the working connection.
        for _ in 0..pre_auth::MAX_PENDING_REQUESTS - 1 {
            tx.try_send(ServerEvent::PeerConnected(peer)).unwrap();
        }
        process_packet(&handle, &tx, addr, &admission_packet(2))
            .await
            .unwrap();
        assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
        assert!(handle.peers.contains_key(&peer));
        assert!(!handle.pending_requests.lock().contains_key(&addr));
        assert_eq!(rx.len(), pre_auth::MAX_PENDING_REQUESTS - 1);
        while rx.try_recv().is_ok() {}
        let (closed_tx, closed_rx) = mpsc::channel(8);
        drop(closed_rx);
        assert!(matches!(
            process_packet(&handle, &closed_tx, addr, &admission_packet(2)).await,
            Err(TransportError::EventChannelClosed)
        ));
        assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
        assert!(handle.peers.contains_key(&peer));
        assert!(!handle.pending_requests.lock().contains_key(&addr));

        process_packet(&handle, &tx, addr, &admission_packet(2))
            .await
            .unwrap();
        assert!(!handle.peers.contains_key(&peer));
        assert!(!handle.by_addr.contains_key(&addr));
        assert!(handle.retired_peer_ids.lock().contains(&peer));
        assert!(
            matches!(rx.recv().await.unwrap(), ServerEvent::PeerDisconnected {
            peer: disconnected,
            reason: DisconnectReason::Remote,
            ..
        } if disconnected == peer)
        );
        let replacement = match rx.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!("replacement must follow disconnect"),
        };
        assert!(handle.is_pending_request(&replacement));
        let replacement_peer = handle.accept(&replacement).await.unwrap();
        assert_ne!(replacement_peer, peer);
        assert_eq!(handle.peers.get(&replacement_peer).unwrap().connect_time, 2);
        handle.shutdown();
    }

    #[tokio::test]
    async fn lifecycle_events_use_separate_queue_while_legacy_queue_is_full() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let mut lifecycle = handle.enable_lifecycle_event_queues(4, 4).unwrap();
        let (tx, mut legacy) = mpsc::channel(1);
        tx.try_send(ServerEvent::PeerConnected(99)).unwrap();

        process_packet(&handle, &tx, loopback_addr(5000), &admission_packet(1))
            .await
            .unwrap();
        let request = match lifecycle.connections.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!("connection request should use lifecycle ingress"),
        };
        assert!(handle.is_pending_request(&request));

        let peer = handle.accept(&request).await.unwrap();
        let mut disconnect = vec![PacketProperty::Disconnect as u8];
        disconnect.extend_from_slice(&1i64.to_le_bytes());
        process_packet(&handle, &tx, request.remote_addr, &disconnect)
            .await
            .unwrap();
        assert!(matches!(
            lifecycle.disconnects.recv().await,
            Some(ServerEvent::PeerDisconnected {
                peer: disconnected,
                reason: DisconnectReason::Remote,
                ..
            }) if disconnected == peer
        ));
        assert!(handle.peers.get(&peer).is_none());
        assert!(matches!(
            legacy.recv().await,
            Some(ServerEvent::PeerConnected(99))
        ));
        handle.shutdown();
    }

    #[tokio::test]
    async fn lifecycle_queue_saturation_preserves_replaced_peer_and_pending_state() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let mut lifecycle = handle.enable_lifecycle_event_queues(1, 1).unwrap();
        let (tx, _legacy) = mpsc::channel(8);
        let addr = loopback_addr(5000);
        let request = ConnectionRequest {
            remote_addr: addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let queued_addr = loopback_addr(5001);
        process_packet(&handle, &tx, queued_addr, &admission_packet(1))
            .await
            .unwrap();
        process_packet(&handle, &tx, addr, &admission_packet(2))
            .await
            .unwrap();
        assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
        assert!(handle.peers.contains_key(&peer));
        assert!(!handle.retired_peer_ids.lock().contains(&peer));
        assert!(!handle.pending_requests.lock().contains_key(&addr));
        assert!(matches!(
            lifecycle.connections.try_recv(),
            Ok(ServerEvent::ConnectionRequest(request)) if request.remote_addr == queued_addr
        ));

        let blocker_addr = loopback_addr(5002);
        let blocker = handle
            .accept(&ConnectionRequest {
                remote_addr: blocker_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let mut disconnect = vec![PacketProperty::Disconnect as u8];
        disconnect.extend_from_slice(&1i64.to_le_bytes());
        process_packet(&handle, &tx, blocker_addr, &disconnect)
            .await
            .unwrap();
        assert_eq!(lifecycle.disconnects.len(), 1);

        let rollback_addr = loopback_addr(5003);
        process_packet(&handle, &tx, addr, &admission_packet(2))
            .await
            .unwrap();
        assert!(!handle.pending_requests.lock().contains_key(&addr));
        assert!(lifecycle.connections.try_recv().is_err());

        process_packet(&handle, &tx, rollback_addr, &admission_packet(1))
            .await
            .unwrap();
        assert!(handle.pending_requests.lock().contains_key(&rollback_addr));
        assert!(matches!(
            lifecycle.connections.try_recv(),
            Ok(ServerEvent::ConnectionRequest(request)) if request.remote_addr == rollback_addr
        ));
        assert!(matches!(
            lifecycle.disconnects.try_recv(),
            Ok(ServerEvent::PeerDisconnected { peer: id, .. }) if id == blocker
        ));
        handle.shutdown();
    }

    #[tokio::test]
    async fn full_connection_queue_does_not_block_remote_disconnect() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let mut lifecycle = handle.enable_lifecycle_event_queues(256, 1).unwrap();
        let (tx, _legacy) = mpsc::channel(8);
        for offset in 0..256u16 {
            process_packet(
                &handle,
                &tx,
                loopback_addr(10_000 + offset),
                &admission_packet(i64::from(offset) + 1),
            )
            .await
            .unwrap();
        }
        assert_eq!(lifecycle.connections.len(), 256);
        assert_eq!(handle.pending_requests.lock().len(), 256);

        let addr = loopback_addr(5000);
        let peer = handle
            .accept(&ConnectionRequest {
                remote_addr: addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let mut disconnect = vec![PacketProperty::Disconnect as u8];
        disconnect.extend_from_slice(&1i64.to_le_bytes());
        process_packet(&handle, &tx, addr, &disconnect)
            .await
            .unwrap();
        assert!(matches!(
            lifecycle.disconnects.try_recv(),
            Ok(ServerEvent::PeerDisconnected { peer: id, .. }) if id == peer
        ));
        assert!(!handle.peers.contains_key(&peer));
        assert_eq!(lifecycle.connections.len(), 256);
        handle.shutdown();
    }

    #[tokio::test]
    async fn lifecycle_queue_must_be_positive_and_installed_once() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        assert!(handle.enable_lifecycle_event_queues(1, 0).is_err());
        assert!(handle.enable_lifecycle_event_queues(0, 1).is_err());
        let _lifecycle = handle.enable_lifecycle_event_queues(1, 1).unwrap();
        assert!(handle.enable_lifecycle_event_queues(1, 1).is_err());
        handle.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_disconnect_and_replacement_publish_disconnect_first() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let (tx, mut rx) = mpsc::channel(8192);
        for port in 5000..5032 {
            let addr = loopback_addr(port);
            let old_peer = handle
                .accept(&ConnectionRequest {
                    remote_addr: addr,
                    payload: Bytes::new(),
                    connection_number: 0,
                    connect_time: 1,
                    local_peer_id: 0,
                })
                .await
                .unwrap();
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let mut tasks = tokio::task::JoinSet::new();
            for replacement in [false, true] {
                let handle = handle.clone();
                let tx = tx.clone();
                let barrier = barrier.clone();
                tasks.spawn(async move {
                    barrier.wait().await;
                    let packet = if replacement {
                        admission_packet(2)
                    } else {
                        let mut packet = vec![PacketProperty::Disconnect as u8];
                        packet.extend_from_slice(&1i64.to_le_bytes());
                        packet
                    };
                    process_packet(&handle, &tx, addr, &packet).await.unwrap();
                });
            }
            while let Some(result) = tasks.join_next().await {
                result.unwrap();
            }
            assert!(
                matches!(rx.recv().await.unwrap(), ServerEvent::PeerDisconnected {
                peer, reason: DisconnectReason::Remote,
                ..
            } if peer == old_peer)
            );
            let request = match rx.recv().await.unwrap() {
                ServerEvent::ConnectionRequest(request) => request,
                _ => panic!("replacement must follow the old peer's disconnect"),
            };
            assert!(rx.try_recv().is_err());
            assert!(handle.is_pending_request(&request));
            assert!(!handle.peers.contains_key(&old_peer));
            assert!(!handle.by_addr.contains_key(&addr));
            assert!(handle.retired_peer_ids.lock().contains(&old_peer));
        }
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn blocked_ack_preserves_the_merged_unreliable_tail_even_with_a_full_queue() {
        for compact in [false, true] {
            for full in [false, true] {
                let (handle, tx, _rx) =
                    TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                        .await
                        .unwrap();
                let peer = test_peer_state(1);
                let addr = peer.addr;
                handle.test_blocked_send_addrs.write().insert(addr);
                handle.by_addr.insert(addr, peer.id);
                handle.peers.insert(peer.id, peer);
                if full {
                    tx.try_send(ServerEvent::PeerConnected(1)).unwrap();
                }
                let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
                let recorded = seen.clone();
                handle.set_realtime_handler(Some(Arc::new(move |event, _| {
                    if let ServerEvent::Message { payload, .. } = event {
                        recorded.lock().push(payload[0]);
                    }
                    true
                })));
                let channel =
                    DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
                let packets = build_send_datagrams(
                    0,
                    1200,
                    compact,
                    vec![
                        vec![PacketProperty::Channeled as u8, 1, 0, channel, 42],
                        vec![PacketProperty::Unreliable as u8, channels::VOICE, 43],
                    ],
                );
                assert_eq!(packets.len(), 1);
                let property = if compact {
                    PacketProperty::CompactMerged
                } else {
                    PacketProperty::Merged
                };
                assert_eq!(packets[0][0], property as u8);
                time::timeout(
                    Duration::from_secs(1),
                    process_packet(&handle, &tx, addr, &packets[0]),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(*seen.lock(), [42, 43]);
                assert_eq!(handle.stats_snapshot().raw_send_would_block, 2);
                handle.shutdown();
            }
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn nat_host_receives_introduction_while_the_client_send_is_blocked() {
        let (handle, _tx, _rx) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                .await
                .unwrap();
        let host = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let a = host.local_addr().unwrap();
        let b = client.local_addr().unwrap();
        handle.test_blocked_send_addrs.write().insert(b);
        time::timeout(Duration::from_secs(2), async {
            let receive = async {
                let mut buf = [0; 256];
                let n = host.recv(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], build_nat_introduce_response(b, b, "token", 3));
                assert!(handle.stats_snapshot().raw_send_would_block > 0);
                handle.test_blocked_send_addrs.write().remove(&b);
                let n = client.recv(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], build_nat_introduce_response(a, a, "token", 2));
            };
            let (result, ()) = tokio::join!(
                handle.send_nat_introduce(a, a, 2, b, b, 3, "token"),
                receive
            );
            result.unwrap();
        })
        .await
        .unwrap();
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn blocked_ack_does_not_stall_other_peers_or_lose_a_sequenced_event() {
        let (handle, _tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
                .await
                .unwrap();
        let server = handle.local_addr().unwrap();
        let first = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let second = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        for (id, socket) in [(1, &first), (2, &second)] {
            let addr = socket.local_addr().unwrap();
            let mut peer = test_peer_state(id);
            Arc::get_mut(&mut peer).unwrap().addr = addr;
            handle.by_addr.insert(addr, id);
            handle.peers.insert(id, peer);
        }
        let addr = first.local_addr().unwrap();
        handle.test_blocked_send_addrs.write().insert(addr);
        let channel = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
        let packet = [PacketProperty::Channeled as u8, 1, 0, channel, 42];
        first.send_to(&packet, server).await.unwrap();
        let event = time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap();
        assert!(
            matches!(event, Some(ServerEvent::Message { peer: 1, payload, .. }) if payload[..] == [42])
        );

        second
            .send_to(&build_ping_packet(0, 7), server)
            .await
            .unwrap();
        let mut buf = [0; 32];
        let n = time::timeout(Duration::from_secs(1), second.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..3], &[PacketProperty::Pong as u8, 7, 0]);
        assert!(is_valid_pong(&buf[..n]));
        assert_eq!(handle.stats_snapshot().raw_send_would_block, 2);

        handle.test_blocked_send_addrs.write().remove(&addr);
        first.send_to(&packet, server).await.unwrap();
        let n = time::timeout(Duration::from_secs(1), first.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], &build_reliable_sequenced_ack(0, channel, 1));
        assert!(events.try_recv().is_err());
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn receiver_sentinel_exits_on_shutdown_even_before_first_poll() {
        for poll_first in [false, true] {
            let stopping = Arc::new(Notify::new());
            let (tx, rx) = tokio::sync::oneshot::channel();
            spawn_receiver_sentinel(stopping.clone(), tx);
            if poll_first {
                tokio::task::yield_now().await;
            }
            stopping.notify_waiters();
            // The Tokio runtime is still live. Only the sentinel can drop tx.
            assert!(time::timeout(Duration::from_secs(1), rx)
                .await
                .unwrap()
                .is_err());
        }
    }

    #[tokio::test]
    async fn shutdown_releases_idle_receive_workers_without_network_traffic() {
        for workers in [1, 2] {
            let (handle, tx, mut rx) =
                TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, workers)
                    .await
                    .unwrap();
            drop(tx);
            tokio::task::yield_now().await;
            handle.shutdown();
            assert!(time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn sync_and_async_dispatch_distinguish_closed_from_full_lossy_queues() {
        let (handle, tx, rx) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 0)
                .await
                .unwrap();
        let peer = test_peer_state(1);
        let addr = peer.addr;
        handle.by_addr.insert(addr, peer.id);
        handle.peers.insert(peer.id, peer);
        let mut packet = [PacketProperty::Unreliable as u8, channels::VOICE, 42];
        tx.try_send(ServerEvent::PeerConnected(1)).unwrap();
        assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet).unwrap());
        process_packet_in_place(&handle, &tx, addr, &mut packet)
            .await
            .unwrap();
        drop(rx);
        assert!(matches!(
            try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet),
            Err(TransportError::EventChannelClosed)
        ));
        assert!(matches!(
            process_packet_in_place(&handle, &tx, addr, &mut packet).await,
            Err(TransportError::EventChannelClosed)
        ));
        handle.set_realtime_handler(Some(Arc::new(|_, _| true)));
        assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet).unwrap());
        handle.shutdown();
    }

    #[tokio::test]
    async fn sync_dispatch_validates_pong_and_leaves_other_datagrams_for_async_dispatch() {
        let (handle, tx, mut rx) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 0)
                .await
                .unwrap();
        let peer = test_peer_state(1);
        let addr = peer.addr;
        handle.by_addr.insert(addr, peer.id);
        handle.peers.insert(peer.id, peer.clone());
        let before = Instant::now() - Duration::from_millis(10);
        *peer.last_seen.lock() = before;
        let mut pong = [PacketProperty::Pong as u8; 11];
        assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut pong[..10]).unwrap());
        assert_eq!(*peer.last_seen.lock(), before);
        assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut pong).unwrap());
        assert!(*peer.last_seen.lock() > before);
        let mut ping = build_ping_packet(0, 42);
        assert!(!try_dispatch_sync_datagram(&handle, &tx, addr, &mut ping).unwrap());
        assert_eq!(ping, build_ping_packet(0, 42));
        let mut query = vec![0; SERVER_INFO_MIN_REQUEST_BYTES];
        query[..4].copy_from_slice(&SERVER_INFO_QUERY_MAGIC.to_le_bytes());
        query[4..6].copy_from_slice(&SERVER_INFO_PROTOCOL_VERSION.to_le_bytes());
        assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut query).unwrap());
        assert!(matches!(
            rx.try_recv(),
            Ok(ServerEvent::UnconnectedRequest { .. })
        ));
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn blocking_receiver_observes_runtime_drop_even_with_ready_datagrams() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let socket = std::net::UdpSocket::bind(loopback_addr(0)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let addr = socket.local_addr().unwrap();
        socket
            .send_to(&[PacketProperty::Unreliable as u8], addr)
            .unwrap();
        let (tx, _rx) = mpsc::channel(1);
        let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
        drop(drop_tx);
        blocking_read_thread(
            handle.clone(),
            tx,
            Arc::new(socket),
            tokio::runtime::Handle::current(),
            drop_rx,
        );
        assert_eq!(handle.stats_snapshot().raw_packets_received, 0);
        handle.shutdown();
    }

    #[tokio::test]
    async fn preauth_queue_is_bounded_without_blocking_receive_workers() {
        let (tx, mut rx) = mpsc::channel(8192);
        for _ in 0..pre_auth::MAX_PENDING_REQUESTS {
            assert!(enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
        }
        assert!(!enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
        assert_eq!(rx.len(), pre_auth::MAX_PENDING_REQUESTS);
        rx.recv().await.unwrap();
        assert!(enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
    }

    #[tokio::test]
    async fn preauth_info_and_nat_ingress_are_limited_without_changing_payloads() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let (tx, mut rx) = mpsc::channel(128);
        let mut query = vec![0; SERVER_INFO_MIN_REQUEST_BYTES];
        query[0..4].copy_from_slice(&SERVER_INFO_QUERY_MAGIC.to_le_bytes());
        query[4..6].copy_from_slice(&SERVER_INFO_PROTOCOL_VERSION.to_le_bytes());
        query[6..8].copy_from_slice(&0xCAFEu16.to_le_bytes());
        for port in 1..=32 {
            process_packet(&handle, &tx, loopback_addr(port), &query)
                .await
                .unwrap();
        }
        assert_eq!(rx.len(), 1);
        match rx.recv().await.unwrap() {
            ServerEvent::UnconnectedRequest { nonce, payload, .. } => {
                assert_eq!(nonce, 0xCAFE);
                assert_eq!(payload.as_ref(), query);
            }
            _ => panic!(),
        }
        let mut nat = vec![PacketProperty::NatMessage as u8];
        nat.extend_from_slice(&NAT_INTRODUCE_REQUEST_HASH.to_le_bytes());
        write_litenet_endpoint(&mut nat, loopback_addr(1234));
        write_litenet_string(&mut nat, "token");
        for port in 1..=100 {
            process_packet(&handle, &tx, loopback_addr(port), &nat)
                .await
                .unwrap();
        }
        assert_eq!(rx.len(), 32);
        handle.shutdown();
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

    #[tokio::test]
    async fn reliable_ordered_fragments_reassemble_after_udp_reordering_and_retry_full_queue() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                .await
                .unwrap();
        let server_addr = handle.local_addr().unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 0x1020_3040,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();
        let mut datagram = vec![0; 65_535];
        let _ =
            tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut datagram)).await;

        // Occupy the sole application slot. The completed reassembly must stay budgeted and
        // drain after this slot becomes available.
        tx.try_send(ServerEvent::NetworkError("hold ingress".into()))
            .unwrap();
        let payload = (0..16 * 1024).map(|n| (n % 251) as u8).collect::<Vec<_>>();
        let chunks = payload
            .chunks(RELIABLE_FRAGMENT_PAYLOAD_SIZE)
            .collect::<Vec<_>>();
        let total = chunks.len() as u16;
        let channel_id =
            DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
        let send_part = |part: usize| {
            let mut packet =
                Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + chunks[part].len());
            packet.push(PacketProperty::Channeled as u8 | 0x80);
            packet.extend_from_slice(&(part as u16).to_le_bytes());
            packet.push(channel_id);
            packet.extend_from_slice(&0x5151u16.to_le_bytes());
            packet.extend_from_slice(&(part as u16).to_le_bytes());
            packet.extend_from_slice(&total.to_le_bytes());
            packet.extend_from_slice(chunks[part]);
            packet
        };

        // Lose part 2 initially, send the later ordered parts ahead of it, and duplicate part 1.
        client.send_to(&send_part(0), server_addr).await.unwrap();
        client.send_to(&send_part(1), server_addr).await.unwrap();
        for part in 3..chunks.len() {
            client.send_to(&send_part(part), server_addr).await.unwrap();
        }
        client.send_to(&send_part(1), server_addr).await.unwrap();
        client.send_to(&send_part(2), server_addr).await.unwrap();

        let final_sequence = total - 1;
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let retained_complete = {
                    let receive = peer.remote_ordered_sequence.lock();
                    receive.get(&channel_id).is_some_and(|state| {
                        state.expected == final_sequence
                            && state
                                .future
                                .get(&final_sequence)
                                .is_some_and(|m| m.payload.as_ref() == payload)
                    })
                };
                if retained_complete {
                    break;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("full queue should retain completed message at expected sequence");
        assert!(ack_bit(
            &peer.outgoing_acks.lock()[&channel_id].bits,
            final_sequence as usize % DEFAULT_WINDOW_SIZE
        ));

        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::NetworkError(_))
        ));
        let event = tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .expect("retained completed image should retry after queue frees")
            .unwrap();
        assert!(
            matches!(event, ServerEvent::Message { payload: received, delivery: DeliveryMethod::ReliableOrdered, .. } if received.as_ref() == payload)
        );
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert!(peer.incoming_fragments.lock().assemblies.is_empty());
        handle.shutdown();
    }

    #[test]
    fn fragment_headers_and_variable_mtu_sizes_are_bounded() {
        let channel_id =
            DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
        let mut malformed = vec![PacketProperty::Channeled as u8 | 0x80, 0, 0, channel_id];
        malformed.extend_from_slice(&[1, 0, 0, 0, 1, 0]);
        malformed.extend_from_slice(b"x");
        // Complete malformed metadata reaches the session rejection path.
        assert!(parse_message_packet(PacketProperty::Channeled, &malformed).is_some());
        assert!(parse_message_packet(PacketProperty::Channeled, &malformed[..9]).is_none());

        let budget = Arc::new(ReorderBudget::default());
        let peer = Arc::new(PeerReorderUsage::default());
        let mut state = IncomingFragmentState::default();
        let fragment = IncomingFragment {
            id: 7,
            part: 1,
            total: 2,
        };
        state
            .insert(
                channel_id,
                fragment,
                Bytes::from(vec![1; 1200]),
                budget.try_reserve(&peer, 1200).unwrap(),
                &budget,
                &peer,
                &[],
            )
            .unwrap();
        let error = state.insert(
            channel_id,
            IncomingFragment {
                id: 7,
                part: 0,
                total: 2,
            },
            Bytes::from(vec![2; 1014]),
            budget.try_reserve(&peer, 1014).unwrap(),
            &budget,
            &peer,
            &[],
        );
        assert!(
            matches!(error, Err(FragmentInsertError::Invalid(_, _))),
            "final-first data larger than the later non-final MTU must reject"
        );
        assert_eq!(state.assemblies.len(), 1);
        assert!(state.bytes <= MAX_INCOMING_FRAGMENT_BYTES_PER_PEER);

        let mut bounded = IncomingFragmentState::default();
        for id in 0..MAX_INCOMING_FRAGMENT_ASSEMBLIES as u16 {
            bounded
                .insert(
                    channel_id,
                    IncomingFragment {
                        id,
                        part: 0,
                        total: 2,
                    },
                    Bytes::from_static(b"x"),
                    budget.try_reserve(&peer, 1).unwrap(),
                    &budget,
                    &peer,
                    &[],
                )
                .unwrap();
        }
        let fifth = bounded.insert(
            channel_id,
            IncomingFragment {
                id: 99,
                part: 0,
                total: 2,
            },
            Bytes::from_static(b"x"),
            budget.try_reserve(&peer, 1).unwrap(),
            &budget,
            &peer,
            &[],
        );
        assert!(matches!(fifth, Err(FragmentInsertError::Limit(_, _))));
        assert_eq!(bounded.assemblies.len(), MAX_INCOMING_FRAGMENT_ASSEMBLIES);
        assert!(budget.snapshot().retained_bytes < MAX_ORDERED_REORDER_BYTES_GLOBAL);
    }

    #[test]
    fn reliable_fragment_sender_matches_receiver_message_bounds() {
        let peer = test_peer_state(0);
        enqueue_reliable_payload(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            &vec![1; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES],
        );
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let outgoing = peer.outgoing_reliable.lock();
        assert_eq!(outgoing[&channel_id].len(), MAX_INCOMING_FRAGMENT_PARTS);
        assert!(outgoing[&channel_id]
            .iter()
            .all(|packet| packet.fragment.is_some()));
        drop(outgoing);

        peer.outgoing_reliable.lock().clear();
        peer.queued_reliable_bytes.store(0, Ordering::Relaxed);
        peer.queued_reliable_packets.store(0, Ordering::Relaxed);
        assert!(!enqueue_reliable_payload(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            &vec![1; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES + 1],
        ));
        assert!(!peer.outgoing_reliable.lock().contains_key(&channel_id));
    }

    #[tokio::test]
    async fn ordered_realtime_handler_can_close_its_session_reentrantly() {
        let (handle, tx, _events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 4, 1)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.by_addr.insert(peer.addr, peer.id);
        let callback_handle = handle.clone();
        handle.set_realtime_handler(Some(Arc::new(move |_, session| {
            assert!(session.state.remote_ordered_sequence.try_lock().is_some());
            assert!(callback_handle.close_session_admission(&session));
            true
        })));

        let event = ServerEvent::Message {
            peer: peer.id,
            session: PeerSession {
                peer: peer.id,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from_static(b"reentrant-close"),
        };
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        tokio::time::timeout(
            Duration::from_secs(1),
            tokio::task::spawn_blocking({
                let handle = handle.clone();
                let tx = tx.clone();
                let peer = peer.clone();
                move || {
                    admit_reliable_ordered(
                        &handle,
                        &tx,
                        peer.id,
                        &peer,
                        channel_id,
                        0,
                        || event,
                        None,
                    )
                }
            }),
        )
        .await
        .expect("session cleanup from the ordered callback must not deadlock")
        .expect("ordered callback task must finish")
        .unwrap();
        assert!(peer.read_gate.is_closed());
    }

    #[tokio::test]
    async fn reentrant_session_close_releases_buffered_ordered_budget_after_cursor_unlock() {
        let (mut handle, tx, _events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
                .await
                .unwrap();
        handle.shutdown();
        handle.reorder_budget = Arc::new(ReorderBudget {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits: ReorderBudgetLimits {
                packets: 1,
                bytes: 1_024,
                peer_packets: 1,
                peer_bytes: 1_024,
            },
        });
        let old_peer = test_peer_state(0);
        handle.peers.insert(old_peer.id, old_peer.clone());
        handle.by_addr.insert(old_peer.addr, old_peer.id);

        let callback_handle = handle.clone();
        handle.set_realtime_handler(Some(Arc::new(move |_, session| {
            assert!(callback_handle.close_session_admission(&session));
            true
        })));
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let first = build_outbound_packet(
            &old_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"first",
        );
        let second = build_outbound_packet(
            &old_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"buffered",
        );
        process_packet(&handle, &tx, old_peer.addr, &second.bytes)
            .await
            .unwrap();
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
        assert!(old_peer.remote_ordered_sequence.lock()[&channel_id]
            .future
            .contains_key(&1));

        tokio::time::timeout(
            Duration::from_secs(1),
            process_packet(&handle, &tx, old_peer.addr, &first.bytes),
        )
        .await
        .expect("reentrant cleanup must not block receive")
        .unwrap();
        assert!(old_peer.read_gate.is_closed());
        assert!(handle.peers.contains_key(&old_peer.id));
        assert!(old_peer.remote_ordered_sequence.lock().is_empty());
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert!(!ack_bit(
            &old_peer.outgoing_acks.lock()[&channel_id].bits,
            0
        ));

        // Retaining the closed PeerState must not retain its global budget reservation.
        // A distinct peer can immediately consume the entire one-packet shared budget.
        let new_addr = loopback_addr(4297);
        let mut new_peer = test_peer_state(1);
        Arc::get_mut(&mut new_peer).unwrap().addr = new_addr;
        handle.peers.insert(new_peer.id, new_peer.clone());
        handle.by_addr.insert(new_addr, new_peer.id);
        let _ = build_outbound_packet(
            &new_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"new-first",
        );
        let new_second = build_outbound_packet(
            &new_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"new-buffered",
        );
        process_packet(&handle, &tx, new_addr, &new_second.bytes)
            .await
            .unwrap();
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
        assert!(old_peer.remote_ordered_sequence.lock().is_empty());
        assert_eq!(
            old_peer
                .reorder_usage
                .retained_bytes
                .load(Ordering::Relaxed),
            0
        );
        handle.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_close_wins_before_final_ordered_commit_ack_and_event() {
        let (mut handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
                .await
                .unwrap();
        handle.shutdown();
        handle.reorder_budget = Arc::new(ReorderBudget {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits: ReorderBudgetLimits {
                packets: 1,
                bytes: 1_024,
                peer_packets: 1,
                peer_bytes: 1_024,
            },
        });
        let old_peer = test_peer_state(0);
        handle.peers.insert(old_peer.id, old_peer.clone());
        handle.by_addr.insert(old_peer.addr, old_peer.id);
        handle.set_realtime_handler(Some(Arc::new(|_, session| {
            assert!(session.state.remote_ordered_sequence.try_lock().is_some());
            false
        })));
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let first = build_outbound_packet(
            &old_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"head",
        );
        let second = build_outbound_packet(
            &old_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"future",
        );
        process_packet(&handle, &tx, old_peer.addr, &second.bytes)
            .await
            .unwrap();
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

        let barrier = Arc::new(std::sync::Barrier::new(2));
        *old_peer.read_gate.before_ordered_commit.lock() = Some(barrier.clone());
        let worker_handle = handle.clone();
        let worker_tx = tx.clone();
        let worker_addr = old_peer.addr;
        let first_packet = first.bytes;
        let worker = tokio::spawn(async move {
            process_packet(&worker_handle, &worker_tx, worker_addr, &first_packet).await
        });

        // The worker has passed the preliminary session check and callback, but has not yet
        // entered the atomic final check/commit/ACK/event-admission section.
        barrier.wait();
        assert!(handle.close_session_admission(&handle.peer_session(old_peer.id).unwrap()));
        barrier.wait();
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .expect("receive must finish after close wins the final admission race")
            .unwrap()
            .unwrap();

        assert!(handle.peers.contains_key(&old_peer.id));
        assert!(old_peer.remote_ordered_sequence.lock().is_empty());
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert_eq!(
            old_peer
                .reorder_usage
                .retained_bytes
                .load(Ordering::Relaxed),
            0
        );
        assert!(!ack_bit(
            &old_peer.outgoing_acks.lock()[&channel_id].bits,
            0
        ));
        assert!(events.try_recv().is_err());

        let new_addr = loopback_addr(4297);
        let mut new_peer = test_peer_state(1);
        Arc::get_mut(&mut new_peer).unwrap().addr = new_addr;
        handle.peers.insert(new_peer.id, new_peer.clone());
        handle.by_addr.insert(new_addr, new_peer.id);
        let _new_head = build_outbound_packet(
            &new_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"new-head",
        );
        let new_future = build_outbound_packet(
            &new_peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"new-future",
        );
        process_packet(&handle, &tx, new_addr, &new_future.bytes)
            .await
            .unwrap();
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
        handle.shutdown();
    }

    #[tokio::test]
    async fn ordered_fragment_capacity_pressure_is_retryable() {
        let (handle, tx, _events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 4, 1)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let budget = &handle.reorder_budget;
        for id in 0..MAX_INCOMING_FRAGMENT_ASSEMBLIES as u16 {
            peer.incoming_fragments
                .lock()
                .insert(
                    channel_id,
                    IncomingFragment {
                        id,
                        part: 0,
                        total: 2,
                    },
                    Bytes::from_static(b"x"),
                    budget.try_reserve(&peer.reorder_usage, 1).unwrap(),
                    budget,
                    &peer.reorder_usage,
                    &[],
                )
                .unwrap();
        }
        let event = || ServerEvent::Message {
            peer: peer.id,
            session: PeerSession {
                peer: peer.id,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from_static(b"x"),
        };
        let fragment = Some(IncomingFragment {
            id: 99,
            part: 0,
            total: 2,
        });
        admit_reliable_ordered(&handle, &tx, peer.id, &peer, channel_id, 0, event, fragment)
            .unwrap();
        assert_eq!(peer.remote_ordered_sequence.lock()[&channel_id].expected, 0);
        assert!(!peer.outgoing_acks.lock().contains_key(&channel_id));

        peer.incoming_fragments
            .lock()
            .insert(
                channel_id,
                IncomingFragment {
                    id: 0,
                    part: 1,
                    total: 2,
                },
                Bytes::from_static(b"y"),
                budget.try_reserve(&peer.reorder_usage, 1).unwrap(),
                budget,
                &peer.reorder_usage,
                &[],
            )
            .unwrap();
        admit_reliable_ordered(&handle, &tx, peer.id, &peer, channel_id, 0, event, fragment)
            .unwrap();
        assert_eq!(peer.remote_ordered_sequence.lock()[&channel_id].expected, 1);
        assert!(peer.outgoing_acks.lock()[&channel_id].dirty);
    }

    #[tokio::test]
    async fn ordered_fragment_reserves_completion_reorder_capacity_globally_and_per_peer() {
        for global in [false, true] {
            for constrain_bytes in [false, true] {
                let (mut handle, tx, mut events) =
                    TransportHandle::bind_with_options(loopback_addr(0), true, true, 16, 1)
                        .await
                        .unwrap();
                handle.shutdown();
                let payload_bytes = 10;
                let retained_bytes = 3 * (payload_bytes + ORDERED_REORDER_ENTRY_OVERHEAD)
                    + (std::mem::size_of::<Option<Bytes>>() * 3 + ORDERED_REORDER_ENTRY_OVERHEAD);
                handle.reorder_budget = ReorderBudget::with_limits(ReorderBudgetLimits {
                    packets: if global && !constrain_bytes { 4 } else { 64 },
                    bytes: if global && constrain_bytes {
                        retained_bytes
                    } else {
                        1_000_000
                    },
                    peer_packets: if !global && !constrain_bytes { 4 } else { 64 },
                    peer_bytes: if !global && constrain_bytes {
                        retained_bytes
                    } else {
                        1_000_000
                    },
                });
                let peer = test_peer_state(0);
                let other_addr = loopback_addr(4297);
                let mut other = test_peer_state(1);
                Arc::get_mut(&mut other).unwrap().addr = other_addr;
                handle.peers.insert(peer.id, peer.clone());
                handle.peers.insert(other.id, other.clone());
                handle.by_addr.insert(peer.addr, peer.id);
                handle.by_addr.insert(other_addr, other.id);

                let assembling_channel =
                    DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
                let blocked_channel =
                    DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
                let packet = |channel_id: u8,
                              sequence: u16,
                              id: u16,
                              part: Option<(u16, u16)>,
                              payload: &[u8]| {
                    let mut bytes = vec![
                        PacketProperty::Channeled as u8 | if part.is_some() { 0x80 } else { 0 },
                    ];
                    bytes.extend_from_slice(&sequence.to_le_bytes());
                    bytes.push(channel_id);
                    if let Some((part, total)) = part {
                        bytes.extend_from_slice(&id.to_le_bytes());
                        bytes.extend_from_slice(&part.to_le_bytes());
                        bytes.extend_from_slice(&total.to_le_bytes());
                    }
                    bytes.extend_from_slice(payload);
                    bytes
                };
                for part in 0..3u16 {
                    let bytes = packet(
                        assembling_channel,
                        part,
                        77,
                        Some((part, 3)),
                        &[part as u8; 10],
                    );
                    process_packet(&handle, &tx, peer.addr, &bytes)
                        .await
                        .unwrap();
                    if part == 0 {
                        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 4);
                        assert_eq!(
                            handle.reorder_budget_snapshot().retained_bytes,
                            retained_bytes
                        );
                        let blocked_addr = if global { other_addr } else { peer.addr };
                        let blocked = packet(blocked_channel, 1, 0, None, b"blocked");
                        process_packet(&handle, &tx, blocked_addr, &blocked)
                            .await
                            .unwrap();
                        let blocked_peer = if global { &other } else { &peer };
                        assert!(!blocked_peer
                            .outgoing_acks
                            .lock()
                            .get(&blocked_channel)
                            .is_some_and(|ack| ack_bit(&ack.bits, 1)));
                    }
                }
                assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
                assert!(matches!(
                    events.recv().await,
                    Some(ServerEvent::Message { .. })
                ));

                // The blocked channel resumes as soon as the completed message releases both
                // packet and byte reservations, including the shared global case.
                let blocked_addr = if global { other_addr } else { peer.addr };
                for sequence in 0..=1 {
                    let bytes = packet(blocked_channel, sequence, 0, None, b"recovered");
                    process_packet(&handle, &tx, blocked_addr, &bytes)
                        .await
                        .unwrap();
                }
                assert!(matches!(
                    events.recv().await,
                    Some(ServerEvent::Message { .. })
                ));
                handle.shutdown();
            }
        }
    }

    #[tokio::test]
    async fn unordered_fragment_reordering_cannot_pin_sender_window_before_earlier_message() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.by_addr.insert(peer.addr, peer.id);
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
        // Sender emits 100 contiguous parts for A, then 100 for B. If B's sequence 100
        // arrives first and is ACKed, its reservation can reject A's sequence 0 while that
        // hole pins sequence 128 behind the sender's 128-packet window.
        let sender = test_peer_state(9);
        enqueue_reliable_payload(
            &sender,
            channels::CHAT,
            DeliveryMethod::ReliableUnordered,
            &vec![0x11; 100 * RELIABLE_FRAGMENT_PAYLOAD_SIZE],
        );
        enqueue_reliable_payload(
            &sender,
            channels::CHAT,
            DeliveryMethod::ReliableUnordered,
            &vec![0x22; 100 * RELIABLE_FRAGMENT_PAYLOAD_SIZE],
        );
        let queued = sender
            .outgoing_reliable
            .lock()
            .get_mut(&channel_id)
            .unwrap()
            .drain(..)
            .collect::<Vec<_>>();
        let packets = queued
            .into_iter()
            .map(|queued| build_queued_reliable_packet(&sender, channel_id, queued).bytes)
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), 200);

        let b_first = &packets[100];
        process_packet(&handle, &tx, peer.addr, b_first)
            .await
            .unwrap();
        assert!(!peer
            .outgoing_acks
            .lock()
            .get(&channel_id)
            .is_some_and(|ack| ack_bit(&ack.bits, 100)));
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert_eq!(reliable_window_capacity(128, Some(0)), 0);

        for packet in &packets[..100] {
            process_packet(&handle, &tx, peer.addr, packet)
                .await
                .unwrap();
        }
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { .. })
        ));
        for packet in &packets[100..] {
            process_packet(&handle, &tx, peer.addr, packet)
                .await
                .unwrap();
        }
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { .. })
        ));
        assert!(ack_bit(&peer.outgoing_acks.lock()[&channel_id].bits, 0));
        assert!(ack_bit(
            &peer.outgoing_acks.lock()[&channel_id].bits,
            199 % DEFAULT_WINDOW_SIZE
        ));
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        handle.shutdown();
    }

    #[tokio::test]
    async fn closed_ordered_receiver_preserves_live_session_and_other_routes() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.by_addr.insert(peer.addr, peer.id);
        let (ordered_tx, ordered_rx) = mpsc::channel(1);
        *handle.ordered_event_sender.write() = Some(ordered_tx);

        let ordered_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let token = handle
            .reorder_budget
            .try_reserve(&peer.reorder_usage, 8)
            .unwrap();
        peer.remote_ordered_sequence.lock().insert(
            ordered_channel,
            OrderedReceiveState {
                future: HashMap::from([(
                    0,
                    RetainedOrderedMessage {
                        payload: Bytes::from_static(b"retained"),
                        fragment: None,
                        _budgets: vec![token],
                    },
                )]),
                ..OrderedReceiveState::default()
            },
        );
        peer.ordered_reorder_active.store(true, Ordering::Release);
        drop(ordered_rx);

        drain_ordered_peer(&handle, &tx, peer.id, &peer, 8)
            .expect("closed ordered receiver is isolated to its route");
        assert!(handle.is_current_peer_state(peer.id, &peer));
        assert!(!peer.read_gate.is_closed());
        assert!(peer.ordered_reorder_active.load(Ordering::Acquire));
        assert!(peer.remote_ordered_sequence.lock()[&ordered_channel]
            .future
            .contains_key(&0));
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

        // The session remains usable for a different delivery route, and closing one
        // ordered event consumer does not emit a false peer disconnect.
        let unordered_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
        let mut packet = vec![PacketProperty::Channeled as u8];
        packet.extend_from_slice(&0u16.to_le_bytes());
        packet.push(unordered_channel);
        packet.extend_from_slice(b"other-route");
        process_packet(&handle, &tx, peer.addr, &packet)
            .await
            .unwrap();
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { .. })
        ));
        assert!(handle.peer_session(peer.id).is_some());
        assert!(!peer.read_gate.is_closed());
        assert!(events.try_recv().is_err());
        handle.shutdown();
    }

    #[tokio::test]
    async fn fragment_reservations_prevent_channel_stalls_and_allow_128_parts() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 256, 1)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.by_addr.insert(peer.addr, peer.id);

        let scene_channel =
            DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
        let chat_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let part_bytes = 1_014;
        let scene_payload = vec![0x31; 66 * part_bytes];
        let chat_payload = vec![0x72; 66 * part_bytes];

        let send_part =
            |channel_id: u8, fragment_id: u16, part: usize, total: usize, body: &[u8]| {
                let mut packet = Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + body.len());
                packet.push(PacketProperty::Channeled as u8 | 0x80);
                packet.extend_from_slice(&(part as u16).to_le_bytes());
                packet.push(channel_id);
                packet.extend_from_slice(&fragment_id.to_le_bytes());
                packet.extend_from_slice(&(part as u16).to_le_bytes());
                packet.extend_from_slice(&(total as u16).to_le_bytes());
                packet.extend_from_slice(body);
                packet
            };
        let receive_part = |channel_id: u8, fragment_id: u16, part: usize, body: &[u8]| {
            let packet = send_part(channel_id, fragment_id, part, 66, body);
            let handle = handle.clone();
            let tx = tx.clone();
            let remote_addr = peer.addr;
            async move { process_packet(&handle, &tx, remote_addr, &packet).await }
        };

        // Reproduce the reported occupancy: retain 65 full-sized parts from one channel,
        // then offer 64 from another. Its first part remains unACKed while the future parts
        // are retained in the ordered window.
        for part in 0..65 {
            receive_part(
                scene_channel,
                11,
                part,
                &scene_payload[part * part_bytes..(part + 1) * part_bytes],
            )
            .await
            .unwrap();
        }
        assert_eq!(
            peer.incoming_fragments.lock().reserved_bytes,
            66 * part_bytes
        );
        for part in 0..64 {
            receive_part(
                chat_channel,
                22,
                part,
                &chat_payload[part * part_bytes..(part + 1) * part_bytes],
            )
            .await
            .unwrap();
        }
        assert_eq!(peer.incoming_fragments.lock().assemblies.len(), 1);
        assert!(!ack_bit(&peer.outgoing_acks.lock()[&chat_channel].bits, 0));
        assert!(ack_bit(&peer.outgoing_acks.lock()[&chat_channel].bits, 1));

        // The admitted assembly has reserved enough capacity to finish. Once complete, its
        // reservation is released and retransmitting the missing part unlocks the second.
        receive_part(scene_channel, 11, 65, &scene_payload[65 * part_bytes..])
            .await
            .unwrap();
        assert_eq!(peer.incoming_fragments.lock().reserved_bytes, 0);
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == scene_payload
        ));

        receive_part(chat_channel, 22, 0, &chat_payload[..part_bytes])
            .await
            .unwrap();
        for part in 64..66 {
            receive_part(
                chat_channel,
                22,
                part,
                &chat_payload[part * part_bytes..(part + 1) * part_bytes],
            )
            .await
            .unwrap();
        }
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == chat_payload
        ));
        assert_eq!(peer.incoming_fragments.lock().reserved_bytes, 0);

        // Keep the normal sender/receiver maximum aligned: 128 initial-MTU fragments fit
        // within the byte budget and reassemble through the same receive path.
        let boundary_channel =
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
        let boundary_payload = vec![0xA5; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES];
        for part in 0..MAX_INCOMING_FRAGMENT_PARTS {
            let start = part * RELIABLE_FRAGMENT_PAYLOAD_SIZE;
            let end = (start + RELIABLE_FRAGMENT_PAYLOAD_SIZE).min(boundary_payload.len());
            let packet = send_part(
                boundary_channel,
                33,
                part,
                MAX_INCOMING_FRAGMENT_PARTS,
                &boundary_payload[start..end],
            );
            // send_part encodes the same part sequence and metadata used by the wire.
            process_packet(&handle, &tx, peer.addr, &packet)
                .await
                .unwrap();
        }
        assert!(matches!(
            events.recv().await,
            Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == boundary_payload
        ));
        assert!(peer.incoming_fragments.lock().assemblies.is_empty());
        assert_eq!(peer.incoming_fragments.lock().reserved_bytes, 0);
    }

    #[test]
    fn concurrent_fragment_starts_cannot_overbook_reservations_and_cleanup_releases_them() {
        const WORKERS: usize = 8;
        let peer = test_peer_state(0);
        let reorder_budget = Arc::new(ReorderBudget::default());
        let peer_usage = Arc::new(PeerReorderUsage::default());
        let barrier = Arc::new(std::sync::Barrier::new(WORKERS));
        let mut workers = Vec::new();
        for worker in 0..WORKERS {
            let peer = peer.clone();
            let reorder_budget = reorder_budget.clone();
            let peer_usage = peer_usage.clone();
            let barrier = barrier.clone();
            workers.push(std::thread::spawn(move || {
                let channel_id = (worker as u8) * 4;
                let payload = Bytes::from(vec![worker as u8; 1_014]);
                let budget = reorder_budget
                    .try_reserve(&peer_usage, payload.len())
                    .unwrap();
                barrier.wait();
                peer.incoming_fragments.lock().insert(
                    channel_id,
                    IncomingFragment {
                        id: worker as u16,
                        part: 0,
                        total: 66,
                    },
                    payload,
                    budget,
                    &reorder_budget,
                    &peer_usage,
                    &[],
                )
            }));
        }
        let results = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Ok(None)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(FragmentInsertError::Limit(_, _))))
                .count(),
            WORKERS - 1
        );
        assert_eq!(peer.incoming_fragments.lock().assemblies.len(), 1);
        assert_eq!(peer.incoming_fragments.lock().reserved_bytes, 66 * 1_014);

        drop(results);
        peer.clear_ordered_reorder();
        assert!(peer.incoming_fragments.lock().assemblies.is_empty());
        assert_eq!(peer.incoming_fragments.lock().reserved_bytes, 0);
        assert_eq!(peer_usage.retained_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn full_ordered_ingress_preserves_control_queue_and_retry_ack_state() {
        let (handle, tx, mut control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        handle.shutdown();
        assert!(handle.enable_ordered_event_queue(0).is_err());
        let mut ordered = handle.enable_ordered_event_queue(1).unwrap();
        assert!(handle.enable_ordered_event_queue(1).is_err());
        let peer = test_peer_state(0);
        handle.peers.insert(0, peer.clone());
        let mut receive = OrderedReceiveState {
            expected: 0,
            committed: [None; DEFAULT_WINDOW_SIZE],
            future: HashMap::new(),
        };
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let event = || ServerEvent::Message {
            peer: 0,
            session: PeerSession {
                peer: 0,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from_static(b"ordered"),
        };
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            0,
            &mut receive,
            event()
        )
        .unwrap());
        assert!(!deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            1,
            &mut receive,
            event()
        )
        .unwrap());
        assert_eq!(receive.expected, 1);
        assert!(!receive.is_committed(1));
        assert!(!ack_bit(&peer.outgoing_acks.lock()[&channel_id].bits, 1));
        tx.try_send(ServerEvent::NetworkError("control still admitted".into()))
            .unwrap();
        assert!(matches!(
            control.recv().await,
            Some(ServerEvent::NetworkError(_))
        ));
        assert!(matches!(
            ordered.recv().await,
            Some(ServerEvent::Message { .. })
        ));
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            1,
            &mut receive,
            event()
        )
        .unwrap());
        assert!(receive.is_committed(1));
        assert!(ack_bit(&peer.outgoing_acks.lock()[&channel_id].bits, 1));
        assert!(matches!(
            ordered.recv().await,
            Some(ServerEvent::Message { .. })
        ));
    }

    #[tokio::test]
    async fn ordered_admission_withholds_ack_at_quota_and_releases_on_drop() {
        let (handle, tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let peer = test_peer_state(0);
        handle.peers.insert(0, peer.clone());
        let (mut regular, mut critical) = handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 4,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::REGISTRY_CONTROL,
            })
            .unwrap();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let event = |sequence: u16| ServerEvent::Message {
            peer: 0,
            session: PeerSession {
                peer: 0,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from(sequence.to_le_bytes().to_vec()),
        };
        let mut receive = OrderedReceiveState::default();
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            0,
            &mut receive,
            event(0)
        )
        .unwrap());
        assert_eq!(receive.expected, 1);
        assert!(matches!(
            critical.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let first = regular.try_recv().unwrap();
        assert!(first.admission.is_some());
        assert!(!deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            1,
            &mut receive,
            event(1)
        )
        .unwrap());
        assert_eq!(receive.expected, 1);
        assert_eq!(peer.outgoing_acks.lock()[&channel_id].bits[0] & 2, 0);
        drop(first);
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            channel_id,
            1,
            &mut receive,
            event(1)
        )
        .unwrap());
        assert_eq!(receive.expected, 2);
        let critical_event = ServerEvent::Message {
            peer: 0,
            session: PeerSession {
                peer: 0,
                state: peer.clone(),
            },
            channel: channels::REGISTRY_CONTROL,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::new(),
        };
        let critical_channel_id =
            DeliveryMethod::channel_id(channels::REGISTRY_CONTROL, DeliveryMethod::ReliableOrdered);
        let mut critical_receive = OrderedReceiveState::default();
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &peer,
            critical_channel_id,
            0,
            &mut critical_receive,
            critical_event
        )
        .unwrap());
        assert!(regular.try_recv().is_ok());
        assert!(critical.try_recv().is_ok());
    }

    #[tokio::test]
    async fn ordered_admission_separates_peers_and_session_incarnations() {
        let (handle, tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let first = test_peer_state(0);
        let other = test_peer_state(1);
        handle.peers.insert(0, first.clone());
        handle.peers.insert(1, other.clone());
        let (mut regular, _critical) = handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 4,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::REGISTRY_CONTROL,
            })
            .unwrap();
        let make_event = |id, peer: &Arc<PeerState>| ServerEvent::Message {
            peer: id,
            session: PeerSession {
                peer: id,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::new(),
        };
        let cid = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let mut a = OrderedReceiveState::default();
        let mut b = OrderedReceiveState::default();
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &first,
            cid,
            0,
            &mut a,
            make_event(0, &first)
        )
        .unwrap());
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            1,
            &other,
            cid,
            0,
            &mut b,
            make_event(1, &other)
        )
        .unwrap());
        let old_session_event = regular.try_recv().unwrap();
        drop(regular.try_recv().unwrap());
        let replacement = test_peer_state(0);
        handle.peers.insert(0, replacement.clone());
        let mut c = OrderedReceiveState::default();
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &replacement,
            cid,
            0,
            &mut c,
            make_event(0, &replacement)
        )
        .unwrap());
        let replacement_event = regular.try_recv().unwrap();
        drop(old_session_event);
        assert_eq!(
            handle
                .ordered_admission
                .read()
                .as_ref()
                .unwrap()
                .budget
                .regular_total
                .load(Ordering::Relaxed),
            1
        );
        drop(replacement_event);
    }

    #[tokio::test]
    async fn ordered_global_regular_budget_does_not_block_critical_auth_admission() {
        let (handle, tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let ordinary = test_peer_state(0);
        let auth = test_peer_state(1);
        handle.peers.insert(0, ordinary.clone());
        handle.peers.insert(1, auth.clone());
        let (mut regular, mut critical) = handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 1,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::AUTH_IDENTITY,
            })
            .unwrap();
        let event = |id, peer: &Arc<PeerState>, channel| ServerEvent::Message {
            peer: id,
            session: PeerSession {
                peer: id,
                state: peer.clone(),
            },
            channel,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::new(),
        };
        let mut ordinary_receive = OrderedReceiveState::default();
        let mut blocked_receive = OrderedReceiveState::default();
        let ordinary_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &ordinary,
            ordinary_channel,
            0,
            &mut ordinary_receive,
            event(0, &ordinary, channels::CHAT)
        )
        .unwrap());
        assert!(!deliver_ordered_event(
            &handle,
            &tx,
            1,
            &auth,
            ordinary_channel,
            0,
            &mut blocked_receive,
            event(1, &auth, channels::CHAT)
        )
        .unwrap());
        assert_eq!(blocked_receive.expected, 0);
        let mut auth_receive = OrderedReceiveState::default();
        let auth_channel =
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            1,
            &auth,
            auth_channel,
            0,
            &mut auth_receive,
            event(1, &auth, channels::AUTH_IDENTITY)
        )
        .unwrap());
        assert!(regular.try_recv().is_ok());
        assert!(critical.try_recv().is_ok());
    }

    #[tokio::test]
    async fn critical_admission_limits_auth_per_peer_without_blocking_other_peers() {
        let (handle, tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let first_peer = test_peer_state(0);
        let second_peer = test_peer_state(1);
        handle.peers.insert(0, first_peer.clone());
        handle.peers.insert(1, second_peer.clone());
        let (mut _regular, mut critical) = handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 4,
                critical_capacity: 4,
                per_lane: 4,
                per_peer: 4,
                critical_per_lane: 2,
                critical_per_peer: 2,
                critical_channel: channels::AUTH_IDENTITY,
            })
            .unwrap();
        let event = |id, peer: &Arc<PeerState>| ServerEvent::Message {
            peer: id,
            session: PeerSession {
                peer: id,
                state: peer.clone(),
            },
            channel: channels::AUTH_IDENTITY,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::new(),
        };
        let channel_id =
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
        let mut first_receive = OrderedReceiveState::default();
        for sequence in 0..2 {
            assert!(deliver_ordered_event(
                &handle,
                &tx,
                0,
                &first_peer,
                channel_id,
                sequence,
                &mut first_receive,
                event(0, &first_peer),
            )
            .unwrap());
        }
        assert!(!deliver_ordered_event(
            &handle,
            &tx,
            0,
            &first_peer,
            channel_id,
            2,
            &mut first_receive,
            event(0, &first_peer),
        )
        .unwrap());
        assert_eq!(first_receive.expected, 2);
        assert_eq!(
            first_peer.outgoing_acks.lock()[&channel_id].bits[0] & (1 << 2),
            0
        );

        let mut second_receive = OrderedReceiveState::default();
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            1,
            &second_peer,
            channel_id,
            0,
            &mut second_receive,
            event(1, &second_peer),
        )
        .unwrap());
        assert_eq!(second_receive.expected, 1);
        let mut admitted = 0;
        while critical.try_recv().is_ok() {
            admitted += 1;
        }
        assert_eq!(admitted, 3);
    }

    #[tokio::test]
    async fn ordered_admission_rejects_zero_quotas() {
        let (handle, _tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let config = OrderedAdmissionConfig {
            regular_capacity: 1,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::AUTH_IDENTITY,
        };
        let zeroers: [fn(&mut OrderedAdmissionConfig); 6] = [
            |config: &mut OrderedAdmissionConfig| config.regular_capacity = 0,
            |config: &mut OrderedAdmissionConfig| config.critical_capacity = 0,
            |config: &mut OrderedAdmissionConfig| config.per_lane = 0,
            |config: &mut OrderedAdmissionConfig| config.per_peer = 0,
            |config: &mut OrderedAdmissionConfig| config.critical_per_lane = 0,
            |config: &mut OrderedAdmissionConfig| config.critical_per_peer = 0,
        ];
        for set_zero in zeroers {
            let mut invalid = config;
            set_zero(&mut invalid);
            assert!(handle.enable_ordered_admission(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn future_reorder_uses_reorder_budget_then_drains_after_admission_frees() {
        let (handle, tx, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        let peer = test_peer_state(0);
        handle.peers.insert(0, peer.clone());
        let (mut regular, _critical) = handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 4,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::REGISTRY_CONTROL,
            })
            .unwrap();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let event = |sequence: u16| ServerEvent::Message {
            peer: 0,
            session: PeerSession {
                peer: 0,
                state: peer.clone(),
            },
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from(sequence.to_le_bytes().to_vec()),
        };
        admit_reliable_ordered(&handle, &tx, 0, &peer, channel_id, 0, || event(0), None).unwrap();
        let first = regular.try_recv().unwrap();
        admit_reliable_ordered(&handle, &tx, 0, &peer, channel_id, 2, || event(2), None).unwrap();
        assert_eq!(
            peer.remote_ordered_sequence.lock()[&channel_id]
                .future
                .len(),
            1
        );
        drop(first);
        admit_reliable_ordered(&handle, &tx, 0, &peer, channel_id, 1, || event(1), None).unwrap();
        assert_eq!(
            peer.remote_ordered_sequence.lock()[&channel_id]
                .future
                .len(),
            1
        );
        drop(regular.try_recv().unwrap());
        assert_eq!(drain_ordered_peer(&handle, &tx, 0, &peer, 8).unwrap(), 1);
        let drained = regular.try_recv().unwrap();
        assert!(
            matches!(drained.event, ServerEvent::Message { payload, .. } if payload.as_ref() == 2u16.to_le_bytes())
        );
        assert_eq!(
            peer.remote_ordered_sequence.lock()[&channel_id]
                .future
                .len(),
            0
        );
    }

    #[test]
    fn concurrent_ordered_reservations_cannot_overbook_last_slot() {
        let peer = test_peer_state(0);
        let state = Arc::new(OrderedAdmissionState {
            limits: OrderedAdmissionConfig {
                regular_capacity: 1,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::REGISTRY_CONTROL,
            },
            regular_total: AtomicUsize::new(0),
            critical_total: AtomicUsize::new(0),
        });
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let threads: Vec<_> = [channels::CHAT, channels::PLAYER_AVATAR_HIGH]
            .into_iter()
            .map(|channel| {
                let state = state.clone();
                let peer = peer.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    state.reserve(&peer, channel)
                })
            })
            .collect();
        barrier.wait();
        let permits: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(permits.iter().filter(|permit| permit.is_some()).count(), 1);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 1);
        drop(permits);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn concurrent_ordered_reservations_respect_peer_lane_and_global_caps() {
        let config = OrderedAdmissionConfig {
            regular_capacity: 3,
            critical_capacity: 1,
            per_lane: 2,
            per_peer: 2,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        };
        let state = Arc::new(OrderedAdmissionState {
            limits: config,
            regular_total: AtomicUsize::new(0),
            critical_total: AtomicUsize::new(0),
        });
        let race = |assignments: Vec<(Arc<PeerState>, u8)>| {
            let barrier = Arc::new(std::sync::Barrier::new(assignments.len() + 1));
            let workers: Vec<_> = assignments
                .into_iter()
                .map(|(peer, channel)| {
                    let state = state.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        barrier.wait();
                        state.reserve(&peer, channel)
                    })
                })
                .collect();
            barrier.wait();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        };

        let peer = test_peer_state(0);
        let permits = race((0..8).map(|index| (peer.clone(), index as u8)).collect());
        assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 2);
        assert!(peer.ordered_admission.regular.load(Ordering::Relaxed) <= 2);
        drop(permits);

        let lane_peer = test_peer_state(1);
        let permits = race(
            (0..4)
                .map(|_| (lane_peer.clone(), channels::CHAT))
                .collect(),
        );
        assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 2);
        assert_eq!(
            lane_peer.ordered_admission.regular_lanes[channels::CHAT as usize]
                .load(Ordering::Relaxed),
            2
        );
        drop(permits);

        let peers: Vec<_> = (10..=13).map(test_peer_state).collect();
        let permits = race(
            peers
                .iter()
                .enumerate()
                .map(|(index, peer)| (peer.clone(), index as u8))
                .collect(),
        );
        assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 3);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 3);
        drop(permits);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn ordered_reservation_rolls_back_local_counters_when_later_cap_fails() {
        let state = Arc::new(OrderedAdmissionState {
            limits: OrderedAdmissionConfig {
                regular_capacity: 1,
                critical_capacity: 1,
                per_lane: 1,
                per_peer: 1,
                critical_per_lane: 1,
                critical_per_peer: 1,
                critical_channel: channels::REGISTRY_CONTROL,
            },
            regular_total: AtomicUsize::new(0),
            critical_total: AtomicUsize::new(0),
        });
        let admitted = test_peer_state(0);
        let blocked = test_peer_state(1);
        let held = state.reserve(&admitted, channels::CHAT).unwrap();
        assert!(state
            .reserve(&blocked, channels::PLAYER_AVATAR_HIGH)
            .is_none());
        assert_eq!(blocked.ordered_admission.regular.load(Ordering::Relaxed), 0);
        assert_eq!(
            blocked.ordered_admission.regular_lanes[channels::PLAYER_AVATAR_HIGH as usize]
                .load(Ordering::Relaxed),
            0
        );
        drop(held);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);

        let held = state.reserve(&blocked, channels::CHAT).unwrap();
        assert!(state
            .reserve(&blocked, channels::PLAYER_AVATAR_HIGH)
            .is_none());
        assert_eq!(blocked.ordered_admission.regular.load(Ordering::Relaxed), 1);
        assert_eq!(
            blocked.ordered_admission.regular_lanes[channels::CHAT as usize]
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            blocked.ordered_admission.regular_lanes[channels::PLAYER_AVATAR_HIGH as usize]
                .load(Ordering::Relaxed),
            0
        );
        drop(held);
        assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
        assert_eq!(blocked.ordered_admission.regular.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    #[ignore = "microbenchmark; run explicitly for matched before/after samples"]
    async fn ordered_admission_microbench() {
        let (handle, _events, _control) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
                .await
                .unwrap();
        handle
            .enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: 4096,
                critical_capacity: 2,
                per_lane: 128,
                per_peer: 256,
                critical_per_lane: 2,
                critical_per_peer: 2,
                critical_channel: channels::AUTH_IDENTITY,
            })
            .unwrap();
        let budget = handle
            .ordered_admission
            .read()
            .as_ref()
            .unwrap()
            .budget
            .clone();
        let peers: Vec<_> = (0..64).map(test_peer_state).collect();
        const ITERATIONS: usize = 1_000_000;
        for (label, peer_count) in [("one_peer", 1), ("sixty_four_peers", 64)] {
            for sample in 0..5 {
                let start = Instant::now();
                for index in 0..ITERATIONS {
                    let peer = &peers[index % peer_count];
                    let channel = (index % 64) as u8;
                    drop(budget.reserve(peer, channel).expect("quota available"));
                }
                let ns_per_reservation = start.elapsed().as_nanos() as f64 / ITERATIONS as f64;
                eprintln!("ordered_admission_microbench case={label} sample={sample} ns_per_reservation={ns_per_reservation:.2}");
            }
        }
        handle.shutdown();
    }

    #[test]
    fn reliable_dispatch_snapshot_reuses_storage_and_skips_idle_peers() {
        let peers = DashMap::new();
        for id in 0..100 {
            peers.insert(id, test_peer_state(id));
        }
        let reliable = test_peer_state(100);
        reliable.reliable_active.store(true, Ordering::Release);
        let ordered = test_peer_state(101);
        ordered
            .ordered_reorder_active
            .store(true, Ordering::Release);
        peers.insert(100, reliable);
        peers.insert(101, ordered);

        let mut snapshot = Vec::with_capacity(4);
        let capacity = snapshot.capacity();
        snapshot_active_peers(&peers, &mut snapshot);
        assert_eq!(snapshot.len(), 2);
        assert!(snapshot.iter().any(|(id, _)| *id == 100));
        assert!(snapshot.iter().any(|(id, _)| *id == 101));
        assert_eq!(snapshot.capacity(), capacity);

        // A second pass with no active peers reuses the same allocation and retains no refs.
        peers
            .get(&100)
            .unwrap()
            .reliable_active
            .store(false, Ordering::Release);
        peers
            .get(&101)
            .unwrap()
            .ordered_reorder_active
            .store(false, Ordering::Release);
        snapshot_active_peers(&peers, &mut snapshot);
        assert!(snapshot.is_empty());
        assert_eq!(snapshot.capacity(), capacity);
    }

    /// Manual microbenchmark for the peer enumeration cost only. Run with:
    /// `cargo test -p basis-transport peer_snapshot_microbench -- --ignored --nocapture`.
    /// It does not invoke network sends, callbacks, locks, or full dispatch work.
    #[test]
    #[ignore = "manual peer snapshot microbenchmark"]
    fn peer_snapshot_microbench() {
        use std::{hint::black_box, time::Instant};

        const PASSES: usize = 5000;
        const SAMPLES: usize = 6;
        let peers = DashMap::new();
        for id in 0..1000 {
            peers.insert(id, test_peer_state(id));
        }

        println!("{{\"benchmark\":\"peer_snapshot_only\",\"passes_per_sample\":{PASSES},\"samples\":{SAMPLES},\"peer_count\":1000}}");
        for active_count in [0usize, 100, 1000] {
            for peer in peers.iter() {
                peer.value()
                    .reliable_active
                    .store((*peer.key() as usize) < active_count, Ordering::Release);
            }
            let mut reusable = Vec::with_capacity(1000);
            let mut elapsed_ns = [
                Vec::with_capacity(SAMPLES),
                Vec::with_capacity(SAMPLES),
                Vec::with_capacity(SAMPLES),
            ];
            // Reverse order on alternating rounds to reduce systematic cache/thermal bias.
            for sample in 0..SAMPLES {
                let order = if sample % 2 == 0 {
                    [0, 1, 2]
                } else {
                    [2, 1, 0]
                };
                for strategy_index in order {
                    let start = Instant::now();
                    let mut visited = 0usize;
                    for _ in 0..PASSES {
                        match strategy_index {
                            0 => {
                                for peer in peers.iter() {
                                    if peer.reliable_active.load(Ordering::Acquire) {
                                        visited += 1;
                                    }
                                }
                            }
                            1 => {
                                let snapshot = peers
                                    .iter()
                                    .map(|peer| (*peer.key(), Arc::clone(peer.value())))
                                    .collect::<Vec<_>>();
                                visited += snapshot
                                    .iter()
                                    .filter(|(_, peer)| {
                                        peer.reliable_active.load(Ordering::Acquire)
                                    })
                                    .count();
                                black_box(snapshot);
                            }
                            _ => {
                                snapshot_active_peers(&peers, &mut reusable);
                                visited += reusable
                                    .iter()
                                    .filter(|(_, peer)| {
                                        peer.reliable_active.load(Ordering::Acquire)
                                    })
                                    .count();
                                black_box(&reusable);
                            }
                        }
                    }
                    assert_eq!(
                        visited,
                        active_count * PASSES,
                        "strategy {strategy_index} changed active-peer work"
                    );
                    black_box(visited);
                    elapsed_ns[strategy_index].push(start.elapsed().as_nanos());
                }
            }
            print!("{{\"active_peers\":{active_count},\"strategies\":[");
            for (strategy_index, strategy) in [
                "main_guard_scan",
                "dc122ac_fresh_all_snapshot",
                "filtered_reused_snapshot",
            ]
            .iter()
            .enumerate()
            {
                if strategy_index > 0 {
                    print!(",");
                }
                let clones_per_sample = if strategy_index == 1 {
                    1000 * PASSES
                } else if strategy_index == 2 {
                    active_count * PASSES
                } else {
                    0
                };
                let fresh_vectors_per_sample = if strategy_index == 1 { PASSES } else { 0 };
                print!("{{\"name\":\"{strategy}\",\"passes_per_sample\":{PASSES},\"arc_clones_per_sample\":{clones_per_sample},\"fresh_vectors_per_sample\":{fresh_vectors_per_sample},\"elapsed_ns\":[");
                for (sample, elapsed) in elapsed_ns[strategy_index].iter().enumerate() {
                    if sample > 0 {
                        print!(",");
                    }
                    print!("{elapsed}");
                }
                print!("]}}");
            }
            println!("]}}");
        }
    }

    #[tokio::test]
    async fn transport_depths_track_actual_queues_and_disconnection() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        // Keep this queue-assembly test independent of the background dispatch timing.
        handle.shutdown();
        assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        enqueue_reliable_payload(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[1]);
        let built =
            build_outbound_packet(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[2]);
        let (channel_id, sequence) = built.reliable_key.unwrap();
        record_pending_reliable(&peer, channel_id, sequence, built.bytes.clone(), None);
        peer.pending_datagrams.lock().push_back(StagedDatagram {
            bytes: built.bytes,
            oldest_generation: 0,
        });
        assert_eq!(
            handle.depths_snapshot(),
            TransportDepthSnapshot {
                peers: 1,
                reliable_pending: 1,
                reliable_queued: Some(1),
                pending_datagrams: Some(1),
            }
        );

        handle.disconnect(peer.id, "test").await.unwrap();
        // A retained Arc to old peer queues must not count as a live transport depth.
        assert_eq!(peer.total_pending(), 1);
        assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
    }

    #[tokio::test]
    async fn realtime_routing_bypasses_a_full_shared_event_queue() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.by_addr.insert(peer.addr, peer.id);
        let delivered = Arc::new(AtomicUsize::new(0));
        let counter = delivered.clone();
        handle.set_realtime_handler(Some(Arc::new(move |event, _| {
            if matches!(
                event,
                ServerEvent::Message {
                    channel: channels::VOICE,
                    ..
                }
            ) {
                counter.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                false
            }
        })));
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(ServerEvent::PeerConnected(peer.id)).unwrap();
        process_packet(
            &handle,
            &tx,
            peer.addr,
            &[
                PacketProperty::Unreliable as u8,
                channels::VOICE,
                7,
                0,
                0xf8,
            ],
        )
        .await
        .unwrap();
        assert_eq!(delivered.load(Ordering::Relaxed), 1);
        assert_eq!(rx.len(), 1);
        handle.set_realtime_handler(None);
    }

    #[tokio::test]
    async fn saturated_events_do_not_block_udp_workers_and_reliable_packets_retry() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 2)
                .await
                .unwrap();
        let server_addr = handle.local_addr().unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 0x1234_5678,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();
        let session = handle.peer_session(peer_id).unwrap();
        let mut buf = vec![0; 2048];
        // Discard ConnectAccept before checking transport ACKs below.
        let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();

        let delivered_voice = Arc::new(AtomicUsize::new(0));
        let delivered_voice_handler = delivered_voice.clone();
        handle.set_realtime_handler(Some(Arc::new(move |event, _| {
            if matches!(
                event,
                ServerEvent::Message {
                    channel: channels::VOICE,
                    ..
                }
            ) {
                delivered_voice_handler.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                false
            }
        })));

        // Saturate the one-slot application queue, then send an expected reliable packet
        // followed by a future one. The first remains unACKed; the second is retained within
        // the bounded receive window. With two receiver workers, the former await-on-full path
        // pinned both workers before either could process the future packet or following voice.
        tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
        let reliable_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let reliable_zero = build_outbound_packet(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"retry-zero",
        )
        .bytes;
        let reliable_one = build_outbound_packet(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"retry-one",
        )
        .bytes;
        client.send_to(&reliable_zero, server_addr).await.unwrap();
        client.send_to(&reliable_one, server_addr).await.unwrap();
        // The full counter proves the expected packet reached event admission; the retained
        // budget proves the second packet reached ordered receive admission on another worker.
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_event_full_count.load(Ordering::Relaxed) < 1
                || handle.reorder_budget_snapshot().retained_packets != 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both reliable datagrams should reach admission while the queue is full");
        assert!(!peer
            .outgoing_acks
            .lock()
            .get(&reliable_channel)
            .is_some_and(|ack| ack_bit(&ack.bits, 0)));
        assert!(peer
            .outgoing_acks
            .lock()
            .get(&reliable_channel)
            .is_some_and(|ack| ack_bit(&ack.bits, 1)));
        assert_eq!(delivered_voice.load(Ordering::Relaxed), 0);
        client
            .send_to(
                &[
                    PacketProperty::Unreliable as u8,
                    channels::VOICE,
                    7,
                    0,
                    0xf8,
                ],
                server_addr,
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered_voice.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("voice should be received while reliable event capacity is full");
        assert_eq!(
            events.len(),
            1,
            "neither saturated ordinary reliable packet was enqueued"
        );

        // The rejected expected packet remains unACKed even though the future packet was
        // safely retained and acknowledged.
        let mut zero_ack_seen = false;
        while let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(50), client.recv_from(&mut buf)).await
        {
            if len >= 5
                && buf[0] & 0x1f == PacketProperty::Ack as u8
                && buf[3] == reliable_channel
                && ack_bit(&buf[4..len], 0)
            {
                zero_ack_seen = true;
            }
        }
        assert!(
            !zero_ack_seen,
            "full queue must not ACK the expected packet"
        );

        // Realtime events still bypass event capacity even when carried reliably.
        let reliable_voice = build_outbound_packet(
            &peer,
            channels::VOICE,
            DeliveryMethod::ReliableOrdered,
            b"realtime-reliable",
        )
        .bytes;
        client.send_to(&reliable_voice, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered_voice.load(Ordering::Relaxed) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("realtime handler should bypass a full event queue");
        assert_eq!(events.len(), 1);
        let reliable_voice_channel =
            DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableOrdered);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (len, _) = client.recv_from(&mut buf).await.unwrap();
                if len >= LITENETLIB_CHANNELED_HEADER_SIZE
                    && buf[0] & 0x1f == PacketProperty::Ack as u8
                    && buf[3] == reliable_voice_channel
                {
                    break;
                }
            }
        })
        .await
        .expect("realtime reliable packet should be acknowledged");
        let reliable_sequenced_voice_channel =
            DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
        let mut reliable_sequenced_voice = vec![
            PacketProperty::Channeled as u8,
            1,
            0,
            reliable_sequenced_voice_channel,
        ];
        reliable_sequenced_voice.extend_from_slice(b"realtime-sequenced");
        client
            .send_to(&reliable_sequenced_voice, server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered_voice.load(Ordering::Relaxed) < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ReliableSequenced realtime should bypass a full event queue");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (len, _) = client.recv_from(&mut buf).await.unwrap();
                if len == LITENETLIB_CHANNELED_HEADER_SIZE
                    && buf[0] & 0x1f == PacketProperty::Ack as u8
                    && u16::from_le_bytes([buf[1], buf[2]]) == 1
                    && buf[3] == reliable_sequenced_voice_channel
                {
                    break;
                }
            }
        })
        .await
        .expect("ReliableSequenced realtime bypass should be acknowledged");

        assert!(
            matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id)
        );
        client.send_to(&reliable_zero, server_addr).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap(),
            Some(ServerEvent::Message {
                peer,
                channel: channels::CHAT,
                delivery: DeliveryMethod::ReliableOrdered,
                ref payload,
                ..
            }) if peer == peer_id && payload.as_ref() == b"retry-zero"
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap(),
            Some(ServerEvent::Message {
                peer,
                channel: channels::CHAT,
                delivery: DeliveryMethod::ReliableOrdered,
                ref payload,
                ..
            }) if peer == peer_id && payload.as_ref() == b"retry-one"
        ));
        let mut ack_seen = false;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !ack_seen {
                let (len, _) = client.recv_from(&mut buf).await.unwrap();
                ack_seen = len >= LITENETLIB_CHANNELED_HEADER_SIZE
                    && buf[0] & 0x1f == PacketProperty::Ack as u8
                    && buf[3] == reliable_channel;
            }
        })
        .await
        .expect("the admitted retransmission should be acknowledged");

        // ReliableSequenced must also leave its dedup cursor untouched while full,
        // then deliver and emit its header-only ACK when the sender retries.
        tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
        let sequenced_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
        let mut sequenced_packet = vec![PacketProperty::Channeled as u8, 1, 0, sequenced_channel];
        sequenced_packet.extend_from_slice(b"sequenced-retry");
        let sequenced_number = u16::from_le_bytes([sequenced_packet[1], sequenced_packet[2]]);
        client
            .send_to(&sequenced_packet, server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_event_full_count.load(Ordering::Relaxed) < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ReliableSequenced packet should reach full-queue admission");
        assert!(!peer
            .remote_sequenced_sequence
            .lock()
            .contains_key(&sequenced_channel));
        assert!(
            matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id)
        );
        client
            .send_to(&sequenced_packet, server_addr)
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap(),
            Some(ServerEvent::Message {
                peer,
                channel: channels::CHAT,
                delivery: DeliveryMethod::ReliableSequenced,
                ref payload,
                ..
            }) if peer == peer_id && payload.as_ref() == b"sequenced-retry"
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (len, _) = client.recv_from(&mut buf).await.unwrap();
                if len == LITENETLIB_CHANNELED_HEADER_SIZE
                    && buf[0] & 0x1f == PacketProperty::Ack as u8
                    && u16::from_le_bytes([buf[1], buf[2]]) == sequenced_number
                    && buf[3] == sequenced_channel
                {
                    break;
                }
            }
        })
        .await
        .expect("ReliableSequenced retry should receive its header-only ACK");

        // Disconnect uses the same nonblocking admission rule: do not remove the peer
        // until its lifecycle event can be published, then the retry completes it.
        tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
        let mut disconnect = vec![PacketProperty::Disconnect as u8];
        disconnect.extend_from_slice(&peer.connect_time.to_le_bytes());
        client.send_to(&disconnect, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_event_full_count.load(Ordering::Relaxed) < 5 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("disconnect should reach full-queue admission");
        assert!(handle.is_current_session(&session));
        let mut shutdown_ok_seen = false;
        while let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(50), client.recv_from(&mut buf)).await
        {
            shutdown_ok_seen |= len > 0 && buf[0] & 0x1f == PacketProperty::ShutdownOk as u8;
        }
        assert!(!shutdown_ok_seen);
        assert!(
            matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id)
        );
        client.send_to(&disconnect, server_addr).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap(),
            Some(ServerEvent::PeerDisconnected { peer, .. }) if peer == peer_id
        ));
        assert!(!handle.is_current_session(&session));
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (len, _) = client.recv_from(&mut buf).await.unwrap();
                if len > 0 && buf[0] & 0x1f == PacketProperty::ShutdownOk as u8 {
                    break;
                }
            }
        })
        .await
        .expect("disconnect retry should receive ShutdownOk");
        handle.set_realtime_handler(None);
        handle.shutdown();
    }

    #[tokio::test]
    async fn ordered_receive_retries_gaps_without_inverting_events_and_wraps() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 2)
                .await
                .unwrap();
        let server_addr = handle.local_addr().unwrap();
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
        let mut buf = vec![0; 2048];
        let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let send_sequence = |sequence: u16| {
            let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
            packet.extend_from_slice(&sequence.to_le_bytes());
            packet.push(channel_id);
            packet.push(sequence as u8);
            packet
        };
        let recv_sequence = |event: ServerEvent, sequence: u16| {
            matches!(event,
                ServerEvent::Message {
                    peer,
                    channel: channels::CHAT,
                    delivery: DeliveryMethod::ReliableOrdered,
                    payload,
                    ..
                } if peer == peer_id && payload.as_ref() == [sequence as u8])
        };
        let ack_has = |sequence: u16| {
            peer.outgoing_acks
                .lock()
                .get(&channel_id)
                .is_some_and(|ack| ack_bit(&ack.bits, sequence as usize % DEFAULT_WINDOW_SIZE))
        };

        // Establish the sender's initial receive cursor and history.
        for sequence in 0..10 {
            client
                .send_to(&send_sequence(sequence), server_addr)
                .await
                .unwrap();
            assert!(recv_sequence(
                tokio::time::timeout(Duration::from_secs(1), events.recv())
                    .await
                    .unwrap()
                    .unwrap(),
                sequence
            ));
        }

        // Sequence 10 cannot be committed while the ordinary event queue is full.
        tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
        client
            .send_to(&send_sequence(10), server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_event_full_count.load(Ordering::Relaxed) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sequence 10 should reach full-queue admission");
        assert!(!ack_has(10));

        // A later sequence is retained and ACKed, but is not dispatched before its gap closes.
        assert!(
            matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id)
        );
        client
            .send_to(&send_sequence(11), server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.reorder_budget_snapshot().retained_packets != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("future sequence 11 should be retained within the bounded window");
        assert!(ack_has(11));
        assert!(events.try_recv().is_err());

        client
            .send_to(&send_sequence(10), server_addr)
            .await
            .unwrap();
        assert!(recv_sequence(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap()
                .unwrap(),
            10
        ));
        assert!(ack_has(10));
        assert!(recv_sequence(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap()
                .unwrap(),
            11
        ));
        assert!(ack_has(11));
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);

        // A committed duplicate is ACKed again but never emitted twice.
        client
            .send_to(&send_sequence(10), server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_ordered_duplicate_count.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("committed duplicate should be recognized");
        assert!(ack_has(10));
        assert!(events.try_recv().is_err());

        // An old-looking initial sequence is not history and cannot be ACKed.
        let wrap_channel =
            DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
        let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
        packet.extend_from_slice(&(MAX_SEQUENCE - 1).to_le_bytes());
        packet.push(wrap_channel);
        packet.push(0x7f);
        client.send_to(&packet, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_ordered_rejected_count.load(Ordering::Relaxed) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("uncommitted pre-wrap value should be rejected");
        assert!(!peer.outgoing_acks.lock().contains_key(&wrap_channel));

        peer.remote_ordered_sequence.lock().insert(
            wrap_channel,
            OrderedReceiveState {
                expected: MAX_SEQUENCE - 1,
                committed: [None; DEFAULT_WINDOW_SIZE],
                future: HashMap::new(),
            },
        );
        peer.outgoing_acks.lock().insert(
            wrap_channel,
            AckState {
                window_start: MAX_SEQUENCE - DEFAULT_WINDOW_SIZE as u16,
                bits: vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
                dirty: false,
            },
        );
        for (sequence, payload) in [(MAX_SEQUENCE - 1, 0x7f), (0, 0x00)] {
            let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
            packet.extend_from_slice(&sequence.to_le_bytes());
            packet.push(wrap_channel);
            packet.push(payload);
            client.send_to(&packet, server_addr).await.unwrap();
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), events.recv())
                    .await
                    .unwrap()
                    .unwrap(),
                ServerEvent::Message {
                    peer,
                    channel: channels::META_DATA,
                    delivery: DeliveryMethod::ReliableOrdered,
                    payload: ref body,
                    ..
                } if peer == peer_id && body.as_ref() == [payload]
            ));
        }
        assert!(peer
            .outgoing_acks
            .lock()
            .get(&wrap_channel)
            .is_some_and(|ack| ack_bit(
                &ack.bits,
                (MAX_SEQUENCE - 1) as usize % DEFAULT_WINDOW_SIZE
            )));
        assert!(peer
            .outgoing_acks
            .lock()
            .get(&wrap_channel)
            .is_some_and(|ack| ack_bit(&ack.bits, 0)));
        handle.shutdown();
    }

    #[tokio::test]
    async fn reliable_unordered_retries_full_queue_and_suppresses_duplicates() {
        let (handle, tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 2)
                .await
                .unwrap();
        let server_addr = handle.local_addr().unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer_id = handle
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 1,
                connect_time: 9,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let peer = handle.peers.get(&peer_id).unwrap().clone();
        let mut buf = vec![0; 2048];
        let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
        let packet = |sequence: u16, payload: u8| {
            let mut bytes = vec![PacketProperty::Channeled as u8 | (1 << 5)];
            bytes.extend_from_slice(&sequence.to_le_bytes());
            bytes.push(channel_id);
            bytes.push(payload);
            bytes
        };
        let ack_has = |sequence: u16| {
            peer.outgoing_acks
                .lock()
                .get(&channel_id)
                .is_some_and(|ack| ack_bit(&ack.bits, sequence as usize % DEFAULT_WINDOW_SIZE))
        };

        // A full ordinary queue leaves the sequence uncommitted and unACKed. The sender's
        // retry is then admitted once capacity is available.
        tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
        client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.test_event_full_count.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sequence should reach the full event queue");
        assert!(!ack_has(0));
        assert!(
            matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id)
        );

        client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await.unwrap().unwrap(),
            ServerEvent::Message { peer, delivery: DeliveryMethod::ReliableUnordered, ref payload, .. }
                if peer == peer_id && payload.as_ref() == [0xa0]
        ));
        assert!(ack_has(0));

        // A repeated committed reliable packet is reACKed but delivered only once.
        client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while handle.stats.unordered_duplicates.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("duplicate should be recognized and reACKed");
        assert!(ack_has(0));
        assert!(events.try_recv().is_err());

        let wrap_channel =
            DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableUnordered);
        peer.remote_unordered_sequence.lock().insert(
            wrap_channel,
            UnorderedReceiveState {
                expected: MAX_SEQUENCE - 1,
                received: [None; DEFAULT_WINDOW_SIZE],
            },
        );
        for sequence in [MAX_SEQUENCE - 1, 0] {
            let mut bytes = vec![PacketProperty::Channeled as u8 | (1 << 5)];
            bytes.extend_from_slice(&sequence.to_le_bytes());
            bytes.push(wrap_channel);
            bytes.push(sequence as u8);
            client.send_to(&bytes, server_addr).await.unwrap();
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), events.recv())
                    .await.unwrap().unwrap(),
                ServerEvent::Message {
                    peer,
                    channel: channels::META_DATA,
                    delivery: DeliveryMethod::ReliableUnordered,
                    ref payload,
                    ..
                } if peer == peer_id && payload.as_ref() == [sequence as u8]
            ));
        }
        handle.shutdown();
    }

    #[test]
    fn reorder_budget_enforces_packet_byte_peer_caps_and_releases_usage() {
        let budget = ReorderBudget::with_limits(ReorderBudgetLimits {
            packets: 2,
            bytes: 400,
            peer_packets: 1,
            peer_bytes: 240,
        });
        let peer_a = Arc::new(PeerReorderUsage::default());
        let peer_b = Arc::new(PeerReorderUsage::default());

        let first = budget.try_reserve(&peer_a, 40).expect("first reservation");
        assert!(
            budget.try_reserve(&peer_a, 1).is_none(),
            "per-peer packet cap"
        );
        let second = budget.try_reserve(&peer_b, 40).expect("global second slot");
        assert!(
            budget
                .try_reserve(&Arc::new(PeerReorderUsage::default()), 40)
                .is_none(),
            "global packet cap"
        );
        assert!(
            budget
                .try_reserve(&Arc::new(PeerReorderUsage::default()), 200)
                .is_none(),
            "global byte cap"
        );
        assert_eq!(budget.snapshot().retained_packets, 2);
        drop(first);
        assert_eq!(budget.snapshot().retained_packets, 1);
        drop(second);
        assert_eq!(budget.snapshot().retained_bytes, 0);
        assert_eq!(peer_a.retained_packets.load(Ordering::Relaxed), 0);
        assert_eq!(peer_b.retained_bytes.load(Ordering::Relaxed), 0);

        let byte_limited = ReorderBudget::with_limits(ReorderBudgetLimits {
            packets: 4,
            bytes: 300,
            peer_packets: 4,
            peer_bytes: 240,
        });
        let byte_peer = Arc::new(PeerReorderUsage::default());
        let retained = byte_limited
            .try_reserve(&byte_peer, 100)
            .expect("payload plus overhead fits byte limits");
        assert!(
            byte_limited.try_reserve(&byte_peer, 40).is_none(),
            "per-peer byte cap"
        );
        assert!(
            byte_limited
                .try_reserve(&Arc::new(PeerReorderUsage::default()), 100)
                .is_none(),
            "global byte cap"
        );
        drop(retained);
        assert_eq!(byte_limited.snapshot().retained_bytes, 0);
    }

    #[tokio::test]
    async fn stale_connection_numbers_are_rejected_for_packets_and_wrappers() {
        let (handle, _tx, mut events) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 2)
                .await
                .unwrap();
        let server_addr = handle.local_addr().unwrap();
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
        let mut buf = vec![0; 2048];
        let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let delivered = Arc::new(AtomicUsize::new(0));
        let delivered_counter = delivered.clone();
        handle.set_realtime_handler(Some(Arc::new(move |event, _| {
            if matches!(
                event,
                ServerEvent::Message {
                    channel: channels::VOICE,
                    ..
                }
            ) {
                delivered_counter.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                false
            }
        })));
        let mut stale_count = 0;
        let stale_counter = handle.test_stale_connection_count.clone();
        let wait_for_stale = |expected: usize| {
            let stale_counter = stale_counter.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(1), async {
                    while stale_counter.load(Ordering::Relaxed) < expected {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("stale connection packet should be rejected");
            }
        };

        // A delayed direct packet cannot refresh the replacement peer's liveness or
        // deliver its payload through a handler that looks up the current session.
        let old_seen = Instant::now() - Duration::from_secs(20);
        *peer.last_seen.lock() = old_seen;
        client
            .send_to(
                &[
                    PacketProperty::Unreliable as u8 | (1 << 5),
                    channels::VOICE,
                    7,
                    0,
                    0xf8,
                ],
                server_addr,
            )
            .await
            .unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(*peer.last_seen.lock(), old_seen);
        assert_eq!(delivered.load(Ordering::Relaxed), 0);

        let ordered_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let mut stale_ordered = vec![PacketProperty::Channeled as u8 | (1 << 5), 0, 0];
        stale_ordered.push(ordered_channel);
        stale_ordered.extend_from_slice(b"stale");
        client.send_to(&stale_ordered, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert!(!peer
            .remote_ordered_sequence
            .lock()
            .contains_key(&ordered_channel));
        assert!(events.try_recv().is_err());

        client
            .send_to(
                &[
                    PacketProperty::Unreliable as u8 | (2 << 5),
                    channels::VOICE,
                    7,
                    0,
                    0xf8,
                ],
                server_addr,
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered.load(Ordering::Relaxed) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("current connection voice should reach its callback");

        // Old ACKs are rejected before they can retire the active connection's
        // reliable send window.
        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let built = build_outbound_packet(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"pending",
        );
        let (pending_channel, pending_sequence) = built.reliable_key.unwrap();
        record_pending_reliable(&peer, pending_channel, pending_sequence, built.bytes, None);
        let mut ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
        let pending_bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
        ack_bits[pending_bit / 8] |= 1 << (pending_bit % 8);
        let stale_ack = build_ack_packet(1, channel_id, 0, &ack_bits);
        let old_seen = Instant::now() - Duration::from_secs(20);
        *peer.last_seen.lock() = old_seen;
        client.send_to(&stale_ack, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(peer.total_pending(), 1);
        assert_eq!(*peer.last_seen.lock(), old_seen);
        let current_ack = build_ack_packet(2, channel_id, 0, &ack_bits);
        client.send_to(&current_ack, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while peer.total_pending() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("current connection ACK should retire pending reliable data");

        // Stale outer wrappers are rejected; current wrappers still validate each
        // inner raw packet's connection number before dispatching it.
        let mut stale_merged = vec![PacketProperty::Merged as u8 | (1 << 5)];
        stale_merged.extend_from_slice(&[5, 0]);
        stale_merged.extend_from_slice(&[
            PacketProperty::Unreliable as u8 | (2 << 5),
            channels::VOICE,
            7,
            0,
            0xf8,
        ]);
        client.send_to(&stale_merged, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(delivered.load(Ordering::Relaxed), 1);

        let mut current_merged_with_stale_child = vec![PacketProperty::Merged as u8 | (2 << 5)];
        current_merged_with_stale_child.extend_from_slice(&[5, 0]);
        current_merged_with_stale_child.extend_from_slice(&[
            PacketProperty::Unreliable as u8 | (1 << 5),
            channels::VOICE,
            7,
            0,
            0xf8,
        ]);
        client
            .send_to(&current_merged_with_stale_child, server_addr)
            .await
            .unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(delivered.load(Ordering::Relaxed), 1);

        let mut current_merged = vec![PacketProperty::Merged as u8 | (2 << 5)];
        current_merged.extend_from_slice(&[5, 0]);
        current_merged.extend_from_slice(&[
            PacketProperty::Unreliable as u8 | (2 << 5),
            channels::VOICE,
            7,
            0,
            0xf8,
        ]);
        client.send_to(&current_merged, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered.load(Ordering::Relaxed) != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("current classic merged child should route");

        // Compact non-raw entries inherit the wrapper connection number. Compact raw
        // entries retain their own header, so both forms must be checked.
        let stale_compact = [
            PacketProperty::CompactMerged as u8 | (1 << 5),
            channels::VOICE,
            3,
            7,
            0,
            0xf8,
        ];
        client.send_to(&stale_compact, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(delivered.load(Ordering::Relaxed), 2);

        let mut stale_raw_ordered = vec![PacketProperty::Channeled as u8 | (1 << 5), 0, 0];
        stale_raw_ordered.push(ordered_channel);
        stale_raw_ordered.extend_from_slice(b"stale-compact");
        let mut compact_raw = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
        compact_raw.push(stale_raw_ordered.len() as u8);
        compact_raw.extend_from_slice(&stale_raw_ordered);
        client.send_to(&compact_raw, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert!(!peer
            .remote_ordered_sequence
            .lock()
            .contains_key(&ordered_channel));
        assert_eq!(peer.total_pending(), 0);

        // Compact raw ACKs keep their own connection header, independent of the
        // current outer wrapper. A stale inner ACK cannot retire active send state.
        let built = build_outbound_packet(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"compact-pending",
        );
        let (pending_channel, pending_sequence) = built.reliable_key.unwrap();
        record_pending_reliable(&peer, pending_channel, pending_sequence, built.bytes, None);
        let mut compact_ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
        let pending_bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
        compact_ack_bits[pending_bit / 8] |= 1 << (pending_bit % 8);
        let stale_raw_ack = build_ack_packet(1, channel_id, 0, &compact_ack_bits);
        let mut compact_raw_ack = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
        compact_raw_ack.push(stale_raw_ack.len() as u8);
        compact_raw_ack.extend_from_slice(&stale_raw_ack);
        client.send_to(&compact_raw_ack, server_addr).await.unwrap();
        stale_count += 1;
        wait_for_stale(stale_count).await;
        assert_eq!(peer.total_pending(), 1);

        let current_raw_ack = build_ack_packet(2, channel_id, 0, &compact_ack_bits);
        let mut compact_current_ack = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
        compact_current_ack.push(current_raw_ack.len() as u8);
        compact_current_ack.extend_from_slice(&current_raw_ack);
        client
            .send_to(&compact_current_ack, server_addr)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while peer.total_pending() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("current compact raw ACK should retire pending reliable data");

        // Current compact voice remains routable.
        let current_compact = [
            PacketProperty::CompactMerged as u8 | (2 << 5),
            channels::VOICE,
            3,
            7,
            0,
            0xf8,
        ];
        client.send_to(&current_compact, server_addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered.load(Ordering::Relaxed) != 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("current compact entry should route");
        assert!(events.try_recv().is_err());
        handle.set_realtime_handler(None);
        handle.shutdown();
    }

    #[tokio::test]
    async fn synchronous_reliable_queue_is_bound_to_the_captured_session() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let old = test_peer_state(0);
        handle.peers.insert(old.id, old.clone());
        let session = handle.peer_session(0).unwrap();
        assert!(handle.queue_reliable_ordered_session(&session, channels::SCENE, b"current"));
        assert_eq!(old.total_queued(), 1);

        let replacement = test_peer_state(0);
        handle.peers.insert(0, replacement.clone());
        assert!(!handle.queue_reliable_ordered_session(&session, channels::SCENE, b"stale"));
        assert_eq!(replacement.total_queued(), 0);
        assert_eq!(old.total_queued(), 1);
        let replacement_session = handle.peer_session(0).unwrap();
        assert!(handle.close_session_admission(&replacement_session));
        assert!(!handle.queue_reliable_ordered_session(
            &replacement_session,
            channels::SCENE,
            b"closed"
        ));
        assert_eq!(replacement.total_queued(), 0);
    }

    #[tokio::test]
    async fn queued_unreliable_sends_cannot_target_reused_peer_ids() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let old = test_peer_state(0);
        handle.peers.insert(old.id, old);
        let session = handle.peer_session(0).unwrap();
        handle.peers.insert(0, test_peer_state(0));
        assert!(!handle.is_current_session(&session));
        assert_eq!(
            handle
                .try_send_session_many_unreliable_packets(
                    &session,
                    &[(channels::VOICE, Bytes::from_static(b"old"))]
                )
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn session_read_gate_closes_once_and_waits_for_active_leases() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let peer = test_peer_state(7);
        handle.peers.insert(peer.id, peer);
        let session = handle.peer_session(7).unwrap();
        let lease = session
            .try_read_lease()
            .expect("open session admits a lease");

        assert!(handle.close_session_admission(&session));
        assert!(!handle.close_session_admission(&session));
        assert!(session.try_read_lease().is_none());

        let wait_session = session.clone();
        let waiter = tokio::spawn(async move {
            wait_session.wait_for_read_leases().await;
        });
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "lease drain must wait for the active reader"
        );
        drop(lease);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        handle.shutdown();
    }

    #[tokio::test]
    async fn exact_session_disconnect_cannot_remove_a_replacement() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let old = test_peer_state(9);
        handle.by_addr.insert(old.addr, old.id);
        handle.peers.insert(old.id, old.clone());
        let old_session = handle.peer_session(old.id).unwrap();

        let replacement = test_peer_state(old.id);
        handle.peers.insert(old.id, replacement.clone());
        let replacement_session = handle.peer_session(old.id).unwrap();
        assert!(!handle
            .disconnect_session(&old_session, "stale cleanup")
            .await
            .unwrap());
        assert!(handle.is_current_session(&replacement_session));
        assert!(replacement
            .read_gate
            .try_acquire(replacement.id, &replacement)
            .is_some());

        replacement.remote_ordered_sequence.lock().insert(
            1,
            OrderedReceiveState {
                future: HashMap::from([(
                    1,
                    RetainedOrderedMessage {
                        payload: Bytes::from_static(b"retained"),
                        fragment: None,
                        _budgets: vec![handle
                            .reorder_budget
                            .try_reserve(&replacement.reorder_usage, 8)
                            .unwrap()],
                    },
                )]),
                ..OrderedReceiveState::default()
            },
        );
        replacement
            .ordered_reorder_active
            .store(true, Ordering::Release);
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

        assert!(handle
            .disconnect_session(&replacement_session, "current cleanup")
            .await
            .unwrap());
        assert!(!handle.is_current_session(&replacement_session));
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert!(!handle.close_session_admission(&replacement_session));
        replacement_session.wait_for_read_leases().await;
        handle.recycle_peer_id(replacement.id);
        handle.shutdown();
    }

    #[tokio::test]
    async fn failed_connect_accept_rolls_back_exact_session_and_recycles_id() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let failed_request = ConnectionRequest {
            remote_addr: SocketAddr::V6(std::net::SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9, 0, 0)),
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 17,
            local_peer_id: 0,
        };
        assert!(handle.accept_session(&failed_request).await.is_err());
        assert!(handle.peers.is_empty());
        assert!(!handle.by_addr.contains_key(&failed_request.remote_addr));
        assert!(handle.peer_session(0).is_none());

        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let accepted = handle
            .accept_session(&ConnectionRequest {
                remote_addr: client.local_addr().unwrap(),
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 18,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        assert_eq!(accepted.peer_id(), 0, "failed accept ID should be reusable");
        assert!(handle.is_current_session(&accepted));
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn sendmmsg_matches_scalar_bytes_source_port_and_counters_across_sessions() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let mut targets = Vec::new();
        for id in 0..3 {
            let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
            let mut peer = test_peer_state(id);
            Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
            handle.peers.insert(id, peer);
            targets.push((socket, handle.peer_session(id).unwrap()));
        }
        let packets = [
            (channels::VOICE, vec![5; 25], Some((3, 42))),
            (channels::VOICE_LARGE, vec![7; 290], None),
        ];
        let groups = [
            (&targets[0].1, &packets[..]),
            (&targets[1].1, &packets[..1]),
        ];
        let mut expected = Vec::new();
        for (index, (session, frames)) in groups.iter().enumerate() {
            assert_eq!(
                sender
                    .try_send_session_many_unreliable_packets(session, frames)
                    .unwrap(),
                1
            );
            let mut bytes = [0; 1200];
            let n = time::timeout(Duration::from_secs(1), targets[index].0.recv(&mut bytes))
                .await
                .unwrap()
                .unwrap();
            expected.push(bytes[..n].to_vec());
        }
        let before = sender.stats_snapshot();
        // Reuse the last ID before the flush. No queued bytes can go to its old address.
        handle.peers.insert(2, test_peer_state(2));
        let requests = groups
            .into_iter()
            .cycle()
            .take(34)
            .chain([(&targets[2].1, &packets[..])]);
        assert_eq!(sender.try_send_unreliable_groups(requests).unwrap(), 34);
        for (i, (socket, _)) in targets.iter().take(2).enumerate() {
            for _ in 0..17 {
                let mut bytes = [0; 1200];
                let (n, source) =
                    time::timeout(Duration::from_secs(1), socket.recv_from(&mut bytes))
                        .await
                        .unwrap()
                        .unwrap();
                assert_eq!(source, handle.local_addr().unwrap());
                assert_eq!(bytes[..n], expected[i]);
            }
        }
        let stats = sender.stats_snapshot();
        assert_eq!(stats.raw_packets_sent - before.raw_packets_sent, 34);
        assert_eq!(
            stats.raw_bytes_sent - before.raw_bytes_sent,
            before.raw_bytes_sent * 17
        );
        assert!(targets[2].0.try_recv(&mut [0; 1200]).is_err());
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn sendmmsg_fallback_skips_failed_datagram_without_replaying_the_prefix() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(0);
        Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
        handle.peers.insert(0, peer);
        let session = handle.peer_session(0).unwrap();
        let valid = [(channels::VOICE, Bytes::from_static(b"one"))];
        let later = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut other = test_peer_state(1);
        Arc::get_mut(&mut other).unwrap().addr = later.local_addr().unwrap();
        handle.peers.insert(1, other);
        let other_session = handle.peer_session(1).unwrap();
        let suffix = [(channels::VOICE, Bytes::from_static(b"three"))];
        // The second datagram cannot fit in any UDP packet. Linux accepts
        // the prefix, then the ordinary path reports the oversized suffix.
        let invalid = [(channels::VOICE, Bytes::from(vec![0u8; 65536]))];
        let mut failed = Vec::new();
        let (batched, result) = sender.try_send_unreliable_groups_with_failures(
            [
                (&session, &valid[..]),
                (&session, &invalid[..]),
                (&other_session, &suffix[..]),
            ],
            |peer| failed.push(peer.peer_id()),
        );
        assert!(result.is_err());
        assert_eq!(batched, 1);
        assert_eq!(failed, [session.peer_id()]);
        let mut bytes = [0; 32];
        let n = time::timeout(Duration::from_secs(1), socket.recv(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[2..n], b"one");
        let m = time::timeout(Duration::from_secs(1), later.recv(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[2..m], b"three");
        assert_eq!(sender.stats_snapshot().raw_packets_sent, 2);
        assert_eq!(sender.stats_snapshot().raw_bytes_sent, (n + m) as u64);
        assert!(socket.try_recv(&mut bytes).is_err());
        assert!(later.try_recv(&mut bytes).is_err());
    }

    #[tokio::test]
    async fn dedicated_sender_preserves_source_port_merged_wire_and_statistics() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        // Pin the classic Merged framing: the default send path now packs CompactMerged.
        handle.set_compact_merge_send(false);
        let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(0);
        Arc::get_mut(&mut peer).unwrap().addr = receiver.local_addr().unwrap();
        handle.peers.insert(0, peer);
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let session = handle.peer_session(0).unwrap();
        let packets = [
            (channels::VOICE, Bytes::from_static(b"one")),
            (channels::VOICE_LARGE, Bytes::from_static(b"two")),
        ];
        assert_eq!(
            sender
                .try_send_session_many_unreliable_packets(&session, &packets)
                .unwrap(),
            1
        );
        let mut bytes = [0; 1200];
        let (length, source) =
            time::timeout(Duration::from_secs(1), receiver.recv_from(&mut bytes))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, handle.local_addr().unwrap());
        assert_eq!(
            PacketProperty::from_byte(bytes[0]),
            Some(PacketProperty::Merged)
        );
        assert_eq!(&bytes[5..8], b"one");
        assert_eq!(&bytes[12..15], b"two");
        assert_eq!(handle.stats_snapshot().raw_packets_sent, 1);
        assert_eq!(handle.stats_snapshot().raw_bytes_sent, length as u64);
    }

    #[tokio::test]
    async fn contended_depth_sampling_does_not_wait_or_hold_peer_map_guards() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        enqueue_reliable_payload(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[1]);
        let outgoing = peer.outgoing_reliable.lock();
        let datagrams = peer.pending_datagrams.lock();
        let (tx, rx) = std::sync::mpsc::channel();
        let sampling_handle = handle.clone();
        let worker = std::thread::spawn(move || {
            tx.send(sampling_handle.depths_snapshot()).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(1));
        // While queue guards are still held, a returned sampler must leave the peer map free.
        if result.is_ok() {
            handle.peers.remove(&peer.id);
        }
        // Release locks even on failure so a regression cannot leave a worker stuck forever.
        drop(datagrams);
        drop(outgoing);
        worker.join().unwrap();
        let snapshot = result.expect("sampling must not wait for contended queue locks");
        assert_eq!(snapshot.peers, 1);
        assert_eq!(snapshot.reliable_pending, 0);
        assert_eq!(snapshot.reliable_queued, None);
        assert_eq!(snapshot.pending_datagrams, None);
        assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
    }

    #[tokio::test]
    async fn non_reliable_drop_counter_excludes_retries_and_respects_statistics_toggle() {
        let (handle, _events) =
            TransportHandle::bind_with_statistics_options(loopback_addr(0), true, false)
                .await
                .unwrap();
        handle.shutdown();
        let peer = test_peer_state(0);
        handle.peers.insert(peer.id, peer.clone());
        handle.test_blocked_send_addrs.write().insert(peer.addr);

        // Retained reliable/ACK datagrams and MTU probes use this raw path.
        assert!(!handle.try_send_raw_to(&[1], peer.addr).unwrap());
        assert_eq!(handle.stats_snapshot().raw_send_would_block, 1);
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);

        let single = [(channels::AVATAR, Bytes::from_static(&[1]))];
        assert_eq!(
            handle
                .try_send_many_unreliable_bytes(peer.id, &single)
                .unwrap(),
            0
        );
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);

        let merged = [single[0].clone(), single[0].clone()];
        assert_eq!(
            handle
                .try_send_many_unreliable_bytes(peer.id, &merged)
                .unwrap(),
            0
        );
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 2);

        // Exercise the flush, oversized, and trailing-merged branches (three datagrams).
        let split = [
            single[0].clone(),
            (channels::AVATAR, Bytes::from(vec![1; 1300])),
            single[0].clone(),
        ];
        assert_eq!(
            handle
                .try_send_many_unreliable_bytes(peer.id, &split)
                .unwrap(),
            0
        );
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 5);

        let mixed = [
            (
                channels::AVATAR,
                DeliveryMethod::Unreliable,
                Bytes::from_static(&[1]),
            ),
            (
                channels::AVATAR,
                DeliveryMethod::Sequenced,
                Bytes::from_static(&[2]),
            ),
            (
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                Bytes::from_static(&[3]),
            ),
        ];
        assert_eq!(handle.try_send_many_bytes(peer.id, &mixed).unwrap(), 0);
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 6);
        assert_eq!(handle.queued_reliable_count(), 1);
        assert_eq!(handle.stats_snapshot().raw_send_would_block, 7);

        handle.set_statistics_enabled(false);
        handle
            .try_send_many_unreliable_bytes(peer.id, &single)
            .unwrap();
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);
        assert_eq!(
            handle
                .stats
                .non_reliable_dropped_datagrams
                .load(Ordering::Relaxed),
            6
        );
        handle.set_statistics_enabled(true);
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);
        handle
            .try_send_many_unreliable_bytes(peer.id, &single)
            .unwrap();
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);

        handle.disconnect(peer.id, "test").await.unwrap();
        handle
            .try_send_many_unreliable_bytes(peer.id, &single)
            .unwrap();
        assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);
    }

    #[test]
    fn mtu_probe_requires_exact_pending_echo_and_stops_after_timeout() {
        let now = Instant::now();
        let mut probe = MtuProbeState::new(now);
        assert!(probe.next_packet(now, 2).is_none());
        let first = probe.next_packet(now + MTU_PROBE_INTERVAL, 2).unwrap();
        assert_eq!(first.len(), 1164);
        assert_eq!(first[0], PacketProperty::MtuCheck as u8 | (2 << 5));
        let mut response = first.clone();
        response[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        let mut forged = response.clone();
        forged[5] ^= 1;
        assert_eq!(probe.accept_response(&forged, 2), None);
        assert_eq!(probe.accept_response(&response, 1), None);
        assert_eq!(probe.accept_response(&response[..1163], 2), None);
        assert_eq!(probe.accept_response(&response, 2), Some(1164));
        assert_eq!(probe.accept_response(&response, 2), None);

        let mut failed = MtuProbeState::new(now);
        for attempt in 0..MAX_MTU_PROBE_ATTEMPTS {
            let packet = failed
                .next_packet(now + MTU_PROBE_INTERVAL * (u32::from(attempt) + 1), 0)
                .unwrap();
            assert_eq!(packet.len(), 1164);
        }
        assert!(failed
            .next_packet(
                now + MTU_PROBE_INTERVAL * (u32::from(MAX_MTU_PROBE_ATTEMPTS) + 1),
                0
            )
            .is_none());
        assert_eq!(failed.next_step, LITENETLIB_MTU_STEPS.len());
    }

    #[tokio::test]
    async fn blocked_mtu_probes_do_not_use_attempts_or_replace_sent_token() {
        let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let addr = client.local_addr().unwrap();
        let now = Instant::now();
        let mut probe = MtuProbeState::new(now);
        server.test_blocked_send_addrs.write().insert(addr);
        for interval in 1..=MAX_MTU_PROBE_ATTEMPTS {
            try_send_mtu_probe(
                &mut probe,
                now + MTU_PROBE_INTERVAL * u32::from(interval),
                2,
                |packet| server.try_send_raw_to(packet, addr),
            )
            .unwrap();
            assert_eq!(probe.attempts, 0);
            assert_eq!(probe.pending, None);
            assert_eq!(probe.next_step, 1);
        }

        server.test_blocked_send_addrs.write().remove(&addr);
        server.wait_writable().await;
        try_send_mtu_probe(
            &mut probe,
            now + MTU_PROBE_INTERVAL * u32::from(MAX_MTU_PROBE_ATTEMPTS + 1),
            2,
            |packet| server.try_send_raw_to(packet, addr),
        )
        .unwrap();
        let mut received = [0u8; 2048];
        let (len, _) = time::timeout(Duration::from_secs(1), client.recv_from(&mut received))
            .await
            .unwrap()
            .unwrap();
        let mut response = received[..len].to_vec();
        response[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        assert_eq!(probe.attempts, 1);
        let sent_token = probe.pending;

        server.test_blocked_send_addrs.write().insert(addr);
        try_send_mtu_probe(
            &mut probe,
            now + MTU_PROBE_INTERVAL * u32::from(MAX_MTU_PROBE_ATTEMPTS + 2),
            2,
            |packet| server.try_send_raw_to(packet, addr),
        )
        .unwrap();
        assert_eq!(probe.pending, sent_token);
        assert_eq!(probe.attempts, 1);
        let mut forged = response.clone();
        forged[5] ^= 1;
        assert_eq!(probe.accept_response(&forged, 2), None);
        assert_eq!(probe.accept_response(&response, 1), None);
        assert_eq!(probe.accept_response(&response, 2), Some(len));
        assert_eq!(probe.accept_response(&response, 2), None);
        server.shutdown();
    }

    #[tokio::test]
    async fn split_singleton_compact_entries_rewrite_to_bare_unreliable() {
        // Loopback rather than `any_addr(0)`: dual-stack wildcard binds with an ephemeral port
        // fail on Windows with AddrNotAvailable (10049).
        let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer = server
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 7,
                local_peer_id: 0,
            })
            .await
            .unwrap();

        // Two payloads that cannot share the default 1200-byte datagram: each
        // needs 3 framing bytes + 700 payload bytes, so the MTU-split flush
        // and the trailing datagram each hold exactly one entry. Both must
        // arrive as bare Unreliable packets (payload + 2) rather than
        // single-entry CompactMerged wrappers (payload + 3), mirroring
        // `build_compact_merged_datagrams` and BasisVR `SendMerged`.
        let packets = [
            (channels::CHAT, Bytes::from(vec![1u8; 700])),
            (channels::AVATAR, Bytes::from(vec![2u8; 700])),
        ];
        assert_eq!(
            server
                .try_send_many_unreliable_bytes(peer, &packets)
                .unwrap(),
            2
        );

        let mut recv = vec![0u8; 2048];
        let mut seen = Vec::new();
        time::timeout(Duration::from_secs(5), async {
            while seen.len() < 2 {
                let (len, _) = client.recv_from(&mut recv).await.unwrap();
                if recv[0] & 0x1f != PacketProperty::Unreliable as u8 {
                    continue;
                }
                seen.push(recv[..len].to_vec());
            }
        })
        .await
        .unwrap();
        assert_eq!(seen.len(), 2);
        for (datagram, (channel, payload)) in seen.iter().zip([
            (channels::CHAT, vec![1u8; 700]),
            (channels::AVATAR, vec![2u8; 700]),
        ]) {
            assert_eq!(datagram[0] & 0x1f, PacketProperty::Unreliable as u8);
            assert_eq!(datagram.len(), payload.len() + 2);
            assert_eq!(datagram[1], channel);
            assert_eq!(&datagram[2..], payload.as_slice());
        }
        server.shutdown();
    }

    #[tokio::test]
    async fn compact_toggle_off_sends_legacy_merged_on_fast_path() {
        let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer = server
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 7,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        assert!(server.compact_merge_send());
        server.set_compact_merge_send(false);
        assert!(!server.compact_merge_send());

        let packets = [
            (channels::CHAT, Bytes::from(vec![1u8; 10])),
            (channels::AVATAR, Bytes::from(vec![2u8; 10])),
        ];
        assert_eq!(
            server
                .try_send_many_unreliable_bytes(peer, &packets)
                .unwrap(),
            1
        );

        let mut recv = vec![0u8; 2048];
        let len = time::timeout(Duration::from_secs(5), async {
            loop {
                let (len, _) = client.recv_from(&mut recv).await.unwrap();
                let property = recv[0] & 0x1f;
                if property == PacketProperty::Merged as u8
                    || property == PacketProperty::CompactMerged as u8
                {
                    break len;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(recv[0] & 0x1f, PacketProperty::Merged as u8);
        // Legacy framing: u16 length + full 2-byte Unreliable header per entry.
        assert_eq!(len, 1 + 2 * (2 + 2 + 10));
        server.shutdown();
    }

    #[tokio::test]
    async fn configured_ping_timeout_and_fixed_mtu_reach_the_socket() {
        for (discovery, fixed_mtu) in [(false, 0), (true, 900)] {
            let config = ServerConfig {
                ping_interval: 35,
                disconnect_timeout: 350,
                mtu_discovery: discovery,
                mtu_override: fixed_mtu,
                ..ServerConfig::default()
            };
            let (server, mut events) =
                TransportHandle::bind_with_server_config(loopback_addr(0), &config)
                    .await
                    .unwrap();
            let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
            let session = server
                .accept_session(&ConnectionRequest {
                    remote_addr: client.local_addr().unwrap(),
                    connection_number: 0,
                    connect_time: 1,
                    local_peer_id: 0,
                    payload: Bytes::new(),
                })
                .await
                .unwrap();
            let mtu = if fixed_mtu == 0 {
                LITENETLIB_INITIAL_MTU
            } else {
                fixed_mtu as usize
            };
            assert_eq!(server.peer_mtu(session.peer_id()), mtu);
            assert!(matches!(
                server
                    .send_session(
                        &session,
                        1,
                        DeliveryMethod::ReliableOrdered,
                        &vec![0; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES + 1],
                    )
                    .await,
                Err(TransportError::PacketTooLarge)
            ));
            if fixed_mtu > 0 {
                assert!(matches!(
                    server
                        .send_session(&session, 1, DeliveryMethod::Unreliable, &vec![0; mtu])
                        .await,
                    Err(TransportError::PacketTooLarge)
                ));
                let mixed_voice = [(7, vec![0x31; 100], None), (7, vec![0x32; 1_000], None)];
                assert_eq!(
                    server
                        .try_send_session_many_unreliable_packets(&session, &mixed_voice)
                        .unwrap(),
                    1,
                    "an oversized voice frame must not discard a fitting frame"
                );
                let mut voice_buf = [0u8; 2048];
                let len = time::timeout(Duration::from_secs(1), async {
                    loop {
                        let len = client.recv(&mut voice_buf).await.unwrap();
                        if PacketProperty::from_byte(voice_buf[0])
                            == Some(PacketProperty::Unreliable)
                        {
                            break len;
                        }
                    }
                })
                .await
                .unwrap();
                assert_eq!(len, 102);
                assert!(matches!(
                    server
                        .send_session(&session, 7, DeliveryMethod::Unreliable, &vec![0; 1_000])
                        .await,
                    Err(TransportError::PacketTooLarge)
                ));
                server
                    .send_session(&session, 1, DeliveryMethod::ReliableOrdered, &vec![0; mtu])
                    .await
                    .unwrap();
            }
            session.state.mtu_probe.lock().next_at = Instant::now();
            let mut packet = [0u8; 2048];
            time::timeout(Duration::from_secs(1), async {
                let mut pings = 0;
                while pings < 2 {
                    let len = client.recv(&mut packet).await.unwrap();
                    assert!(len <= mtu);
                    let property = PacketProperty::from_byte(packet[0]);
                    assert_ne!(property, Some(PacketProperty::MtuCheck));
                    pings += usize::from(property == Some(PacketProperty::Ping));
                }
            })
            .await
            .unwrap();
            time::timeout(Duration::from_secs(2), async {
                while let Some(event) = events.recv().await {
                    if matches!(
                        event,
                        ServerEvent::PeerDisconnected {
                            reason: DisconnectReason::Timeout,
                            ..
                        }
                    ) {
                        return;
                    }
                }
                panic!("transport event stream closed");
            })
            .await
            .unwrap();
            server.shutdown();
        }
    }

    #[tokio::test]
    async fn non_multiple_ping_deadline_precedes_disconnect_timeout() {
        let config = ServerConfig {
            ping_interval: 151,
            disconnect_timeout: 190,
            ..ServerConfig::default()
        };
        let (server, mut events) =
            TransportHandle::bind_with_server_config(loopback_addr(0), &config)
                .await
                .unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let _session = server
            .accept_session_awaiting_seal(&ConnectionRequest {
                remote_addr: client.local_addr().unwrap(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
                payload: Bytes::new(),
            })
            .await
            .unwrap();
        let started = Instant::now();
        let mut buf = [0u8; 64];
        let len = time::timeout(Duration::from_millis(185), async {
            loop {
                let len = client.recv(&mut buf).await.unwrap();
                if PacketProperty::from_byte(buf[0]) == Some(PacketProperty::Ping) {
                    break len;
                }
            }
        })
        .await
        .expect("keepalive ping should arrive before disconnect timeout");
        assert_eq!(len, 3, "keepalive framing stays the legacy three-byte Ping");
        assert_eq!(buf[0] & 0x1f, PacketProperty::Ping as u8);
        assert_eq!(u16::from_le_bytes([buf[1], buf[2]]), 0);
        assert_eq!(
            PacketProperty::from_byte(buf[0]),
            Some(PacketProperty::Ping)
        );
        assert!(started.elapsed() < Duration::from_millis(185));
        time::timeout(Duration::from_secs(1), async {
            while let Some(event) = events.recv().await {
                if matches!(
                    event,
                    ServerEvent::PeerDisconnected {
                        reason: DisconnectReason::Timeout,
                        ..
                    }
                ) {
                    return;
                }
            }
            panic!("transport event stream closed");
        })
        .await
        .unwrap();
        server.shutdown();
    }

    #[tokio::test]
    async fn negotiated_mtu_allows_larger_merged_unreliable_datagram() {
        let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let peer = server
            .accept(&ConnectionRequest {
                remote_addr: client_addr,
                payload: Bytes::new(),
                connection_number: 1,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        assert_eq!(server.peer_mtu(peer), LITENETLIB_INITIAL_MTU);

        let mut recv = vec![0u8; 2048];
        time::timeout(Duration::from_secs(5), async {
            while server.peer_mtu(peer) < 1392 {
                let (len, from) = client.recv_from(&mut recv).await.unwrap();
                if recv[0] & 0x1f != PacketProperty::MtuCheck as u8 {
                    continue;
                }
                assert_eq!(from, server.local_addr().unwrap());
                assert!(LITENETLIB_MTU_STEPS.contains(&len));
                let mut response = recv[..len].to_vec();
                response[0] = (response[0] & 0xe0) | PacketProperty::MtuOk as u8;
                client.send_to(&response, from).await.unwrap();
            }
        })
        .await
        .unwrap();
        assert!(server.peer_mtu(peer) >= 1392);

        let packets = [
            (channels::CHAT, Bytes::from(vec![1u8; 650])),
            (channels::CHAT, Bytes::from(vec![2u8; 650])),
        ];
        assert_eq!(
            server
                .try_send_many_unreliable_bytes(peer, &packets)
                .unwrap(),
            1
        );
        let len = time::timeout(Duration::from_secs(1), async {
            loop {
                let (len, _) = client.recv_from(&mut recv).await.unwrap();
                if recv[0] & 0x1f == PacketProperty::CompactMerged as u8 {
                    break len;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(recv[0] & 0x1f, PacketProperty::CompactMerged as u8);
        // Compact entries strip the 2-byte Unreliable header; 650-byte payloads
        // need the long (tag + u16) form: 1 + 2 * (3 + 650).
        assert_eq!(len, 1 + 2 * (3 + 650));
        assert!(len <= server.peer_mtu(peer));
        server.shutdown();
    }

    #[test]
    fn extended_reliable_counters_do_not_collect_until_enabled() {
        let peer = test_peer_state(1);
        let stats = TransportStats::new(true, false);

        record_pending_reliable(&peer, 1, 0, vec![1], Some(&stats));
        assert_eq!(stats.reliable_window_fills.load(Ordering::Relaxed), 0);

        stats.extended_enabled.store(true, Ordering::Relaxed);
        record_pending_reliable(&peer, 1, 1, vec![2], Some(&stats));
        assert_eq!(stats.reliable_window_fills.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn oversized_reliable_payload_uses_litenetlib_fragments() {
        let state = PeerState {
            id: 7,
            addr: "127.0.0.1:4296".parse().unwrap(),
            ordered_admission: OrderedPeerAdmissionCounts::default(),
            connection_number: 2,
            connect_time: 123,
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
        };
        let payload = (0..RELIABLE_FRAGMENT_PAYLOAD_SIZE * 2 + 1)
            .map(|index| (index & 0xff) as u8)
            .collect::<Vec<_>>();

        enqueue_reliable_payload(
            &state,
            channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
            DeliveryMethod::ReliableOrdered,
            &payload,
        );

        let channel_id = DeliveryMethod::channel_id(
            channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
            DeliveryMethod::ReliableOrdered,
        );
        let queued = state
            .outgoing_reliable
            .lock()
            .get_mut(&channel_id)
            .unwrap()
            .drain(..)
            .collect::<Vec<_>>();
        assert_eq!(queued.len(), 3);

        let mut reassembled = Vec::new();
        for (part, outgoing) in queued.into_iter().enumerate() {
            let packet = build_queued_reliable_packet(&state, channel_id, outgoing);
            assert!(packet.bytes.len() <= LITENETLIB_INITIAL_MTU);
            assert_eq!(
                packet.bytes[0],
                PacketProperty::Channeled as u8 | (2 << 5) | 0x80
            );
            assert_eq!(
                u16::from_le_bytes([packet.bytes[1], packet.bytes[2]]),
                part as u16
            );
            assert_eq!(packet.bytes[3], channel_id);
            assert_eq!(u16::from_le_bytes([packet.bytes[4], packet.bytes[5]]), 1);
            assert_eq!(
                u16::from_le_bytes([packet.bytes[6], packet.bytes[7]]),
                part as u16
            );
            assert_eq!(u16::from_le_bytes([packet.bytes[8], packet.bytes[9]]), 3);
            reassembled.extend_from_slice(&packet.bytes[LITENETLIB_FRAGMENTED_HEADER_SIZE..]);
        }

        assert_eq!(reassembled, payload);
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

    #[tokio::test]
    async fn compact_merged_unreliable_entry_decodes_to_message_event() {
        // Loopback rather than `any_addr(0)`: dual-stack wildcard binds with an ephemeral port
        // fail on Windows with AddrNotAvailable (10049).
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let remote_addr = remote.local_addr().unwrap();
        let request = ConnectionRequest {
            remote_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 123,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let peer_state = handle.peers.get(&peer).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(4);

        let packet = [
            PacketProperty::CompactMerged as u8,
            channels::CHAT,
            3,
            1,
            2,
            3,
        ];
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, &packet, &peer_state)
            .await
            .unwrap();

        match rx.recv().await.unwrap() {
            ServerEvent::Message {
                peer: event_peer,
                channel,
                delivery,
                payload,
                ..
            } => {
                assert_eq!(event_peer, peer);
                assert_eq!(channel, channels::CHAT);
                assert_eq!(delivery, DeliveryMethod::Unreliable);
                assert_eq!(payload.as_ref(), &[1, 2, 3]);
            }
            other => panic!("unexpected event: {other:?}"),
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn merged_parsers_reject_nested_wrappers_and_keep_flat_entries() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let remote_addr = remote.local_addr().unwrap();
        let request = ConnectionRequest {
            remote_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 123,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let peer_state = handle.peers.get(&peer).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(16);

        let unreliable = [PacketProperty::Unreliable as u8, channels::CHAT, 0x51];
        let classic = |child: &[u8]| {
            let mut packet = vec![PacketProperty::Merged as u8, child.len() as u8, 0];
            packet.extend_from_slice(child);
            packet
        };
        let compact = |child: &[u8]| {
            let mut packet = vec![PacketProperty::CompactMerged as u8, 0x40, child.len() as u8];
            packet.extend_from_slice(child);
            packet
        };

        // Each nested wrapper contains a valid message that the old recursive
        // dispatch path would emit. Four bytes also make compact raw entries
        // structurally admissible where needed.
        for child_property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
            let nested_message = [PacketProperty::Unreliable as u8, channels::CHAT, 0x61];
            let child = match child_property {
                PacketProperty::Merged => classic(&nested_message),
                PacketProperty::CompactMerged => {
                    vec![PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x61]
                }
                _ => unreachable!(),
            };
            let classic_nested = classic(&child);
            process_merged_packet(&handle, &tx, remote_addr, &classic_nested, &peer_state)
                .await
                .unwrap();
            let compact_nested = compact(&child);
            process_compact_merged_packet(
                &handle,
                &tx,
                remote_addr,
                0,
                &compact_nested,
                &peer_state,
            )
            .await
            .unwrap();
            assert!(rx.try_recv().is_err());
        }

        // A deeply nested sequence cannot restart recursive dispatch.
        let mut deeply_nested = classic(&unreliable);
        for _ in 0..32 {
            deeply_nested = classic(&deeply_nested);
        }
        process_merged_packet(&handle, &tx, remote_addr, &deeply_nested, &peer_state)
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());

        // Truncated and malformed nested frames are ignored without dispatch.
        for malformed in [
            vec![
                PacketProperty::Merged as u8,
                4,
                0,
                PacketProperty::Merged as u8,
            ],
            vec![PacketProperty::Merged as u8, 1],
            vec![PacketProperty::CompactMerged as u8, 0x40],
            vec![
                PacketProperty::CompactMerged as u8,
                0x40,
                4,
                PacketProperty::CompactMerged as u8,
            ],
        ] {
            if malformed[0] & 0x1f == PacketProperty::Merged as u8 {
                process_merged_packet(&handle, &tx, remote_addr, &malformed, &peer_state)
                    .await
                    .unwrap();
            } else {
                process_compact_merged_packet(
                    &handle,
                    &tx,
                    remote_addr,
                    0,
                    &malformed,
                    &peer_state,
                )
                .await
                .unwrap();
            }
        }
        assert!(rx.try_recv().is_err());

        // Flat classic/compact Unreliable, classic reliable data and control,
        // and compact raw ACK entries use their ordinary decoder paths.
        let flat_classic = classic(&unreliable);
        process_merged_packet(&handle, &tx, remote_addr, &flat_classic, &peer_state)
            .await
            .unwrap();
        let reliable_channel =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let reliable = [
            PacketProperty::Channeled as u8,
            0,
            0,
            reliable_channel,
            0x53,
        ];
        let flat_classic_reliable = classic(&reliable);
        process_merged_packet(
            &handle,
            &tx,
            remote_addr,
            &flat_classic_reliable,
            &peer_state,
        )
        .await
        .unwrap();
        let ping = [PacketProperty::Ping as u8, 0x34, 0x12];
        let flat_classic_ping = classic(&ping);
        process_merged_packet(&handle, &tx, remote_addr, &flat_classic_ping, &peer_state)
            .await
            .unwrap();
        let mut pong = [0u8; 32];
        let pong_len = time::timeout(Duration::from_secs(1), async {
            loop {
                let len = remote.recv_from(&mut pong).await.unwrap().0;
                if pong[0] & 0x1f == PacketProperty::Pong as u8 {
                    break len;
                }
            }
        })
        .await
        .unwrap();
        assert!(pong_len >= 3);
        assert_eq!(&pong[1..3], &[0x34, 0x12]);

        let flat_compact = [PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x52];
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, &flat_compact, &peer_state)
            .await
            .unwrap();

        let pending = build_outbound_packet(
            &peer_state,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"compact-ack-regression",
        );
        let (pending_channel, pending_sequence) = pending.reliable_key.unwrap();
        record_pending_reliable(
            &peer_state,
            pending_channel,
            pending_sequence,
            pending.bytes,
            None,
        );
        assert_eq!(peer_state.total_pending(), 1);
        let mut ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
        let bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
        ack_bits[bit / 8] |= 1 << (bit % 8);
        let ack = build_ack_packet(0, pending_channel, pending_sequence, &ack_bits);
        let mut compact_raw_ack = vec![PacketProperty::CompactMerged as u8, 0x40, ack.len() as u8];
        compact_raw_ack.extend_from_slice(&ack);
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, &compact_raw_ack, &peer_state)
            .await
            .unwrap();
        assert_eq!(peer_state.total_pending(), 0);

        for expected in [0x51, 0x53, 0x52] {
            match rx.recv().await.unwrap() {
                ServerEvent::Message {
                    payload, delivery, ..
                } => {
                    assert_eq!(payload.as_ref(), &[expected]);
                    if expected == 0x53 {
                        assert_eq!(delivery, DeliveryMethod::ReliableOrdered);
                    } else {
                        assert_eq!(delivery, DeliveryMethod::Unreliable);
                    }
                }
                other => panic!("unexpected flat merged event: {other:?}"),
            }
        }
        assert!(rx.try_recv().is_err());
        handle.shutdown();
    }

    #[tokio::test]
    async fn compact_merged_send_encoder_round_trips_through_decoder() {
        // The new send encoder must agree with the receive decoder byte for
        // byte, including the >255 long-length form and multi-entry batches.
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let remote_addr = remote.local_addr().unwrap();
        let request = ConnectionRequest {
            remote_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 123,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let peer_state = handle.peers.get(&peer).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(8);

        let unreliable = |channel: u8, payload: Vec<u8>| {
            let mut packet = vec![PacketProperty::Unreliable as u8, channel];
            packet.extend_from_slice(&payload);
            packet
        };
        let packets = vec![
            unreliable(channels::CHAT, vec![1, 2, 3]),
            unreliable(channels::AVATAR, vec![9u8; 300]),
            unreliable(channels::SCENE, vec![7]),
        ];
        let expected: Vec<(u8, Vec<u8>)> = packets
            .iter()
            .map(|packet| (packet[1], packet[2..].to_vec()))
            .collect();
        let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, packets);
        assert!(!datagrams.is_empty());
        for datagram in &datagrams {
            assert_eq!(datagram[0] & 0x1f, PacketProperty::CompactMerged as u8);
            process_compact_merged_packet(&handle, &tx, remote_addr, 0, datagram, &peer_state)
                .await
                .unwrap();
        }

        for (channel, payload) in expected {
            match rx.recv().await.unwrap() {
                ServerEvent::Message {
                    peer: event_peer,
                    channel: event_channel,
                    delivery,
                    payload: event_payload,
                    ..
                } => {
                    assert_eq!(event_peer, peer);
                    assert_eq!(event_channel, channel);
                    assert_eq!(delivery, DeliveryMethod::Unreliable);
                    assert_eq!(event_payload.as_ref(), payload.as_slice());
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn compact_mixed_raw_entry_round_trips_through_decoder() {
        // A Sequenced-style Channeled packet rides as a raw entry alongside
        // compact Unreliable entries and decodes back to both event kinds.
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let remote_addr = remote.local_addr().unwrap();
        let request = ConnectionRequest {
            remote_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 123,
            local_peer_id: 0,
        };
        let peer = handle.accept(&request).await.unwrap();
        let peer_state = handle.peers.get(&peer).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(8);

        let channel_id =
            DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
        let mut channeled = vec![PacketProperty::Channeled as u8, 0, 0, channel_id];
        channeled.extend_from_slice(&[10, 11]);
        let mut unreliable = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
        unreliable.extend_from_slice(&[1, 2, 3]);
        let datagrams = build_send_datagrams(
            0,
            MAX_MERGED_PACKET_SIZE,
            true,
            vec![unreliable.clone(), channeled.clone()],
        );
        assert_eq!(datagrams.len(), 1);
        assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, &datagrams[0], &peer_state)
            .await
            .unwrap();

        match rx.recv().await.unwrap() {
            ServerEvent::Message {
                peer: event_peer,
                channel,
                delivery,
                payload,
                ..
            } => {
                assert_eq!(event_peer, peer);
                assert_eq!(channel, channels::AVATAR);
                assert_eq!(delivery, DeliveryMethod::Unreliable);
                assert_eq!(payload.as_ref(), &[1, 2, 3]);
            }
            other => panic!("unexpected event: {other:?}"),
        }
        match rx.recv().await.unwrap() {
            ServerEvent::Message {
                peer: event_peer,
                channel,
                delivery,
                payload,
                ..
            } => {
                assert_eq!(event_peer, peer);
                assert_eq!(channel, channels::CHAT);
                assert_eq!(delivery, DeliveryMethod::ReliableOrdered);
                assert_eq!(payload.as_ref(), &[10, 11]);
            }
            other => panic!("unexpected event: {other:?}"),
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn peer_ids_reuse_only_after_cleanup_release() {
        let (handle, _events) = TransportHandle::bind(any_addr(0)).await.unwrap();
        let first = handle.allocate_peer_id().unwrap();
        let second = handle.allocate_peer_id().unwrap();
        assert_eq!(first, 0);
        assert_eq!(second, 1);

        handle.retire_peer_id(first);
        assert_eq!(handle.allocate_peer_id().unwrap(), 2);

        handle.recycle_peer_id(first);
        assert_eq!(handle.allocate_peer_id().unwrap(), first);
    }

    #[tokio::test]
    async fn synchronous_keepalive_ping_does_not_leave_peer_reliable_active() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(0);
        Arc::get_mut(&mut peer).unwrap().addr = receiver.local_addr().unwrap();
        Arc::get_mut(&mut peer).unwrap().dispatch_wake = Arc::clone(&handle.reliable_dispatch_wake);
        handle.peers.insert(0, Arc::clone(&peer));
        handle.wait_writable().await;

        let mut builder = MergedDatagramBuilder::new();
        send_keepalive_pings(&handle, &mut builder);
        assert!(
            !peer.reliable_active.load(Ordering::Acquire),
            "synchronously sent keepalive ping should not wake reliable dispatch"
        );
        let mut buf = [0u8; 64];
        let n = time::timeout(Duration::from_secs(1), receiver.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            PacketProperty::from_byte(buf[0]),
            Some(PacketProperty::Ping)
        );
        assert!(n >= 3);
        handle.shutdown();
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn compact_voice_burst_preserves_both_segments_and_short_tail() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(0);
        Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
        handle.peers.insert(0, peer);
        let session = handle.peer_session(0).unwrap();
        let frames: Vec<_> = (0..20)
            .map(|i| (channels::VOICE, vec![i; 80], None))
            .collect();
        let mut expected = Vec::new();
        TransportHandle::emit_compact(&session.state, &frames, |packet| {
            expected.push(packet.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(expected.len(), 2);
        assert!(expected[1].len() < expected[0].len());
        assert_eq!(
            sender
                .try_send_session_many_unreliable_packets(&session, &frames)
                .unwrap(),
            expected.len()
        );
        let mut buf = [0; 1500];
        for packet in expected {
            let n = time::timeout(Duration::from_secs(1), socket.recv(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&buf[..n], packet.as_slice());
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn sendmmsg_batches_many_small_messages_per_receiver_without_gso_kickout() {
        let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
        handle.shutdown();
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let mut targets = Vec::new();
        for id in 0..4 {
            let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
            let mut peer = test_peer_state(id);
            Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
            handle.peers.insert(id, peer);
            targets.push((socket, handle.peer_session(id).unwrap()));
        }
        // 24 small messages per receiver pack into 1 compact datagram each, so all
        // 4 receivers should travel via sendmmsg rather than kicking out to GSO.
        let packets: Vec<_> = (0..24)
            .map(|i| (channels::DELTA_AVATAR, vec![i as u8; 24], None))
            .collect();
        let groups: Vec<_> = targets
            .iter()
            .map(|(_, session)| (session, packets.as_slice()))
            .collect();
        assert_eq!(sender.try_send_unreliable_groups(groups).unwrap(), 4);
        for (socket, _) in &targets {
            let mut buf = [0u8; 1500];
            let n = time::timeout(Duration::from_secs(1), socket.recv(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                PacketProperty::from_byte(buf[0]),
                Some(PacketProperty::CompactMerged)
            );
            assert!(n > 24);
        }
    }
}
