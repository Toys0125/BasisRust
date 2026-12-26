pub mod framing;
use framing::build_send_datagrams;
#[cfg(test)]
use framing::{
    build_compact_merged_datagrams, build_merged_datagrams, COMPACT_LONG_LENGTH_FLAG,
    COMPACT_RAW_PACKET_FLAG,
};
use framing::{iter_compact_merged, iter_merged, CompactEntry};
pub mod wire;
#[cfg(test)]
use wire::ack_bit;
use wire::{
    build_ping_packet, build_pong_packet, parse_ack_header, reliable_window_capacity,
    AckBitmapFilter, AckHeader, ACK_BITMAP_SIZE, LITENETLIB_MTU_STEPS, SOCKET_BUFFER_SIZE,
    SOCKET_TTL,
};
pub use wire::{
    dotnet_utc_ticks, relative_sequence, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE,
    LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_FRAGMENTED_HEADER_SIZE,
    LITENETLIB_FRAGMENT_HEADER_SIZE, LITENETLIB_INITIAL_MTU, MAX_SEQUENCE,
    RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
#[cfg(target_os = "linux")]
mod linux_udp;
#[cfg(target_os = "linux")]
use linux_udp::send_raw_dontwait;
mod unreliable;
pub use unreliable::clear_current_thread_send_scratch;
mod lifecycle;
mod pre_auth;
mod reliable_send;
#[cfg(test)]
use reliable_send::{dequeue_reliable_window, record_pending_reliable};
use reliable_send::{
    enqueue_reliable_batch, enqueue_reliable_payload, is_reliable_delivery,
    record_pending_reliable_at_generation,
};
mod sealed_inbound;

#[cfg(test)]
mod bench_branches;
#[cfg(test)]
mod nat_tests;

#[cfg(test)]
use basis_protocol::channels;
use basis_protocol::{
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
#[cfg(test)]
const MAX_MERGED_PACKET_SIZE: usize = 1200;
const MTU_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_MTU_PROBE_ATTEMPTS: u8 = 4;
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

pub use unreliable::UnreliablePacket;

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
            || !wire::valid_mtu_packet(bytes, connection_number, PacketProperty::MtuOk)
            || bytes[5..13] != token.to_le_bytes()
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
    ordered_admission: Arc<parking_lot::RwLock<Option<Arc<OrderedAdmissionQueues>>>>,
    /// Send-side CompactMerged toggle (BasisVR `LNLTransportConfig` parity).
    /// Defaults to true; when false, qualifying batches pack as classic
    /// LiteNetLib Merged datagrams instead.
    compact_merge_send: Arc<AtomicBool>,
    #[cfg(test)]
    hooks: Arc<TestHooks>,
}

#[cfg(test)]
#[derive(Default)]
struct TestHooks {
    blocked_send_addrs: parking_lot::RwLock<HashSet<SocketAddr>>,
    event_full_count: AtomicUsize,
    ordered_rejected_count: AtomicUsize,
    ordered_duplicate_count: AtomicUsize,
    stale_connection_count: AtomicUsize,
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
            ordered_admission: Arc::new(parking_lot::RwLock::new(None)),
            compact_merge_send: Arc::new(AtomicBool::new(true)),
            #[cfg(test)]
            hooks: Arc::new(TestHooks::default()),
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
        let mut configured = self.ordered_admission.write();
        if configured.is_some() {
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
        self.record_raw_sent(1, || sent);
        Ok(())
    }

    #[inline]
    fn record_raw_sent(&self, packets: usize, bytes: impl FnOnce() -> usize) {
        if self.statistics_enabled() {
            self.stats
                .raw_packets_sent
                .fetch_add(packets as u64, Ordering::Relaxed);
            self.stats
                .raw_bytes_sent
                .fetch_add(bytes() as u64, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_raw_received(&self, len: usize) {
        if self.statistics_enabled() {
            self.stats
                .raw_packets_received
                .fetch_add(1, Ordering::Relaxed);
            self.stats
                .raw_bytes_received
                .fetch_add(len as u64, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    fn send_blocked(&self, addr: SocketAddr) -> bool {
        self.hooks.blocked_send_addrs.read().contains(&addr)
    }

    fn try_send_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<bool> {
        #[cfg(test)]
        if self.send_blocked(addr) {
            return self.cold_send_would_block();
        }
        let result = match (&self.synchronous_sender, &self.socket) {
            (Some(socket), _) => send_raw_dontwait(socket, bytes, addr),
            (None, Some(socket)) => socket.try_send_to(bytes, addr),
            (None, None) => send_raw_dontwait(&self.raw_socket, bytes, addr),
        };
        match result {
            Ok(sent) => {
                self.record_raw_sent(1, || sent);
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
            if self.claim_and_retire(&session) {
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
        let writer =
            lifecycle::disconnect_packet(request.connection_number, request.connect_time, payload);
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

    pub(crate) fn validate_fixed_mtu(
        &self,
        delivery: DeliveryMethod,
        payload_len: usize,
    ) -> Result<()> {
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

    /// Validate all payloads and admit reliable packets as one atomic batch.
    pub async fn send_many(
        &self,
        peer: PeerId,
        packets: &[(u8, DeliveryMethod, Vec<u8>)],
    ) -> Result<()> {
        if packets.is_empty() {
            return Ok(());
        }
        let Some(state) = self.peers.get(&peer).map(|p| p.clone()) else {
            return Ok(());
        };

        for (_, delivery, payload) in packets {
            self.validate_fixed_mtu(*delivery, payload.len())?;
        }
        let reliable_batch = packets
            .iter()
            .filter(|(_, delivery, _)| is_reliable_delivery(*delivery))
            .map(|(channel, delivery, payload)| (*channel, *delivery, payload.as_slice()))
            .collect::<Vec<_>>();
        if !enqueue_reliable_batch(&state, &reliable_batch) {
            return Err(TransportError::ReliableQueueFull);
        }

        let mut outbound = Vec::with_capacity(packets.len());
        for (channel, delivery, payload) in packets {
            if is_reliable_delivery(*delivery) {
                continue;
            }
            let built = build_outbound_packet(&state, *channel, *delivery, payload.as_slice());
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
        if !self.claim_and_retire(session) {
            return Ok(false);
        }
        let state = &session.state;
        let writer = lifecycle::disconnect_packet(
            state.connection_number,
            state.connect_time,
            payload.as_slice(),
        );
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
        // A full lifecycle queue leaves the fragment uncommitted for retry.
        if !self.retire_with_event(tx, session, DisconnectReason::Rejected(REASON.to_owned()))? {
            return Ok(false);
        }
        let state = &session.state;
        let writer = lifecycle::disconnect_packet(
            state.connection_number,
            state.connect_time,
            payload.as_slice(),
        );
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

#[cfg(not(target_os = "linux"))]
fn send_raw_dontwait(
    socket: &std::net::UdpSocket,
    bytes: &[u8],
    addr: SocketAddr,
) -> std::io::Result<usize> {
    socket.send_to(bytes, addr)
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
                handle.record_raw_received(len);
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
    (peer.addr == addr && matches_connection(handle, &peer, connection_number)).then_some(peer)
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
                    handle.record_raw_received(len);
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
                if let Some(ack) = parse_ack_header(bytes) {
                    *peer.last_seen.lock() = Instant::now();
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
            handle
                .hooks
                .event_full_count
                .fetch_add(1, Ordering::Relaxed);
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
                .hooks
                .ordered_duplicate_count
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
                .hooks
                .ordered_rejected_count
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
                .hooks
                .ordered_rejected_count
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
            .hooks
            .ordered_rejected_count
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
    let permit = match tx.try_reserve() {
        Ok(permit) => Some(permit),
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle
                .hooks
                .event_full_count
                .fetch_add(1, Ordering::Relaxed);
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
            handle
                .hooks
                .event_full_count
                .fetch_add(1, Ordering::Relaxed);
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

#[cfg(test)]
fn process_ack(peer: &PeerState, bytes: &[u8], stats: Option<&TransportStats>) {
    if let Some(ack) = parse_ack_header(bytes) {
        apply_ack(peer, ack, stats);
    }
}

/// Apply an incoming ACK window.
///
/// Any in-flight packet the ACK covers is released, wherever it sits in the channel's deque.
/// That leniency is load-bearing, not laziness: ACKs are individual UDP datagrams, so one can
/// be lost. If this only released a prefix, a single dropped ACK would leave the oldest packet
/// unacknowledged forever, every later ACK would compare negative against it, and the send
/// window would deadlock permanently. The window is at most `DEFAULT_WINDOW_SIZE` deep, so
/// scanning it is cheap -- and it is per channel, unlike the previous whole-peer scan.
fn apply_ack(peer: &PeerState, ack: AckHeader<'_>, stats: Option<&TransportStats>) {
    let AckHeader {
        channel_id,
        window_start: ack_window_start,
        bits: ack_bits,
        ..
    } = ack;
    if ack_bits.is_empty() {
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
    let mut pending = peer.pending_reliable.lock();
    let Some(queue) = pending.get_mut(&channel_id) else {
        drop(pending);
        cold_ack_unknown_channel(stats);
        return;
    };
    let oldest = queue.front().map_or(0, |item| item.sequence);
    let Some(filter) = AckBitmapFilter::new(oldest, ack_window_start, ack_bits) else {
        return cold_rejected_ack();
    };
    let before = queue.len();
    queue.retain(|item| !filter.acknowledges(item.sequence));
    let released = before - queue.len();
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
        bits: vec![0; ACK_BITMAP_SIZE],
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
    let pong = build_pong_packet(connection_number, sequence);
    handle.send_control_reply(&pong, remote_addr).await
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

fn is_valid_ping(bytes: &[u8]) -> bool {
    bytes.len() == 3
}

fn is_valid_pong(bytes: &[u8]) -> bool {
    bytes.len() == 11
}

#[inline]
fn is_valid_mtu_check(bytes: &[u8], connection_number: u8) -> bool {
    LITENETLIB_MTU_STEPS.contains(&bytes.len())
        && wire::validate_mtu_probe(bytes, connection_number)
}

async fn process_compact_merged_packet(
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
                *peer.last_seen.lock() = Instant::now();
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
            // Clone only expired sessions. Retirement rechecks both the incarnation
            // and its last activity after reserving capacity.
            let expired = handle.peers.get(&peer_id).and_then(|peer| {
                let idle = now.saturating_duration_since(*peer.last_seen.lock());
                (idle > handle.disconnect_timeout).then(|| PeerSession {
                    peer: peer_id,
                    state: peer.clone(),
                })
            });
            if let Some(session) = expired {
                if handle
                    .retire_with_event(&tx, &session, DisconnectReason::Timeout)
                    .is_err()
                {
                    return;
                }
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

/// Stage complete datagrams before the socket turn. The oldest generation
/// follows each datagram across MTU boundaries and WouldBlock retries.
struct MergedDatagramBuilder {
    packer: framing::Packer,
    datagrams: Vec<StagedDatagram>,
}

impl MergedDatagramBuilder {
    fn new() -> Self {
        Self {
            packer: framing::Packer::new(),
            datagrams: Vec::new(),
        }
    }

    fn reset(&mut self, connection_number: u8, mtu: usize) {
        self.packer.reset_classic(connection_number, mtu);
        self.datagrams.clear();
    }

    fn push(&mut self, packet: &[u8]) {
        self.push_with_generation(packet, u64::MAX);
    }

    fn push_with_generation(&mut self, packet: &[u8], generation: u64) {
        let staged = &mut self.datagrams;
        self.packer.push_packet(packet, generation, |datagram| {
            staged.push(StagedDatagram {
                oldest_generation: datagram.oldest_generation,
                bytes: datagram.into_bytes(),
            });
        });
    }

    fn seal_datagram(&mut self) {
        if let Some(datagram) = self.packer.finish() {
            self.datagrams.push(StagedDatagram {
                oldest_generation: datagram.oldest_generation,
                bytes: datagram.into_bytes(),
            });
        }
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

#[cfg(test)]
mod tests;
