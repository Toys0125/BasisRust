//! Socket setup, handle configuration and direct send operations.
use crate::admission::OrderedAdmissionQueues;
use crate::framing::build_send_datagrams;
use crate::lifecycle::{LifecycleEventSenders, PendingRequestInfo};
use crate::loops::{read_loop, timeout_loop};
use crate::peer::PeerState;
use crate::reliable::dispatch::{reliable_dispatch_loop, reliable_maintenance_loop};
use crate::reliable::send::{
    build_outbound_packet, enqueue_reliable_batch, enqueue_reliable_payload, is_reliable_delivery,
};
use crate::reliable::ReliableDispatchWake;
use crate::reorder_budget::ReorderBudget;
use crate::stats::TransportStats;
use crate::wire::{
    DeliveryMethod, PacketProperty, LITENETLIB_INITIAL_MTU, SOCKET_BUFFER_SIZE, SOCKET_TTL,
};
#[cfg(target_os = "linux")]
use crate::{
    linux_udp::send_raw_dontwait,
    loops::{blocking_read_thread, spawn_receiver_sentinel},
};
use crate::{
    pre_auth, PeerId, PeerSession, PeerSnapshot, RealtimeHandler, ReorderBudgetSnapshot, Result,
    ServerEvent, TransportError,
};
use basis_protocol::config::ServerConfig;
use basis_protocol::server_info::ServerInfoResponse;
use dashmap::DashMap;
use socket2::{Domain, Protocol, Socket, Type};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, Notify};
use tokio::time;

#[derive(Clone)]
pub struct TransportHandle {
    pub(crate) ping_interval: Duration,
    pub(crate) disconnect_timeout: Duration,
    pub(crate) initial_mtu: usize,
    pub(crate) fixed_mtu: bool,
    pub(crate) discover_mtu: bool,
    raw_socket: Arc<std::net::UdpSocket>,
    pub(crate) socket: Option<Arc<UdpSocket>>,
    pub(crate) synchronous_sender: Option<Arc<std::net::UdpSocket>>,
    pub(crate) peers: Arc<DashMap<PeerId, Arc<PeerState>>>,
    pub(crate) by_addr: Arc<DashMap<SocketAddr, PeerId>>,
    pub(crate) pending_requests: Arc<parking_lot::Mutex<HashMap<SocketAddr, PendingRequestInfo>>>,
    pub(crate) pre_auth_limiter: Arc<parking_lot::Mutex<pre_auth::Limiter>>,
    pub(crate) peer_allocation: Arc<parking_lot::Mutex<()>>,
    pub(crate) allocated_peer_ids: Arc<parking_lot::Mutex<HashSet<PeerId>>>,
    pub(crate) next_peer_id: Arc<AtomicU16>,
    pub(crate) timeout_scan_end: Arc<AtomicUsize>,
    pub(crate) reusable_peer_ids: Arc<parking_lot::Mutex<VecDeque<PeerId>>>,
    pub(crate) retired_peer_ids: Arc<parking_lot::Mutex<HashSet<PeerId>>>,
    pub(crate) shutdown: Arc<AtomicBool>,
    pub(crate) shutdown_notify: Arc<Notify>,
    pub(crate) reliable_dispatch_wake: Arc<ReliableDispatchWake>,
    pub(crate) stats: Arc<TransportStats>,
    pub(crate) reorder_budget: Arc<ReorderBudget>,
    pub(crate) realtime_handler: Arc<parking_lot::RwLock<Option<Arc<RealtimeHandler>>>>,
    pub(crate) lifecycle_event_senders: Arc<parking_lot::RwLock<Option<LifecycleEventSenders>>>,
    pub(crate) ordered_admission: Arc<parking_lot::RwLock<Option<Arc<OrderedAdmissionQueues>>>>,
    /// Send-side CompactMerged toggle (BasisVR `LNLTransportConfig` parity).
    /// Defaults to true; when false, qualifying batches pack as classic
    /// LiteNetLib Merged datagrams instead.
    compact_merge_send: Arc<AtomicBool>,
    #[cfg(test)]
    pub(crate) hooks: Arc<TestHooks>,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestHooks {
    pub(crate) blocked_send_addrs: parking_lot::RwLock<HashSet<SocketAddr>>,
    pub(crate) event_full_count: AtomicUsize,
    pub(crate) ordered_rejected_count: AtomicUsize,
    pub(crate) ordered_duplicate_count: AtomicUsize,
    pub(crate) stale_connection_count: AtomicUsize,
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
    pub(crate) async fn bind_with_options(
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

    pub(crate) fn is_current_peer_state(&self, peer: PeerId, expected: &Arc<PeerState>) -> bool {
        self.peers
            .get(&peer)
            .is_some_and(|state| Arc::ptr_eq(&state, expected))
    }

    pub(crate) fn route_realtime(&self, event: &ServerEvent, expected: &Arc<PeerState>) -> bool {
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

    /// Snapshot process-wide retained Ordered receive data and its fixed limits.
    pub fn reorder_budget_snapshot(&self) -> ReorderBudgetSnapshot {
        self.reorder_budget.snapshot()
    }

    pub fn set_compact_merge_send(&self, enabled: bool) {
        self.compact_merge_send.store(enabled, Ordering::Relaxed);
    }

    pub fn compact_merge_send(&self) -> bool {
        self.compact_merge_send.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) async fn wait_writable(&self) {
        if let Some(socket) = &self.socket {
            socket.writable().await.unwrap();
        }
    }

    // The blocking receiver must return to dispatch even when a reply can't
    // be sent. A duplicate request can elicit another ACK or control reply.
    pub(crate) async fn send_control_reply(&self, bytes: &[u8], addr: SocketAddr) -> Result<()> {
        if self.socket.is_some() {
            return self.send_raw_to(bytes, addr).await;
        }
        if !self.try_send_raw_to(bytes, addr)? && !self.shutdown.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
            self.try_send_raw_to(bytes, addr)?;
        }
        Ok(())
    }

    pub(crate) async fn send_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<()> {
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

    #[cfg(test)]
    pub(crate) fn send_blocked(&self, addr: SocketAddr) -> bool {
        self.hooks.blocked_send_addrs.read().contains(&addr)
    }

    pub(crate) fn try_send_raw_to(&self, bytes: &[u8], addr: SocketAddr) -> Result<bool> {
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
    pub(crate) fn try_send_non_reliable_raw_to(
        &self,
        bytes: &[u8],
        addr: SocketAddr,
    ) -> Result<bool> {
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
            state.control.confirmed_mtu.load(Ordering::Relaxed),
            self.compact_merge_send(),
            outbound,
        ) {
            self.send_raw_to(&packet, state.addr).await?;
        }
        Ok(())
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

    pub fn peer_addr(&self, peer: PeerId) -> Option<SocketAddr> {
        self.peers.get(&peer).map(|state| state.addr)
    }
}
