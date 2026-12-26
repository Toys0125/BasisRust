//! Pending requests, incarnation-safe peer allocation, replacement and retirement.
//! Reserve lifecycle capacity before locking allocation, then revalidate both indexes.
use crate::event::{reserve_pre_auth_events, try_reserve_lifecycle_event};
use crate::peer::PeerState;
use crate::wire::PacketProperty;
use crate::{
    pre_auth, sealed_inbound, ConnectionRequest, DisconnectReason, LifecycleEventReceivers, PeerId,
    PeerSession, Result, ServerEvent, TransportError, TransportHandle,
};
use basis_protocol::io::NetWriter;
use basis_protocol::version::LITENETLIB_PROTOCOL_ID;
use bytes::Bytes;
use parking_lot::MutexGuard;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::warn;

#[derive(Clone)]
pub(crate) struct LifecycleEventSenders {
    pub(crate) connections: mpsc::Sender<ServerEvent>,
    pub(crate) disconnects: mpsc::Sender<ServerEvent>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PendingRequestInfo {
    pub(crate) connect_time: i64,
    pub(crate) connection_number: u8,
    pub(crate) expires_at: Instant,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ParsedConnectRequest<'a> {
    payload: &'a [u8],
    connect_time: i64,
    local_peer_id: i32,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ConnectRequestParse<'a> {
    Ok(ParsedConnectRequest<'a>),
    InvalidProtocol,
    Malformed,
}

pub(crate) fn parse_connect_request(bytes: &[u8]) -> ConnectRequestParse<'_> {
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

pub(crate) async fn send_simple_property(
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

pub(crate) fn disconnect_matches(peer: &PeerState, bytes: &[u8], connection_number: u8) -> bool {
    if bytes.len() < 9 || connection_number != peer.connection_number {
        return false;
    }
    i64::from_le_bytes(
        bytes[1..9]
            .try_into()
            .expect("disconnect header length checked"),
    ) == peer.connect_time
}

type Permit<'a> = mpsc::Permit<'a, ServerEvent>;

enum Retirement<'a> {
    /// Local disconnect or failed accept. The caller will drain readers and recycle.
    ClaimCleanup,
    /// The event consumer will claim cleanup, drain readers and recycle.
    Notify(Permit<'a>, DisconnectReason),
}

struct ConnectionPermits<'a> {
    request: Permit<'a>,
    disconnect: Option<Permit<'a>>,
}

impl<'a> ConnectionPermits<'a> {
    fn reserve(
        tx: &'a mpsc::Sender<ServerEvent>,
        lifecycle: Option<&'a LifecycleEventSenders>,
        replacing: bool,
    ) -> Result<Option<Self>> {
        if let Some(senders) = lifecycle {
            let Some(request) = try_reserve_lifecycle_event(&senders.connections)? else {
                return Ok(None);
            };
            let disconnect = if replacing {
                let Some(permit) = try_reserve_lifecycle_event(&senders.disconnects)? else {
                    return Ok(None);
                };
                Some(permit)
            } else {
                None
            };
            Ok(Some(Self {
                request,
                disconnect,
            }))
        } else {
            let count = if replacing { 2 } else { 1 };
            let Some(mut permits) = reserve_pre_auth_events(tx, count)? else {
                return Ok(None);
            };
            let disconnect = if replacing { permits.next() } else { None };
            let request = permits
                .next()
                .expect("connection request capacity reserved");
            Ok(Some(Self {
                request,
                disconnect,
            }))
        }
    }
}

impl TransportHandle {
    /// The allocation guard serializes both indexes, ID retirement and event order.
    /// A newer connection request must never overtake its predecessor's disconnect.
    /// Perform reorder cleanup only after releasing the allocation guard.
    fn retire_session(
        &self,
        _allocation: &MutexGuard<'_, ()>,
        session: &PeerSession,
        retirement: Retirement<'_>,
    ) -> bool {
        if !self.is_current_session(session) {
            return false;
        }
        let state = &session.state;
        let owns_address = self
            .by_addr
            .get(&state.addr)
            .is_some_and(|id| *id == session.peer);
        match &retirement {
            Retirement::ClaimCleanup => {
                if !state.read_gate.close_and_claim_cleanup() {
                    return false;
                }
            }
            Retirement::Notify(_, reason) => {
                if !owns_address {
                    return false;
                }
                match reason {
                    DisconnectReason::Timeout
                        if state.control.last_seen.lock().elapsed() <= self.disconnect_timeout =>
                    {
                        return false
                    }
                    DisconnectReason::Rejected(_) if state.read_gate.is_closed() => return false,
                    _ => {}
                }
                state.read_gate.close_admission();
            }
        }
        self.peers.remove(&session.peer);
        if owns_address {
            self.by_addr.remove(&state.addr);
        }
        self.retire_peer_id(session.peer);
        if let Retirement::Notify(permit, reason) = retirement {
            permit.send(ServerEvent::PeerDisconnected {
                peer: session.peer,
                session: session.clone(),
                reason,
            });
        }
        true
    }

    fn claim_and_retire(&self, session: &PeerSession) -> bool {
        let retired = self.retire_session(
            &self.peer_allocation.lock(),
            session,
            Retirement::ClaimCleanup,
        );
        if retired {
            session.state.clear_ordered_reorder();
        }
        retired
    }

    pub(crate) fn retire_with_event(
        &self,
        tx: &mpsc::Sender<ServerEvent>,
        session: &PeerSession,
        reason: DisconnectReason,
    ) -> Result<bool> {
        let senders = self.lifecycle_senders();
        let tx = senders.as_ref().map_or(tx, |senders| &senders.disconnects);
        let Some(permit) = try_reserve_lifecycle_event(tx)? else {
            #[cfg(test)]
            if matches!(reason, DisconnectReason::Remote) {
                self.hooks
                    .event_full_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            return Ok(false);
        };
        let retired = self.retire_session(
            &self.peer_allocation.lock(),
            session,
            Retirement::Notify(permit, reason),
        );
        if retired {
            session.state.clear_ordered_reorder();
        }
        Ok(retired)
    }

    pub(crate) async fn receive_connection_request(
        &self,
        tx: &mpsc::Sender<ServerEvent>,
        remote_addr: SocketAddr,
        connection_number: u8,
        bytes: &[u8],
    ) -> Result<()> {
        if !self.pre_auth_limiter.lock().allow(
            remote_addr.ip(),
            pre_auth::Kind::Connection,
            Instant::now(),
        ) {
            return Ok(());
        }
        let parsed = match parse_connect_request(bytes) {
            ConnectRequestParse::Malformed => return Ok(()),
            ConnectRequestParse::InvalidProtocol => {
                return send_simple_property(self, remote_addr, PacketProperty::InvalidProtocol)
                    .await;
            }
            ConnectRequestParse::Ok(parsed) => parsed,
        };

        let id = self.by_addr.get(&remote_addr).map(|entry| *entry);
        let prior = id
            .and_then(|id| self.peer_session(id))
            .filter(|session| session.state.addr == remote_addr);
        if let Some(session) = &prior {
            let peer = &session.state;
            if parsed.connect_time == peer.connect_time {
                let accept =
                    build_connect_accept(peer.connection_number, peer.connect_time, peer.id);
                return self
                    .send_control_reply(accept.as_slice(), remote_addr)
                    .await;
            }
            if parsed.connect_time < peer.connect_time {
                return Ok(());
            }
        }

        let senders = self.lifecycle_senders();
        let Some(permits) = ConnectionPermits::reserve(tx, senders.as_ref(), prior.is_some())?
        else {
            return Ok(());
        };
        let request = ConnectionRequest {
            remote_addr,
            payload: Bytes::copy_from_slice(parsed.payload),
            connection_number,
            connect_time: parsed.connect_time,
            local_peer_id: parsed.local_peer_id,
        };
        self.publish_connection_request(request, prior.as_ref(), permits);
        Ok(())
    }

    fn publish_connection_request(
        &self,
        request: ConnectionRequest,
        prior: Option<&PeerSession>,
        permits: ConnectionPermits<'_>,
    ) {
        let allocation = self.peer_allocation.lock();
        let now = Instant::now();
        let mut pending = self.pending_requests.lock();
        pending.retain(|_, request| request.expires_at > now);
        // Coalesce retries while queued, without disturbing an incumbent connection.
        if pending.contains_key(&request.remote_addr)
            || pending.len() >= pre_auth::MAX_PENDING_REQUESTS
        {
            return;
        }

        let retired = if self.by_addr.contains_key(&request.remote_addr) {
            // A concurrent accept could have taken this address while capacity was
            // reserved. Only remove the exact incarnation inspected before reservation.
            let (Some(session), Some(disconnect)) = (prior, permits.disconnect) else {
                return;
            };
            if !self.retire_session(
                &allocation,
                session,
                Retirement::Notify(disconnect, DisconnectReason::Remote),
            ) {
                return;
            }
            Some(session)
        } else {
            // A concurrent disconnect already published its event. No second one is owed.
            None
        };
        pending.insert(
            request.remote_addr,
            PendingRequestInfo {
                connect_time: request.connect_time,
                connection_number: request.connection_number,
                expires_at: now + pre_auth::REQUEST_TTL,
            },
        );
        permits
            .request
            .send(ServerEvent::ConnectionRequest(request));
        drop(pending);
        drop(allocation);
        if let Some(session) = retired {
            session.state.clear_ordered_reorder();
        }
    }
}

fn disconnect_packet(connection_number: u8, connect_time: i64, payload: &[u8]) -> NetWriter {
    let mut writer = NetWriter::with_capacity(payload.len() + 9);
    writer.put_u8(PacketProperty::Disconnect as u8 | (connection_number << 5));
    writer.put_i64(connect_time);
    writer.put_bytes(payload);
    writer
}

impl TransportHandle {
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

    pub(crate) fn lifecycle_senders(&self) -> Option<LifecycleEventSenders> {
        self.lifecycle_event_senders.read().clone()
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
        self.is_current_session(session) && session.state.control.inbound_seal.lock().activate(key)
    }

    /// Gives an in-process test proxy a cipher for inspecting and faulting real
    /// encrypted datagrams without changing the live session's replay window.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn test_inbound_cipher(&self, remote_addr: SocketAddr) -> Option<crate::TestPacketCipher> {
        let peer_id = *self.by_addr.get(&remote_addr)?;
        let peer = self.peers.get(&peer_id)?;
        let seal = peer.control.inbound_seal.lock();
        match &*seal {
            sealed_inbound::InboundSeal::Active { cipher, .. } => {
                Some(crate::TestPacketCipher(cipher.clone()))
            }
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
            let inbound_seal = if sealed {
                sealed_inbound::InboundSeal::AwaitingKey
            } else {
                sealed_inbound::InboundSeal::Plain
            };
            let state = Arc::new(PeerState::new(
                id,
                request.remote_addr,
                request.connection_number,
                request.connect_time,
                self.initial_mtu,
                inbound_seal,
                Arc::clone(&self.reliable_dispatch_wake),
            ));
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

    pub(crate) fn allocate_peer_id(&self) -> Result<PeerId> {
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

    pub(crate) fn remove_pending_request(&self, request: &ConnectionRequest) {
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
        let writer = disconnect_packet(request.connection_number, request.connect_time, payload);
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
        let writer = disconnect_packet(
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
    pub(crate) async fn reject_fragment_session(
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
        let writer = disconnect_packet(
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

    pub(crate) fn retire_peer_id(&self, peer: PeerId) {
        self.retired_peer_ids.lock().insert(peer);
    }
}
