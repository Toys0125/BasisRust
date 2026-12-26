//! Session retirement and replacement. Reserve lifecycle capacity before taking
//! the allocation lock, then revalidate the captured incarnation before removal.
use crate::{
    build_connect_accept, parse_connect_request, pre_auth, reserve_pre_auth_events,
    send_simple_property, try_reserve_lifecycle_event, ConnectRequestParse, ConnectionRequest,
    DisconnectReason, LifecycleEventSenders, PacketProperty, PeerSession, PendingRequestInfo,
    Result, ServerEvent, TransportHandle,
};
use basis_protocol::io::NetWriter;
use bytes::Bytes;
use parking_lot::MutexGuard;
use std::{net::SocketAddr, time::Instant};
use tokio::sync::mpsc;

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

    pub(crate) fn claim_and_retire(&self, session: &PeerSession) -> bool {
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

pub(crate) fn disconnect_packet(
    connection_number: u8,
    connect_time: i64,
    payload: &[u8],
) -> NetWriter {
    let mut writer = NetWriter::with_capacity(payload.len() + 9);
    writer.put_u8(PacketProperty::Disconnect as u8 | (connection_number << 5));
    writer.put_i64(connect_time);
    writer.put_bytes(payload);
    writer
}
