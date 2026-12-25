use basis_protocol::{
    channels,
    io::{NetReader, NetWriter},
    messages::{BasisDeserialize, BasisP2PSignalMessage, BasisSerialize},
};
use basis_transport::{DeliveryMethod, PeerId, TransportHandle};
use dashmap::{mapref::entry::Entry, DashMap};
use parking_lot::Mutex;
use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::Instant};
use tracing::{info, warn};

const MAX_SESSIONS_PER_PEER: usize = 4096;
const MAX_SESSION_TOKEN_LEN: usize = 64;
const INTRODUCTION_BURST: u8 = 4;
const INTRODUCTION_WINDOW: std::time::Duration = std::time::Duration::from_millis(250);
// A direct link without a LINK_LOST signal is treated as stale after 30 minutes.
// The lease is intentionally long for healthy sessions and is renewed only by
// establishing a new direct link; expiry falls back to the existing relay path.
const OFFLOAD_LEASE: std::time::Duration = std::time::Duration::from_secs(30 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SessionState {
    Awaiting,
    ReadyForPunch,
    Punched,
}

#[derive(Debug, Clone)]
struct P2pSession {
    initiator_peer_id: PeerId,
    target_peer_id: PeerId,
    state: SessionState,
    endpoint_a_internal: Option<SocketAddr>,
    endpoint_a_external: Option<SocketAddr>,
    endpoint_b_internal: Option<SocketAddr>,
    endpoint_b_external: Option<SocketAddr>,
    initiator_link_up: bool,
    target_link_up: bool,
    introduction_window_started: Instant,
    introduction_sends_in_window: u8,
    offload_lease_deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Default)]
pub struct P2pBroker {
    // Serializes multi-map lifecycle transitions. Never held across an await.
    lifecycle: Arc<Mutex<()>>,
    sessions: Arc<DashMap<String, P2pSession>>,
    peer_sessions: Arc<DashMap<PeerId, HashSet<String>>>,
    offloaded_pairs: Arc<DashMap<u64, ()>>,
}

impl P2pBroker {
    pub fn is_offloaded(&self, a: PeerId, b: PeerId) -> bool {
        if a == b {
            return false;
        }
        self.offloaded_pairs.contains_key(&pack_pair(a, b))
    }

    pub fn offloaded_pairs(&self) -> Arc<DashMap<u64, ()>> {
        self.offloaded_pairs.clone()
    }

    pub async fn handle_signal<F>(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        payload: &[u8],
        direct_connect_allowed: bool,
        is_authenticated: F,
    ) where
        F: Fn(PeerId) -> bool,
    {
        let Some((&sub, rest)) = payload.split_first() else {
            return;
        };
        let mut reader = NetReader::new(rest);
        let Ok(message) = BasisP2PSignalMessage::deserialize(&mut reader) else {
            warn!("[P2P] malformed signal from peer {sender}");
            return;
        };
        match sub {
            channels::P2P_SUB_REQUEST => {
                if !direct_connect_allowed {
                    self.send_sub(
                        transport,
                        sender,
                        channels::P2P_SUB_CANCEL,
                        &message.session_token,
                        message.other_player_id,
                    )
                    .await;
                    return;
                }
                self.handle_request(transport, sender, message, is_authenticated)
                    .await;
            }
            channels::P2P_SUB_ACCEPT => self.handle_accept(transport, sender, message).await,
            channels::P2P_SUB_DECLINE => {
                self.forward_and_drop(transport, sender, message, channels::P2P_SUB_DECLINE, true)
                    .await;
            }
            channels::P2P_SUB_CANCEL => {
                self.forward_and_drop(transport, sender, message, channels::P2P_SUB_CANCEL, true)
                    .await;
            }
            channels::P2P_SUB_LINK_LOST => {
                self.handle_link_lost(transport, sender, message).await;
            }
            channels::P2P_SUB_LINK_UP => self.handle_link_up(transport, sender, message).await,
            _ => warn!("[P2P] unknown sub-type {sub} from peer {sender}"),
        }
    }

    pub async fn handle_nat_introduction_request(
        &self,
        transport: &TransportHandle,
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        token: String,
    ) {
        if token.is_empty() {
            return;
        }
        let Some(mut session) = self.sessions.get_mut(&token) else {
            warn!("[P2P] NAT request with unknown token {}", preview(&token));
            return;
        };
        if session.state < SessionState::ReadyForPunch {
            warn!("[P2P] NAT request before session ready {}", preview(&token));
            return;
        }
        let is_initiator_endpoint = transport
            .peer_addr(session.initiator_peer_id)
            .is_some_and(|addr| same_endpoint(addr, remote_addr));
        let is_target_endpoint = transport
            .peer_addr(session.target_peer_id)
            .is_some_and(|addr| same_endpoint(addr, remote_addr));
        if !is_initiator_endpoint && !is_target_endpoint {
            warn!(
                "[P2P] NAT request endpoint does not match a session participant {}",
                preview(&token)
            );
            return;
        }
        // The Unity client retries introductions on a timer. Identify participants by
        // their observed UDP endpoint so a retry cannot fill the other participant's slot.
        if session.endpoint_a_external == Some(remote_addr) {
            session.endpoint_a_internal = Some(local_addr);
        } else if session.endpoint_b_external == Some(remote_addr) {
            session.endpoint_b_internal = Some(local_addr);
        } else if session.endpoint_a_external.is_none() {
            session.endpoint_a_internal = Some(local_addr);
            session.endpoint_a_external = Some(remote_addr);
        } else if session.endpoint_b_external.is_none() {
            session.endpoint_b_internal = Some(local_addr);
            session.endpoint_b_external = Some(remote_addr);
        } else {
            // Both participants are known. A third endpoint must not replace either.
            return;
        }
        let Some(a_internal) = session.endpoint_a_internal else {
            return;
        };
        let Some(a_external) = session.endpoint_a_external else {
            return;
        };
        let Some(b_internal) = session.endpoint_b_internal else {
            return;
        };
        let Some(b_external) = session.endpoint_b_external else {
            return;
        };
        let now = Instant::now();
        if now.duration_since(session.introduction_window_started) >= INTRODUCTION_WINDOW {
            session.introduction_window_started = now;
            session.introduction_sends_in_window = 0;
        }
        if session.introduction_sends_in_window >= INTRODUCTION_BURST {
            return;
        }
        session.introduction_sends_in_window += 1;
        session.state = SessionState::Punched;
        drop(session);

        let prediction_count = prediction_count(a_external, b_external);
        let same_nat = prediction_count == 0;
        let same_host = same_nat && a_internal.ip() == b_internal.ip();
        let (a_internal, b_internal) = if same_host {
            (
                SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), a_internal.port()),
                SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), b_internal.port()),
            )
        } else {
            (a_internal, b_internal)
        };
        // Introductions are unacknowledged UDP: retries need the full prediction window
        // too, because either peer may have missed the previous response.
        if let Err(err) = transport
            .send_nat_introduce(
                a_internal,
                a_external,
                prediction_count,
                b_internal,
                b_external,
                prediction_count,
                &token,
            )
            .await
        {
            warn!(
                "[P2P] failed NAT introduce for {}: {err:#}",
                preview(&token)
            );
        }
    }

    pub async fn remove_peer(&self, transport: &TransportHandle, peer: PeerId) {
        let notifications = {
            let _lifecycle = self.lifecycle.lock();
            let Some((_, tokens)) = self.peer_sessions.remove(&peer) else {
                return;
            };
            let mut notifications = Vec::with_capacity(tokens.len());
            for token in tokens {
                let Some((_, session)) = self.sessions.remove(&token) else {
                    continue;
                };
                let other = if session.initiator_peer_id == peer {
                    session.target_peer_id
                } else {
                    session.initiator_peer_id
                };
                self.untrack_session(&session, &token);
                notifications.push((other, token));
            }
            notifications
        };
        for (other, token) in notifications {
            self.send_sub(transport, other, channels::P2P_SUB_CANCEL, &token, peer)
                .await;
        }
    }

    /// Periodic lifecycle maintenance for stale peers and expired direct-link leases.
    /// This scan is shared by the core worker, never triggered by untrusted NAT tokens.
    pub(crate) async fn maintain_lifecycle(
        &self,
        transport: &TransportHandle,
        now: tokio::time::Instant,
    ) {
        let notifications = {
            let _lifecycle = self.lifecycle.lock();
            let candidates: Vec<_> = self
                .sessions
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect();
            let mut notifications = Vec::new();
            let mut active_offloads = HashSet::new();

            for (token, session) in candidates {
                let initiator_connected = transport.peer_addr(session.initiator_peer_id).is_some();
                let target_connected = transport.peer_addr(session.target_peer_id).is_some();
                if !initiator_connected || !target_connected {
                    if self.sessions.remove(&token).is_some() {
                        self.untrack_session(&session, &token);
                        if initiator_connected {
                            notifications.push((
                                session.initiator_peer_id,
                                channels::P2P_SUB_CANCEL,
                                token,
                                session.target_peer_id,
                            ));
                        } else if target_connected {
                            notifications.push((
                                session.target_peer_id,
                                channels::P2P_SUB_CANCEL,
                                token,
                                session.initiator_peer_id,
                            ));
                        }
                    }
                    continue;
                }

                let lease_expired = session
                    .offload_lease_deadline
                    .is_some_and(|deadline| deadline <= now)
                    && session.initiator_link_up
                    && session.target_link_up;
                if !lease_expired {
                    if session.initiator_link_up && session.target_link_up {
                        active_offloads
                            .insert(pack_pair(session.initiator_peer_id, session.target_peer_id));
                    }
                    continue;
                }
                if let Some((_, removed)) = self.sessions.remove(&token) {
                    self.untrack_session(&removed, &token);
                    notifications.push((
                        session.initiator_peer_id,
                        channels::P2P_SUB_LINK_LOST,
                        token.clone(),
                        session.target_peer_id,
                    ));
                    notifications.push((
                        session.target_peer_id,
                        channels::P2P_SUB_LINK_LOST,
                        token,
                        session.initiator_peer_id,
                    ));
                    info!(
                        "[P2P] offload lease expired for pair ({},{})",
                        session.initiator_peer_id, session.target_peer_id
                    );
                }
            }

            // Repair orphaned pair markers while preserving any pair with another live,
            // linked session. This sweep is bounded by the shared maintenance cadence.
            self.offloaded_pairs
                .retain(|pair, _| active_offloads.contains(pair));
            // Removing an expired token also untracks its pair marker. Another
            // linked token for the same pair may still own an unexpired lease.
            for pair in active_offloads {
                self.offloaded_pairs.insert(pair, ());
            }
            notifications
        };
        for (to, sub, token, other) in notifications {
            self.send_sub(transport, to, sub, &token, other).await;
        }
    }

    async fn handle_link_up(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        message: BasisP2PSignalMessage,
    ) {
        let token = message.session_token.clone();
        let transition = {
            let _lifecycle = self.lifecycle.lock();
            let Some(mut session) = self.sessions.get_mut(&token) else {
                return;
            };
            if sender == session.initiator_peer_id {
                session.initiator_link_up = true;
            } else if sender == session.target_peer_id {
                session.target_link_up = true;
            } else {
                return;
            }
            if session.initiator_link_up && session.target_link_up {
                let initiator = session.initiator_peer_id;
                let target = session.target_peer_id;
                let newly_offloaded = self
                    .offloaded_pairs
                    .insert(pack_pair(initiator, target), ())
                    .is_none();
                session
                    .offload_lease_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + OFFLOAD_LEASE);
                Some((initiator, target, newly_offloaded))
            } else {
                None
            }
        };
        if let Some((initiator, target, newly_offloaded)) = transition {
            if newly_offloaded {
                info!("[P2P] offloaded pair ({initiator},{target}) for 30 minute lease");
                self.send_sub(
                    transport,
                    initiator,
                    channels::P2P_SUB_OFFLOADED,
                    &token,
                    target,
                )
                .await;
                self.send_sub(
                    transport,
                    target,
                    channels::P2P_SUB_OFFLOADED,
                    &token,
                    initiator,
                )
                .await;
            }
        }
    }

    async fn handle_request<F>(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        message: BasisP2PSignalMessage,
        is_authenticated: F,
    ) where
        F: Fn(PeerId) -> bool,
    {
        if message.session_token.is_empty()
            || message.session_token.len() > MAX_SESSION_TOKEN_LEN
            || message.other_player_id == sender
        {
            return;
        }
        if !is_authenticated(message.other_player_id) {
            self.send_sub(
                transport,
                sender,
                channels::P2P_SUB_CANCEL,
                &message.session_token,
                message.other_player_id,
            )
            .await;
            return;
        }
        let session = P2pSession {
            initiator_peer_id: sender,
            target_peer_id: message.other_player_id,
            state: SessionState::Awaiting,
            endpoint_a_internal: None,
            endpoint_a_external: None,
            endpoint_b_internal: None,
            endpoint_b_external: None,
            initiator_link_up: false,
            target_link_up: false,
            introduction_window_started: Instant::now(),
            introduction_sends_in_window: 0,
            offload_lease_deadline: None,
        };
        if !self.claim_session(&message.session_token, session, &is_authenticated) {
            // Tokens identify one live pair. Claim atomically so simultaneous
            // colliding requests cannot replace its owner or bookkeeping.
            self.send_sub(
                transport,
                sender,
                channels::P2P_SUB_CANCEL,
                &message.session_token,
                message.other_player_id,
            )
            .await;
            return;
        }
        self.send_sub_with_key(
            transport,
            message.other_player_id,
            channels::P2P_SUB_REQUEST,
            &message.session_token,
            sender,
            message.ephemeral_public_key.as_ref(),
        )
        .await;
        self.send_sub(
            transport,
            sender,
            channels::P2P_SUB_SERVER_ARMED,
            &message.session_token,
            message.other_player_id,
        )
        .await;
    }

    async fn handle_accept(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        message: BasisP2PSignalMessage,
    ) {
        let Some(mut session) = self.sessions.get_mut(&message.session_token) else {
            return;
        };
        if session.target_peer_id != sender || session.initiator_peer_id != message.other_player_id
        {
            return;
        }
        session.state = SessionState::ReadyForPunch;
        let initiator = session.initiator_peer_id;
        drop(session);
        self.send_sub_with_key(
            transport,
            initiator,
            channels::P2P_SUB_ACCEPT,
            &message.session_token,
            sender,
            message.ephemeral_public_key.as_ref(),
        )
        .await;
    }

    async fn handle_link_lost(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        message: BasisP2PSignalMessage,
    ) {
        {
            let _lifecycle = self.lifecycle.lock();
            let pair = {
                let Some(session) = self.sessions.get(&message.session_token) else {
                    return;
                };
                if !session.authorizes(sender, message.other_player_id) {
                    return;
                }
                pack_pair(session.initiator_peer_id, session.target_peer_id)
            };
            // LINK_LOST describes the shared direct peer link. Clear every token
            // for this pair so housekeeping cannot resurrect an older link claim.
            // Use the participant index, bounded by MAX_SESSIONS_PER_PEER.
            let mut tokens = self
                .peer_sessions
                .get(&sender)
                .map(|tokens| tokens.value().clone())
                .unwrap_or_default();
            tokens.insert(message.session_token.clone());
            for token in tokens {
                let Some(mut session) = self.sessions.get_mut(&token) else {
                    continue;
                };
                if pack_pair(session.initiator_peer_id, session.target_peer_id) != pair {
                    continue;
                }
                session.endpoint_a_internal = None;
                session.endpoint_a_external = None;
                session.endpoint_b_internal = None;
                session.endpoint_b_external = None;
                session.initiator_link_up = false;
                session.target_link_up = false;
                // A pending token must still receive ACCEPT before punching.
                if session.state != SessionState::Awaiting {
                    session.state = SessionState::ReadyForPunch;
                }
                session.offload_lease_deadline = None;
            }
            self.offloaded_pairs.remove(&pair);
        }
        self.send_sub(
            transport,
            message.other_player_id,
            channels::P2P_SUB_LINK_LOST,
            &message.session_token,
            sender,
        )
        .await;
    }

    async fn forward_and_drop(
        &self,
        transport: &TransportHandle,
        sender: PeerId,
        message: BasisP2PSignalMessage,
        sub: u8,
        drop_session: bool,
    ) {
        let target = if drop_session {
            let Some(session) = self.remove_session_if_authorized(
                &message.session_token,
                sender,
                message.other_player_id,
            ) else {
                return;
            };
            if sender == session.initiator_peer_id {
                session.target_peer_id
            } else {
                session.initiator_peer_id
            }
        } else {
            let Some(session) = self.sessions.get(&message.session_token) else {
                return;
            };
            if !session.authorizes(sender, message.other_player_id) {
                return;
            }
            message.other_player_id
        };
        self.send_sub(transport, target, sub, &message.session_token, sender)
            .await;
    }

    /// Atomically admit a live pair and publish both peer-index entries.
    fn claim_session<F>(&self, token: &str, session: P2pSession, is_authenticated: F) -> bool
    where
        F: Fn(PeerId) -> bool,
    {
        let _lifecycle = self.lifecycle.lock();
        let initiator = session.initiator_peer_id;
        let target = session.target_peer_id;
        if !is_authenticated(initiator)
            || !is_authenticated(target)
            || self
                .peer_sessions
                .get(&initiator)
                .is_some_and(|tokens| tokens.len() >= MAX_SESSIONS_PER_PEER)
            || self
                .peer_sessions
                .get(&target)
                .is_some_and(|tokens| tokens.len() >= MAX_SESSIONS_PER_PEER)
        {
            return false;
        }
        match self.sessions.entry(token.to_string()) {
            Entry::Occupied(_) => false,
            Entry::Vacant(entry) => {
                entry.insert(session);
                self.track_peer_session(initiator, token);
                self.track_peer_session(target, token);
                true
            }
        }
    }

    fn remove_session_if_authorized(
        &self,
        token: &str,
        sender: PeerId,
        other: PeerId,
    ) -> Option<P2pSession> {
        let _lifecycle = self.lifecycle.lock();
        let session = self
            .sessions
            .remove_if(token, |_, session| session.authorizes(sender, other))?
            .1;
        self.untrack_session(&session, token);
        Some(session)
    }

    fn untrack_session(&self, session: &P2pSession, token: &str) {
        self.untrack_peer_session(session.initiator_peer_id, token);
        self.untrack_peer_session(session.target_peer_id, token);
        self.offloaded_pairs.remove(&pack_pair(
            session.initiator_peer_id,
            session.target_peer_id,
        ));
    }

    fn track_peer_session(&self, peer: PeerId, token: &str) {
        self.peer_sessions
            .entry(peer)
            .or_default()
            .insert(token.to_string());
    }

    fn untrack_peer_session(&self, peer: PeerId, token: &str) {
        if let Some(mut sessions) = self.peer_sessions.get_mut(&peer) {
            sessions.remove(token);
        }
        self.peer_sessions
            .remove_if(&peer, |_, sessions| sessions.is_empty());
    }

    async fn send_sub(
        &self,
        transport: &TransportHandle,
        to: PeerId,
        sub: u8,
        token: &str,
        other_player_id: PeerId,
    ) {
        self.send_sub_with_key(transport, to, sub, token, other_player_id, None)
            .await;
    }

    async fn send_sub_with_key(
        &self,
        transport: &TransportHandle,
        to: PeerId,
        sub: u8,
        token: &str,
        other_player_id: PeerId,
        ephemeral_public_key: Option<&[u8; 32]>,
    ) {
        let mut writer = NetWriter::new();
        writer.put_u8(sub);
        if let Err(err) = (BasisP2PSignalMessage {
            other_player_id,
            session_token: token.to_string(),
            ephemeral_public_key: ephemeral_public_key.copied(),
        })
        .serialize(&mut writer)
        {
            tracing::warn!("failed to serialize P2P signal: {err}");
            return;
        }
        let _ = transport
            .send(
                to,
                channels::P2P,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await;
    }
}

impl P2pSession {
    fn authorizes(&self, sender: PeerId, other: PeerId) -> bool {
        (sender == self.initiator_peer_id && other == self.target_peer_id)
            || (sender == self.target_peer_id && other == self.initiator_peer_id)
    }
}

pub fn pack_pair(a: PeerId, b: PeerId) -> u64 {
    let lo = a.min(b) as u64;
    let hi = a.max(b) as u64;
    (lo << 32) | hi
}

fn preview(token: &str) -> &str {
    token.get(..8).unwrap_or(token)
}

fn same_endpoint(a: SocketAddr, b: SocketAddr) -> bool {
    fn normalized(addr: SocketAddr) -> (std::net::IpAddr, u16) {
        match addr {
            SocketAddr::V6(v6) => v6
                .ip()
                .to_ipv4_mapped()
                .map(|ip| (ip.into(), v6.port()))
                .unwrap_or(((*v6.ip()).into(), v6.port())),
            SocketAddr::V4(v4) => ((*v4.ip()).into(), v4.port()),
        }
    }
    normalized(a) == normalized(b)
}

fn prediction_count(a_external: SocketAddr, b_external: SocketAddr) -> u8 {
    if a_external.ip() == b_external.ip() {
        0
    } else {
        32
    }
}

#[cfg(test)]
mod tests;
