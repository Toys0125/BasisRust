//! Synchronous session transitions. The broker holds the table lock until all
//! indexes, pair markers and notification recipients reflect the same change.

use super::{
    pack_pair, Notifications, P2pSession, P2pSessionTable, SessionState, MAX_SESSIONS_PER_PEER,
    OFFLOAD_LEASE,
};
use basis_protocol::{channels, messages::BasisP2PSignalMessage};
use basis_transport::PeerId;
use dashmap::DashMap;
use std::{collections::HashSet, sync::Arc, time::Instant};
use tracing::info;

impl P2pSession {
    pub(super) fn new(initiator_peer_id: PeerId, target_peer_id: PeerId) -> Self {
        Self {
            initiator_peer_id,
            target_peer_id,
            state: SessionState::Awaiting,
            initiator_endpoint: None,
            target_endpoint: None,
            initiator_link_up: false,
            target_link_up: false,
            introduction_window_started: Instant::now(),
            introduction_sends_in_window: 0,
            offload_lease_deadline: None,
        }
    }

    fn pair(&self) -> u64 {
        pack_pair(self.initiator_peer_id, self.target_peer_id)
    }

    fn authorizes(&self, sender: PeerId, other: PeerId) -> bool {
        (sender == self.initiator_peer_id && other == self.target_peer_id)
            || (sender == self.target_peer_id && other == self.initiator_peer_id)
    }

    fn linked(&self) -> bool {
        self.initiator_link_up && self.target_link_up
    }

    fn reset_link(&mut self) {
        self.initiator_endpoint = None;
        self.target_endpoint = None;
        self.initiator_link_up = false;
        self.target_link_up = false;
        self.offload_lease_deadline = None;
        // Pending requests still need the target's ACCEPT before punching.
        if self.state != SessionState::Awaiting {
            self.state = SessionState::ReadyForPunch;
        }
    }
}

impl P2pSessionTable {
    pub(super) fn claim(
        &mut self,
        token: &str,
        session: P2pSession,
        is_authenticated: impl Fn(PeerId) -> bool,
    ) -> bool {
        let peers = [session.initiator_peer_id, session.target_peer_id];
        if self.sessions.contains_key(token)
            || peers.iter().any(|peer| {
                !is_authenticated(*peer)
                    || self
                        .peer_sessions
                        .get(peer)
                        .is_some_and(|tokens| tokens.len() >= MAX_SESSIONS_PER_PEER)
            })
        {
            return false;
        }
        let token: Arc<str> = token.into();
        for peer in peers {
            self.peer_sessions
                .entry(peer)
                .or_default()
                .insert(token.clone());
        }
        self.sessions.insert(token, session);
        true
    }

    pub(super) fn accept(
        &mut self,
        sender: PeerId,
        message: BasisP2PSignalMessage,
        out: &mut Notifications<'_>,
    ) {
        let Some(session) = self.sessions.get_mut(message.session_token.as_str()) else {
            return;
        };
        if session.target_peer_id != sender || session.initiator_peer_id != message.other_player_id
        {
            return;
        }
        // A retransmitted ACCEPT must not rewind an already punched session.
        if session.state == SessionState::Awaiting {
            session.state = SessionState::ReadyForPunch;
        }
        out.queue_with_key(
            session.initiator_peer_id,
            channels::P2P_SUB_ACCEPT,
            &message.session_token,
            sender,
            message.ephemeral_public_key,
        );
    }

    pub(super) fn link_up(
        &mut self,
        sender: PeerId,
        message: &BasisP2PSignalMessage,
        offloaded_pairs: &DashMap<u64, ()>,
        out: &mut Notifications<'_>,
    ) {
        let Some(session) = self.sessions.get_mut(message.session_token.as_str()) else {
            return;
        };
        if !session.authorizes(sender, message.other_player_id)
            || session.state == SessionState::Awaiting
        {
            return;
        }
        if sender == session.initiator_peer_id {
            session.initiator_link_up = true;
        } else {
            session.target_link_up = true;
        }
        if !session.linked() {
            return;
        }
        session
            .offload_lease_deadline
            .get_or_insert_with(|| tokio::time::Instant::now() + OFFLOAD_LEASE);
        if offloaded_pairs.insert(session.pair(), ()).is_none() {
            let a = session.initiator_peer_id;
            let b = session.target_peer_id;
            info!("[P2P] offloaded pair ({a},{b}) for 30 minute lease");
            out.queue(a, channels::P2P_SUB_OFFLOADED, &message.session_token, b);
            out.queue(b, channels::P2P_SUB_OFFLOADED, &message.session_token, a);
        }
    }

    pub(super) fn link_lost(
        &mut self,
        sender: PeerId,
        message: &BasisP2PSignalMessage,
        offloaded_pairs: &DashMap<u64, ()>,
        out: &mut Notifications<'_>,
    ) {
        let Some(session) = self.sessions.get(message.session_token.as_str()) else {
            return;
        };
        if !session.authorizes(sender, message.other_player_id) {
            return;
        }
        // LINK_LOST describes the shared direct link. Reset all of this pair's
        // tokens so the next maintenance sweep cannot restore an older link.
        let pair = session.pair();
        for token in self.peer_sessions.get(&sender).into_iter().flatten() {
            if let Some(session) = self.sessions.get_mut(token).filter(|s| s.pair() == pair) {
                session.reset_link();
            }
        }
        offloaded_pairs.remove(&pair);
        out.queue(
            message.other_player_id,
            channels::P2P_SUB_LINK_LOST,
            &message.session_token,
            sender,
        );
    }

    fn remove(&mut self, token: &str) -> Option<P2pSession> {
        let session = self.sessions.remove(token)?;
        for peer in [session.initiator_peer_id, session.target_peer_id] {
            if let Some(tokens) = self.peer_sessions.get_mut(&peer) {
                tokens.remove(token);
                if tokens.is_empty() {
                    self.peer_sessions.remove(&peer);
                }
            }
        }
        Some(session)
    }

    pub(super) fn remove_authorized(
        &mut self,
        token: &str,
        sender: PeerId,
        other: PeerId,
        offloaded_pairs: &DashMap<u64, ()>,
    ) -> Option<P2pSession> {
        if !self.sessions.get(token)?.authorizes(sender, other) {
            return None;
        }
        let removed = self.remove(token)?;
        // CANCEL and DECLINE remove one token. Another linked token for this
        // pair still owns its lease, even between maintenance ticks.
        if removed.linked() && !self.has_linked_pair(sender, other) {
            offloaded_pairs.remove(&removed.pair());
        }
        Some(removed)
    }

    fn has_linked_pair(&self, peer: PeerId, other: PeerId) -> bool {
        self.peer_sessions
            .get(&peer)
            .into_iter()
            .flatten()
            .filter_map(|token| self.sessions.get(token))
            .any(|session| session.authorizes(peer, other) && session.linked())
    }

    pub(super) fn remove_peer(
        &mut self,
        peer: PeerId,
        offloaded_pairs: &DashMap<u64, ()>,
        out: &mut Notifications<'_>,
    ) {
        let Some(tokens) = self.peer_sessions.remove(&peer) else {
            return;
        };
        for token in tokens {
            let Some(session) = self.remove(&token) else {
                continue;
            };
            offloaded_pairs.remove(&session.pair());
            let other = if session.initiator_peer_id == peer {
                session.target_peer_id
            } else {
                session.initiator_peer_id
            };
            out.queue(other, channels::P2P_SUB_CANCEL, &token, peer);
        }
    }

    pub(super) fn maintain(
        &mut self,
        now: tokio::time::Instant,
        offloaded_pairs: &DashMap<u64, ()>,
        out: &mut Notifications<'_>,
    ) {
        let mut retired = Vec::new();
        let mut active_offloads = HashSet::new();
        for (token, session) in &self.sessions {
            let a = session.initiator_peer_id;
            let b = session.target_peer_id;
            let a_connected = out.transport.peer_addr(a).is_some();
            let b_connected = out.transport.peer_addr(b).is_some();
            if !a_connected || !b_connected {
                if a_connected {
                    out.queue(a, channels::P2P_SUB_CANCEL, token, b);
                } else if b_connected {
                    out.queue(b, channels::P2P_SUB_CANCEL, token, a);
                }
            } else if session.linked()
                && session
                    .offload_lease_deadline
                    .is_some_and(|deadline| deadline <= now)
            {
                out.queue(a, channels::P2P_SUB_LINK_LOST, token, b);
                out.queue(b, channels::P2P_SUB_LINK_LOST, token, a);
                info!("[P2P] offload lease expired for pair ({a},{b})");
            } else {
                if session.linked() {
                    active_offloads.insert(session.pair());
                }
                continue;
            }
            retired.push(token.clone());
        }
        for token in retired {
            self.remove(&token);
        }
        // Repair orphaned markers without momentarily dropping a pair that
        // still has another linked token with an unexpired lease.
        offloaded_pairs.retain(|pair, _| active_offloads.remove(pair));
        // Only missing markers need an additional write to the relay index.
        for pair in active_offloads {
            offloaded_pairs.insert(pair, ());
        }
    }
}
