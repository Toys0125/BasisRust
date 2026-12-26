mod nat;
mod sessions;
#[cfg(test)]
mod tests;

use basis_protocol::{
    channels,
    io::{NetReader, NetWriter},
    messages::{BasisDeserialize, BasisP2PSignalMessage, BasisSerialize},
};
use basis_transport::{DeliveryMethod, PeerId, PeerSession, TransportHandle};
use dashmap::DashMap;
use nat::NatEndpoint;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};
use tracing::warn;

const MAX_SESSIONS_PER_PEER: usize = 4096;
const MAX_SESSION_TOKEN_LEN: usize = 64;
// A direct link without a LINK_LOST signal is treated as stale after 30 minutes.
// The lease is intentionally long for healthy sessions and is renewed only by
// establishing a new direct link. Expiry falls back to the existing relay path.
const OFFLOAD_LEASE: std::time::Duration = std::time::Duration::from_secs(30 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    initiator_endpoint: Option<NatEndpoint>,
    target_endpoint: Option<NatEndpoint>,
    initiator_link_up: bool,
    target_link_up: bool,
    introduction_window_started: Instant,
    introduction_sends_in_window: u8,
    offload_lease_deadline: Option<tokio::time::Instant>,
}

#[derive(Default)]
struct P2pSessionTable {
    sessions: HashMap<Arc<str>, P2pSession>,
    peer_sessions: HashMap<PeerId, HashSet<Arc<str>>>,
}

#[derive(Clone, Default)]
pub struct P2pBroker {
    table: Arc<Mutex<P2pSessionTable>>,
    // Voice and avatar relay consult this index without taking the session lock.
    offloaded_pairs: Arc<DashMap<u64, ()>>,
}

impl P2pBroker {
    pub fn is_offloaded(&self, a: PeerId, b: PeerId) -> bool {
        a != b && self.offloaded_pairs.contains_key(&pack_pair(a, b))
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
        let Ok(message) = BasisP2PSignalMessage::deserialize(&mut NetReader::new(rest)) else {
            warn!("[P2P] malformed signal from peer {sender}");
            return;
        };
        let mut out = Notifications::new(transport);
        match sub {
            channels::P2P_SUB_REQUEST if !direct_connect_allowed => {
                out.queue(
                    sender,
                    channels::P2P_SUB_CANCEL,
                    &message.session_token,
                    message.other_player_id,
                );
            }
            channels::P2P_SUB_REQUEST => {
                self.handle_request(sender, message, is_authenticated, &mut out)
            }
            channels::P2P_SUB_ACCEPT => self.table.lock().accept(sender, message, &mut out),
            channels::P2P_SUB_DECLINE | channels::P2P_SUB_CANCEL => {
                self.forward_and_drop(sender, message, sub, &mut out);
            }
            channels::P2P_SUB_LINK_LOST => {
                self.table
                    .lock()
                    .link_lost(sender, &message, &self.offloaded_pairs, &mut out);
            }
            channels::P2P_SUB_LINK_UP => {
                self.table
                    .lock()
                    .link_up(sender, &message, &self.offloaded_pairs, &mut out);
            }
            _ => warn!("[P2P] unknown sub-type {sub} from peer {sender}"),
        }
        out.send().await;
    }

    fn handle_request(
        &self,
        sender: PeerId,
        message: BasisP2PSignalMessage,
        is_authenticated: impl Fn(PeerId) -> bool,
        out: &mut Notifications<'_>,
    ) {
        let token = message.session_token.as_str();
        let target = message.other_player_id;
        if token.is_empty() || token.len() > MAX_SESSION_TOKEN_LEN || target == sender {
            return;
        }
        if !is_authenticated(target) {
            out.queue(sender, channels::P2P_SUB_CANCEL, token, target);
            return;
        }
        let mut table = self.table.lock();
        // Revalidate both participants under the same lock as disconnect cleanup.
        if !table.claim(token, P2pSession::new(sender, target), is_authenticated) {
            out.queue(sender, channels::P2P_SUB_CANCEL, token, target);
            return;
        }
        out.queue_with_key(
            target,
            channels::P2P_SUB_REQUEST,
            token,
            sender,
            message.ephemeral_public_key,
        );
        out.queue(sender, channels::P2P_SUB_SERVER_ARMED, token, target);
    }

    fn forward_and_drop(
        &self,
        sender: PeerId,
        message: BasisP2PSignalMessage,
        sub: u8,
        out: &mut Notifications<'_>,
    ) {
        let mut table = self.table.lock();
        let token = message.session_token.as_str();
        let target = message.other_player_id;
        if table
            .remove_authorized(token, sender, target, &self.offloaded_pairs)
            .is_some()
        {
            out.queue(target, sub, token, sender);
        }
    }

    pub async fn remove_peer(&self, transport: &TransportHandle, peer: PeerId) {
        let mut out = Notifications::new(transport);
        self.table
            .lock()
            .remove_peer(peer, &self.offloaded_pairs, &mut out);
        out.send().await;
    }

    /// Only the periodic core worker scans for stale peers and expired leases.
    /// An untrusted NAT request always performs a single token lookup.
    pub(crate) async fn maintain_lifecycle(
        &self,
        transport: &TransportHandle,
        now: tokio::time::Instant,
    ) {
        let mut out = Notifications::new(transport);
        self.table
            .lock()
            .maintain(now, &self.offloaded_pairs, &mut out);
        out.send().await;
    }
}

/// Snapshot the connection incarnation during the transition. Serialization and
/// reliable sends run after unlocking, even when a peer has many active tokens.
struct Notifications<'a> {
    transport: &'a TransportHandle,
    pending: Vec<(PeerSession, u8, BasisP2PSignalMessage)>,
}

impl<'a> Notifications<'a> {
    fn new(transport: &'a TransportHandle) -> Self {
        Self {
            transport,
            pending: Vec::new(),
        }
    }

    fn queue(&mut self, to: PeerId, sub: u8, token: &str, other: PeerId) {
        self.queue_with_key(to, sub, token, other, None);
    }

    fn queue_with_key(
        &mut self,
        to: PeerId,
        sub: u8,
        token: &str,
        other_player_id: PeerId,
        ephemeral_public_key: Option<[u8; 32]>,
    ) {
        if let Some(recipient) = self.transport.peer_session(to) {
            self.pending.push((
                recipient,
                sub,
                BasisP2PSignalMessage {
                    other_player_id,
                    session_token: token.to_owned(),
                    ephemeral_public_key,
                },
            ));
        }
    }

    async fn send(self) {
        for (recipient, sub, message) in self.pending {
            let mut writer = NetWriter::new();
            writer.put_u8(sub);
            if let Err(err) = message.serialize(&mut writer) {
                warn!("failed to serialize P2P signal: {err}");
                continue;
            }
            let _ = self
                .transport
                .send_session(
                    &recipient,
                    channels::P2P,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                )
                .await;
        }
    }
}

pub fn pack_pair(a: PeerId, b: PeerId) -> u64 {
    let lo = a.min(b) as u64;
    let hi = a.max(b) as u64;
    (lo << 32) | hi
}
