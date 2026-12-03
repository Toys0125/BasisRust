//! Connection-bound v58/v59 content-key exchange and server grant custody.
use super::*;
use basis_protocol::content_keys as wire;
use chacha20poly1305::{
    aead::{Aead, Payload},
    ChaCha20Poly1305, KeyInit, Nonce,
};
use wire::{ClientMessage, ContentId, ServerMessage};
use x25519_dalek::StaticSecret;

const MAX_HOLDINGS_PER_PEER: usize = 8192;
const MAX_CONTENTS: usize = wire::MAX_LIVE_REQUESTS;
const MAX_SERVER_GRANT_BYTES: usize = 64 * 1024 * 1024;
const MAX_RECENT: usize = 64;
const TIMEOUT: Duration = Duration::from_millis(wire::REQUEST_TIMEOUT_MS);
type OwnerKey = (PeerId, ContentId);
type AskKey = (PeerId, u32);

struct Owner {
    // Departed origins remain resolvable only while a holder still exists.
    session: Option<PeerSession>,
    commit: ContentId,
}
#[derive(Default)]
struct Content {
    holders: HashMap<PeerId, PeerSession>,
    server_grant: Option<Vec<u8>>,
}
struct Ask {
    requester: Option<PeerSession>, // None = internal server custody request
    origin: OwnerKey,
    public: wire::PublicKey,
    commit: Option<ContentId>,
    holder: Option<PeerSession>,
    tried: Vec<PeerId>,
    started: Instant,
    response: Option<ServerMessage>,
}
struct Recent {
    requester: PeerSession,
    holder: PeerSession,
    commit: ContentId,
}

pub(crate) struct Ledger {
    secret: StaticSecret,
    public: wire::PublicKey,
    owners: HashMap<OwnerKey, Owner>,
    contents: HashMap<ContentId, Content>,
    owned: HashMap<PeerId, usize>,
    holdings: HashMap<PeerId, usize>,
    pending: HashMap<PeerId, usize>,
    queued: HashMap<OwnerKey, usize>,
    inflight: HashMap<PeerId, usize>,
    asks: HashMap<AskKey, Ask>,
    recent: HashMap<PeerId, VecDeque<Recent>>,
    next_server_request: u32,
    server_grant_bytes: usize,
    deriving: HashSet<ContentId>,
    derivation_queue: VecDeque<(ContentId, String, String)>,
}
impl Default for Ledger {
    fn default() -> Self {
        let secret = StaticSecret::random_from_rng(rand::rngs::OsRng);
        let public = PublicKey::from(&secret).to_bytes();
        Self {
            secret,
            public,
            owners: HashMap::new(),
            contents: HashMap::new(),
            owned: HashMap::new(),
            holdings: HashMap::new(),
            pending: HashMap::new(),
            queued: HashMap::new(),
            inflight: HashMap::new(),
            asks: HashMap::new(),
            recent: HashMap::new(),
            next_server_request: 0,
            server_grant_bytes: 0,
            deriving: HashSet::new(),
            derivation_queue: VecDeque::new(),
        }
    }
}

fn decrement<K: std::hash::Hash + Eq + Copy>(counts: &mut HashMap<K, usize>, key: K) {
    if let Some(count) = counts.get_mut(&key) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            counts.remove(&key);
        }
    }
}

fn connection(state: &ServerState, id: PeerId) -> Option<PeerSession> {
    state
        .authenticated_peers
        .get(&id)
        .and_then(|p| p.session.clone())
        .filter(|session| state.transport.is_current_session(session))
}

fn available(state: &ServerState, session: &PeerSession) -> bool {
    state.transport.is_current_session(session)
        && state
            .message_subscriptions
            .get(&session.peer_id())
            .is_some_and(|s| s.contains(&wire::MESSAGE_ID))
}

fn send(
    state: &ServerState,
    session: &PeerSession,
    message: &ServerMessage,
) -> queue_admission::Outcome {
    if !available(state, session) {
        return queue_admission::Outcome::RecipientGone;
    }
    let Ok(payload) = message.encode() else {
        return queue_admission::Outcome::RecipientGone;
    };
    let mut packet = NetWriter::with_capacity(payload.len() + 2);
    packet.put_u16(wire::MESSAGE_ID);
    packet.put_bytes(&payload);
    queue_admission::reliable(
        &state.transport,
        session,
        channels::PLUGIN_RELIABLE,
        packet.as_slice(),
    )
}

fn cipher(
    secret: &StaticSecret,
    peer: &wire::PublicKey,
    requester: &wire::PublicKey,
    holder: &wire::PublicKey,
) -> Option<ChaCha20Poly1305> {
    let shared = secret.diffie_hellman(&PublicKey::from(*peer));
    if !shared.was_contributory() {
        return None;
    }
    let mut salt = [0; 64];
    salt[..32].copy_from_slice(requester);
    salt[32..].copy_from_slice(holder);
    let mut key = [0; 32];
    Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes())
        .expand(b"basis-content-keys-v1", &mut key)
        .ok()?;
    let cipher = ChaCha20Poly1305::new((&key).into());
    key.fill(0);
    Some(cipher)
}

fn aad(
    request: u32,
    commit: &ContentId,
    requester: &wire::PublicKey,
    holder: &wire::PublicKey,
) -> [u8; 84] {
    let mut out = [0; 84];
    out[..4].copy_from_slice(&request.to_le_bytes());
    out[4..20].copy_from_slice(commit);
    out[20..52].copy_from_slice(requester);
    out[52..84].copy_from_slice(holder);
    out
}

impl Ledger {
    fn add_holder(&mut self, commit: ContentId, session: &PeerSession) -> bool {
        let id = session.peer_id();
        let Some(content) = self.contents.get_mut(&commit) else {
            return false;
        };
        if let Some(old) = content.holders.get(&id) {
            return old.same_connection(session);
        }
        let count = self.holdings.entry(id).or_default();
        if *count >= MAX_HOLDINGS_PER_PEER {
            return false;
        }
        *count += 1;
        content.holders.insert(id, session.clone());
        true
    }

    fn is_owner(&self, id: PeerId, commit: ContentId) -> bool {
        self.owners.iter().any(|((peer, _), owner)| {
            *peer == id && owner.commit == commit && owner.session.is_some()
        })
    }

    fn remove_holder(&mut self, commit: ContentId, session: &PeerSession) {
        let id = session.peer_id();
        if let Some(content) = self.contents.get_mut(&commit) {
            if content
                .holders
                .get(&id)
                .is_some_and(|s| s.same_connection(session))
            {
                content.holders.remove(&id);
                decrement(&mut self.holdings, id);
            }
        }
        self.prune(commit);
    }

    fn prune(&mut self, commit: ContentId) {
        if self
            .contents
            .get(&commit)
            .is_some_and(|c| c.holders.is_empty() && c.server_grant.is_none())
        {
            self.contents.remove(&commit);
            self.owners
                .retain(|_, owner| owner.commit != commit || owner.session.is_some());
        }
    }

    fn own(&mut self, session: &PeerSession, content_id: ContentId, commit: ContentId) {
        let peer = session.peer_id();
        let key = (peer, content_id);
        if let Some(owner) = self.owners.get(&key) {
            // Do not let a recycled ID claim an old reference that still resolves.
            if !owner
                .session
                .as_ref()
                .is_some_and(|s| s.same_connection(session))
            {
                return;
            }
            if owner.commit == commit {
                return;
            }
        } else if self.owners.len() >= MAX_CONTENTS
            || self.owned.get(&peer).copied().unwrap_or(0) >= wire::MAX_OWNED_PER_PEER
        {
            return;
        }
        if !self.contents.contains_key(&commit) && self.contents.len() >= MAX_CONTENTS {
            return;
        }
        self.contents.entry(commit).or_default();
        if !self.add_holder(commit, session) {
            self.prune(commit);
            return;
        }
        let old = self.owners.insert(
            key,
            Owner {
                session: Some(session.clone()),
                commit,
            },
        );
        if old.is_none() {
            *self.owned.entry(peer).or_default() += 1;
        }
        // Keep previously held grants available under other origins.
    }

    pub(crate) fn hold(&mut self, content_id: ContentId, grant: Vec<u8>) -> bool {
        if !wire::valid_grant(&grant) {
            return false;
        }
        let commit = wire::commit(&grant);
        let key = (wire::SERVER_ORIGIN, content_id);
        if let Some(owner) = self.owners.get(&key) {
            // Server-owned content identifiers are immutable while in use.
            if owner.commit != commit {
                return false;
            }
        } else if self.owners.len() >= MAX_CONTENTS {
            return false;
        }
        if !self.contents.contains_key(&commit) && self.contents.len() >= MAX_CONTENTS {
            return false;
        }
        let content = self.contents.entry(commit).or_default();
        if content.server_grant.is_none() {
            if self.server_grant_bytes.saturating_add(grant.len()) > MAX_SERVER_GRANT_BYTES {
                return false;
            }
            self.server_grant_bytes += grant.len();
            content.server_grant = Some(grant);
        }
        self.owners.insert(
            key,
            Owner {
                session: None,
                commit,
            },
        );
        true
    }

    pub(crate) fn held(&self, content_id: ContentId) -> Option<&[u8]> {
        let owner = self.owners.get(&(wire::SERVER_ORIGIN, content_id))?;
        self.contents.get(&owner.commit)?.server_grant.as_deref()
    }

    fn start(
        &mut self,
        key: AskKey,
        requester: Option<PeerSession>,
        origin: OwnerKey,
        public: wire::PublicKey,
    ) -> bool {
        if self.asks.contains_key(&key) {
            return true;
        }
        let max_pending = if requester.is_none() {
            wire::MAX_LIVE_REQUESTS
        } else {
            wire::MAX_PENDING_PER_REQUESTER
        };
        if self.asks.len() >= wire::MAX_LIVE_REQUESTS
            || self.pending.get(&key.0).copied().unwrap_or(0) >= max_pending
            || self.queued.get(&origin).copied().unwrap_or(0) >= wire::MAX_QUEUED_PER_CONTENT
        {
            return false;
        }
        *self.pending.entry(key.0).or_default() += 1;
        *self.queued.entry(origin).or_default() += 1;
        self.asks.insert(
            key,
            Ask {
                requester,
                origin,
                public,
                commit: None,
                holder: None,
                tried: Vec::new(),
                started: Instant::now(),
                response: None,
            },
        );
        true
    }

    pub(crate) fn fetch(&mut self, origin: PeerId, content_id: ContentId) {
        if self.held(content_id).is_some() || origin == wire::SERVER_ORIGIN {
            return;
        }
        let key = (origin, content_id);
        if self
            .asks
            .iter()
            .any(|((peer, _), ask)| *peer == wire::SERVER_ORIGIN && ask.origin == key)
        {
            return;
        }
        self.next_server_request = self.next_server_request.wrapping_add(1);
        self.start(
            (wire::SERVER_ORIGIN, self.next_server_request),
            None,
            key,
            self.public,
        );
    }

    fn unassign(&mut self, ask: &mut Ask) -> Option<PeerSession> {
        let holder = ask.holder.take()?;
        decrement(&mut self.inflight, holder.peer_id());
        Some(holder)
    }

    fn finish(&mut self, key: AskKey, ask: &mut Ask) {
        self.unassign(ask);
        decrement(&mut self.pending, key.0);
        decrement(&mut self.queued, ask.origin);
    }

    fn deny(ask: &mut Ask, key: AskKey, reason: u8) {
        ask.response = Some(ServerMessage::Deny {
            request_id: key.1,
            reason,
        });
    }

    fn seal_from_server(
        &self,
        key: AskKey,
        ask: &Ask,
        commit: ContentId,
        grant: &[u8],
    ) -> Option<ServerMessage> {
        let cipher = cipher(&self.secret, &ask.public, &ask.public, &self.public)?;
        let mut nonce = [0; wire::NONCE_BYTES];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut nonce);
        let sealed = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: grant,
                    aad: &aad(key.1, &commit, &ask.public, &self.public),
                },
            )
            .ok()?;
        Some(ServerMessage::Grant {
            holder: wire::SERVER_ORIGIN,
            request_id: key.1,
            commit,
            holder_public: self.public,
            nonce,
            sealed,
        })
    }

    /// Process a single request, retaining it on transient queue pressure.
    fn pump_one(&mut self, state: &ServerState, key: AskKey) {
        let Some(mut ask) = self.asks.remove(&key) else {
            return;
        };
        let now = Instant::now();
        let expired = now.duration_since(ask.started) > TIMEOUT;
        if ask
            .requester
            .as_ref()
            .is_some_and(|r| !state.transport.is_current_session(r))
        {
            self.finish(key, &mut ask);
            return;
        }
        if expired {
            self.unassign(&mut ask);
            if ask.response.is_none() {
                Self::deny(&mut ask, key, wire::REASON_UNAVAILABLE);
            }
        }
        if let Some(holder) = ask.holder.as_ref() {
            if !available(state, holder) {
                let id = holder.peer_id();
                self.unassign(&mut ask);
                ask.tried.push(id);
            }
        }
        if ask.response.is_none() && ask.holder.is_none() {
            if ask.tried.len() >= wire::MAX_TRIES {
                Self::deny(&mut ask, key, wire::REASON_UNAVAILABLE);
            } else if let Some(commit) = ask
                .commit
                .or_else(|| self.owners.get(&ask.origin).map(|o| o.commit))
            {
                ask.commit = Some(commit);
                if let Some(content) = self.contents.get(&commit) {
                    if let Some(grant) = content.server_grant.as_deref() {
                        if ask.requester.is_none() {
                            self.finish(key, &mut ask);
                            return;
                        }
                        ask.response = self.seal_from_server(key, &ask, commit, grant);
                        if ask.response.is_none() {
                            Self::deny(&mut ask, key, wire::REASON_UNAVAILABLE);
                        }
                    } else {
                        let mut eligible: Vec<_> = content
                            .holders
                            .values()
                            .filter(|holder| {
                                holder.peer_id() != key.0
                                    && !ask.tried.contains(&holder.peer_id())
                                    && state.transport.is_current_session(holder)
                            })
                            .cloned()
                            .collect();
                        if eligible.is_empty() {
                            Self::deny(&mut ask, key, wire::REASON_OWNER_LEFT);
                        } else {
                            eligible.sort_unstable_by_key(|h| {
                                self.inflight.get(&h.peer_id()).copied().unwrap_or(0)
                            });
                            for holder in eligible.into_iter().take(64) {
                                if self.inflight.get(&holder.peer_id()).copied().unwrap_or(0)
                                    >= wire::MAX_INFLIGHT_PER_HOLDER
                                {
                                    continue;
                                }
                                let request = ServerMessage::Request {
                                    requester: key.0,
                                    request_id: key.1,
                                    commit,
                                    requester_public: ask.public,
                                };
                                if send(state, &holder, &request)
                                    == queue_admission::Outcome::Queued
                                {
                                    *self.inflight.entry(holder.peer_id()).or_default() += 1;
                                    ask.holder = Some(holder);
                                    break;
                                }
                            }
                        }
                    }
                } else {
                    Self::deny(&mut ask, key, wire::REASON_OWNER_LEFT);
                }
            } else if (ask.origin.0 == wire::SERVER_ORIGIN
                && !self.deriving.contains(&ask.origin.1))
                || (ask.origin.0 != wire::SERVER_ORIGIN
                    && (ask.origin.0 == key.0 || connection(state, ask.origin.0).is_none()))
            {
                Self::deny(&mut ask, key, wire::REASON_OWNER_LEFT);
            }
        }
        if let Some(message) = ask.response.as_ref() {
            let outcome = ask.requester.as_ref().map(|r| send(state, r, message));
            if outcome != Some(queue_admission::Outcome::Backpressured) || expired {
                self.finish(key, &mut ask);
                return;
            }
        }
        self.asks.insert(key, ask);
    }

    fn grant(
        &mut self,
        state: &ServerState,
        sender: &PeerSession,
        key: AskKey,
        holder_public: wire::PublicKey,
        nonce: wire::Nonce,
        sealed: Vec<u8>,
    ) {
        let Some(mut ask) = self.asks.remove(&key) else {
            return;
        };
        if !ask
            .holder
            .as_ref()
            .is_some_and(|h| h.same_connection(sender))
        {
            self.asks.insert(key, ask);
            return;
        }
        let commit = ask.commit.expect("assigned request has commit");
        self.unassign(&mut ask);
        if ask.requester.is_none() {
            let opened = cipher(&self.secret, &holder_public, &self.public, &holder_public)
                .and_then(|cipher| {
                    cipher
                        .decrypt(
                            Nonce::from_slice(&nonce),
                            Payload {
                                msg: &sealed,
                                aad: &aad(key.1, &commit, &self.public, &holder_public),
                            },
                        )
                        .ok()
                })
                .filter(|grant| wire::valid_grant(grant) && wire::commit(grant) == commit);
            if let Some(grant) = opened {
                self.hold(ask.origin.1, grant);
                self.finish(key, &mut ask);
                return;
            }
            ask.tried.push(sender.peer_id());
        } else if let Some(requester) = ask.requester.as_ref() {
            let recent = self.recent.entry(key.0).or_default();
            if recent.len() == MAX_RECENT {
                recent.pop_front();
            }
            recent.push_back(Recent {
                requester: requester.clone(),
                holder: sender.clone(),
                commit,
            });
            ask.response = Some(ServerMessage::Grant {
                holder: sender.peer_id(),
                request_id: key.1,
                commit,
                holder_public,
                nonce,
                sealed,
            });
        }
        self.asks.insert(key, ask);
        self.pump_one(state, key);
    }

    fn denied(&mut self, state: &ServerState, sender: &PeerSession, key: AskKey, reason: u8) {
        let Some(mut ask) = self.asks.remove(&key) else {
            return;
        };
        if ask
            .holder
            .as_ref()
            .is_some_and(|h| h.same_connection(sender))
        {
            self.unassign(&mut ask);
            ask.tried.push(sender.peer_id());
            if reason == wire::REASON_UNKNOWN {
                if let Some(commit) = ask.commit {
                    if !self.is_owner(sender.peer_id(), commit) {
                        self.remove_holder(commit, sender);
                    }
                }
            }
        }
        self.asks.insert(key, ask);
        self.pump_one(state, key);
    }

    fn remove_peer(&mut self, session: &PeerSession) {
        let peer = session.peer_id();
        self.recent.remove(&peer);
        self.owned.remove(&peer);
        for ((id, _), owner) in &mut self.owners {
            if *id == peer
                && owner
                    .session
                    .as_ref()
                    .is_some_and(|s| s.same_connection(session))
            {
                owner.session = None;
            }
        }
        let commits: Vec<_> = self
            .contents
            .iter()
            .filter(|(_, c)| {
                c.holders
                    .get(&peer)
                    .is_some_and(|s| s.same_connection(session))
            })
            .map(|(&commit, _)| commit)
            .collect();
        for commit in commits {
            self.remove_holder(commit, session);
        }
        let keys: Vec<_> = self
            .asks
            .iter()
            .filter(|(_, ask)| {
                ask.requester
                    .as_ref()
                    .is_some_and(|r| r.same_connection(session))
            })
            .map(|(&key, _)| key)
            .collect();
        for key in keys {
            if let Some(mut ask) = self.asks.remove(&key) {
                self.finish(key, &mut ask);
            }
        }
    }
}

pub(crate) fn handle(state: &ServerState, peer: PeerId, bytes: &[u8]) -> Result<()> {
    let Some(session) = connection(state, peer) else {
        return Ok(());
    };
    if peer == wire::SERVER_ORIGIN {
        return Ok(());
    }
    let message = ClientMessage::decode(bytes)?;
    let mut ledger = state.content_keys.lock();
    match message {
        ClientMessage::Own { content_id, commit } => ledger.own(&session, content_id, commit),
        ClientMessage::Have { commit } => {
            ledger.add_holder(commit, &session);
        }
        ClientMessage::Drop { commit } => {
            if !ledger.is_owner(peer, commit) {
                ledger.remove_holder(commit, &session);
            }
        }
        ClientMessage::Request {
            request_id,
            origin,
            content_id,
            requester_public,
        } => {
            let key = (peer, request_id);
            if ledger.start(
                key,
                Some(session.clone()),
                (origin, content_id),
                requester_public,
            ) {
                ledger.pump_one(state, key);
            } else {
                let _ = send(
                    state,
                    &session,
                    &ServerMessage::Deny {
                        request_id,
                        reason: wire::REASON_BUSY,
                    },
                );
            }
        }
        ClientMessage::Grant {
            requester,
            request_id,
            holder_public,
            nonce,
            sealed,
        } => {
            ledger.grant(
                state,
                &session,
                (requester, request_id),
                holder_public,
                nonce,
                sealed,
            );
        }
        ClientMessage::Deny {
            requester,
            request_id,
            reason,
        } => {
            ledger.denied(state, &session, (requester, request_id), reason);
        }
        ClientMessage::Bad { holder, commit } => {
            let reported = ledger
                .recent
                .get(&peer)
                .and_then(|entries| {
                    entries.iter().find(|r| {
                        r.requester.same_connection(&session)
                            && r.holder.peer_id() == holder
                            && r.commit == commit
                    })
                })
                .map(|r| r.holder.clone());
            if let Some(holder) = reported {
                if !ledger.is_owner(holder.peer_id(), commit) {
                    ledger.remove_holder(commit, &holder);
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn remove_peer(state: &ServerState, session: &PeerSession) {
    state.content_keys.lock().remove_peer(session);
}

pub(crate) fn spawn_pump(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(250));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tasks = tokio::task::JoinSet::new();
        while !state.shutdown.load(Ordering::Relaxed) {
            timer.tick().await;
            let mut ledger = state.content_keys.lock();
            while let Some(result) = tasks.try_join_next() {
                if let Ok((id, result)) = result {
                    ledger.deriving.remove(&id);
                    if let Ok(Ok(grant)) = result {
                        ledger.hold(id, grant);
                    } else {
                        warn!("could not derive BEE content keys from the content host");
                    }
                }
            }
            while tasks.len() < 4 {
                let Some((id, url, password)) = ledger.derivation_queue.pop_front() else {
                    break;
                };
                tasks.spawn(async move {
                    let result = tokio::time::timeout(
                        Duration::from_secs(60),
                        crate::bee_keys::derive(url, password),
                    )
                    .await;
                    (id, result)
                });
            }
            let keys: Vec<_> = ledger.asks.keys().copied().collect();
            for key in keys {
                ledger.pump_one(&state, key);
            }
        }
        tasks.shutdown().await;
    })
}

/// Stamp the network reference and fetch keys while the resource's loader is present.
/// Never send a derived key token as a password to a v58+ client.
pub(crate) fn take_resource_custody(
    state: &ServerState,
    resource: &mut LocalLoadResource,
    peer: PeerId,
) {
    if resource.unlock_password.is_empty() {
        return;
    }
    let mut ledger = state.content_keys.lock();
    let password = wire::with_origin(&resource.unlock_password, peer);
    if let Some((origin, content_id)) = wire::parse_marker(&password) {
        let id = content_id.unwrap_or_else(|| wire::content_id(&resource.combined_url, ""));
        ledger.fetch(origin, id);
        resource.unlock_password = wire::marker(Some(origin), Some(&id));
    } else {
        drop(ledger);
        resource.unlock_password = serve_from_server(state, &resource.combined_url, &password);
    }
}

pub(crate) fn serve_from_server(state: &ServerState, url: &str, password: &str) -> String {
    if password.is_empty() {
        return String::new();
    }
    if wire::parse_marker(password).is_some() {
        return password.to_owned();
    }
    let id = wire::content_id(url, "");
    let marker = wire::marker(Some(wire::SERVER_ORIGIN), Some(&id));
    let mut ledger = state.content_keys.lock();
    if ledger.held(id).is_some() {
        return marker;
    }
    if let Some(grant) = wire::grant_from_token(password) {
        ledger.hold(id, grant);
        return marker;
    }
    // Bound the backlog and run only four costly derivations concurrently.
    if ledger.deriving.len() < 256 && ledger.deriving.insert(id) {
        ledger
            .derivation_queue
            .push_back((id, url.to_owned(), password.to_owned()));
    }
    marker
}
