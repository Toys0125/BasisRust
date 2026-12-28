//! Bounded server-side cache for opaque image scene payloads.
//!
//! This mirrors the Basis image pickup wire protocol. The cache only interprets the opcode,
//! image id, chunk index, chunk counts, and the variable-length owner name in spawn headers.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::{Arc, Weak};

use basis_server_config::ServerConfig;
use bytes::Bytes;
use parking_lot::{RwLock, RwLockReadGuard};

use super::wire::{
    read_i32, read_id, read_spawn_header, Opcode, HEADER_BYTES, POSE_BYTES, TRANSFORM_BYTES,
};

#[derive(Clone, Copy)]
pub(crate) struct CachePeers<'a> {
    pub connected: &'a dyn Fn() -> Vec<u16>,
    pub animation_allowed: &'a dyn Fn(u16) -> bool,
}

const BYTES_PER_MEGABYTE: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct ReplayPayload(Arc<RwLock<Option<Bytes>>>);

impl ReplayPayload {
    pub(crate) fn new(bytes: Bytes) -> Self {
        Self(Arc::new(RwLock::new(Some(bytes))))
    }
    pub(crate) fn len(&self) -> usize {
        self.0.read().as_ref().map_or(0, Bytes::len)
    }
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, Option<Bytes>> {
        self.0.read()
    }
    #[cfg(test)]
    fn snapshot(&self) -> Bytes {
        self.0.read().clone().unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CacheSend {
    /// Recipient of the server scene payload.
    pub(crate) recipient: u16,
    /// Player id stamped onto the scene payload. Offers and cache-state notices use the recipient;
    /// image data replays use the original image owner.
    pub(crate) owner: u16,
    pub(crate) payload: ReplayPayload,
    /// Image data replay may be queued through the download governor. Offers and status notices are
    /// small control messages and are sent inline.
    pub(crate) paced: bool,
}

#[derive(Debug, Default)]
pub(crate) struct CacheEffects {
    pub(crate) sends: Vec<CacheSend>,
}

#[derive(Debug)]
struct CachedImage {
    owner: u16,
    sequence: u64,
    offered: HashSet<u16>,
    delivered: HashSet<u16>,
    animation_delivered: HashSet<u16>,
    spawn: Bytes,
    chunks: Vec<Option<Bytes>>,
    chunks_held: usize,
    pose_offset: usize,
    transform: Option<Bytes>,
    animation_spawn: Option<Bytes>,
    animation_chunks: Vec<Option<Bytes>>,
    animation_chunks_held: usize,
    replay_payloads: Vec<Weak<RwLock<Option<Bytes>>>>,
    bytes: u64,
}

impl CachedImage {
    fn still_complete(&self) -> bool {
        self.chunks_held == self.chunks.len()
    }

    fn animation_complete(&self) -> bool {
        self.animation_spawn.is_some() && self.animation_chunks_held == self.animation_chunks.len()
    }

    fn wrap_replays(&mut self, recipient: u16, payloads: Vec<Bytes>) -> Vec<CacheSend> {
        self.replay_payloads
            .retain(|handle| handle.strong_count() > 0);
        self.replay_payloads.reserve(payloads.len());
        payloads
            .into_iter()
            .map(|bytes| {
                let payload = ReplayPayload::new(bytes);
                self.replay_payloads.push(Arc::downgrade(&payload.0));
                CacheSend {
                    recipient,
                    owner: self.owner,
                    payload,
                    paced: true,
                }
            })
            .collect()
    }

    fn cancel_replays(&self) {
        for payload in self.replay_payloads.iter().filter_map(Weak::upgrade) {
            payload.write().take();
        }
    }
}

#[derive(Debug, Default)]
struct MediaOwner {
    shared: bool,
    persistent: bool,
    removed: bool,
}

#[derive(Debug, Default)]
pub(crate) struct ImageCache {
    // Kept independently of cache occupancy. Clients may still hold an evicted
    // image or a live share from a server with storage disabled.
    owners: HashMap<u16, MediaOwner>,
    images: HashMap<[u8; 16], CachedImage>,
    // Only owners with retained bytes participate in the fair-share calculation.
    owner_bytes: HashMap<u16, u64>,
    total_bytes: u64,
    sequence: u64,
}

impl ImageCache {
    pub(crate) fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub(crate) fn count(&self) -> usize {
        self.images.len()
    }

    pub(crate) fn servable_count(&self) -> usize {
        self.images
            .values()
            .filter(|image| image.still_complete())
            .count()
    }

    fn bytes_held_for(&self, owner: u16) -> u64 {
        self.owner_bytes.get(&owner).copied().unwrap_or(0)
    }

    pub(crate) fn reset(&mut self) {
        for image in self.images.values() {
            image.cancel_replays();
        }
        self.owners.clear();
        self.images.clear();
        self.owner_bytes.clear();
        self.total_bytes = 0;
        self.sequence = 0;
    }

    /// Observe one image payload without changing live relay behavior. `recipients` is the explicit
    /// target list for targeted scene messages; an empty list means the original was broadcast.
    /// `peers` supplies the authenticated roster and peers allowed to receive cached animations.
    pub(crate) fn observe(
        &mut self,
        owner: u16,
        payload: &[u8],
        recipients: &[u16],
        peers: CachePeers<'_>,
        allow_animation: bool,
        config: &ServerConfig,
    ) -> CacheEffects {
        let mut effects = CacheEffects::default();
        if payload.len() < HEADER_BYTES
            || (!config.image_cache_enabled && Opcode::read(payload) != Some(Opcode::Spawn))
        {
            return effects;
        }
        match Opcode::read(payload) {
            Some(Opcode::Spawn) => {
                self.observe_spawn(
                    owner,
                    payload,
                    recipients,
                    peers.connected,
                    config,
                    &mut effects,
                );
            }
            Some(Opcode::Chunk) => {
                self.observe_chunk(owner, payload, false, peers, config, &mut effects);
            }
            Some(Opcode::Transform) => {
                self.observe_transform(payload, config, &mut effects);
            }
            Some(Opcode::CacheRequest) => {
                effects
                    .sends
                    .extend(self.request(owner, payload, allow_animation, config));
            }
            Some(Opcode::AnimationSpawn) => {
                self.observe_animation_spawn(owner, payload, config, &mut effects);
            }
            Some(Opcode::AnimationChunk) => {
                self.observe_chunk(owner, payload, true, peers, config, &mut effects);
            }
            Some(Opcode::Despawn) => {
                if let Some(id) = read_id(payload) {
                    if self
                        .images
                        .get(&id)
                        .is_some_and(|image| image.owner == owner)
                    {
                        self.drop_image(id, &mut effects);
                    }
                }
            }
            _ => {}
        }
        effects
    }

    fn observe_spawn(
        &mut self,
        owner: u16,
        payload: &[u8],
        recipients: &[u16],
        connected: &dyn Fn() -> Vec<u16>,
        config: &ServerConfig,
        effects: &mut CacheEffects,
    ) {
        let Some(id) = read_id(payload) else { return };
        let Some((chunk_count, pose_offset)) = read_spawn_header(payload) else {
            return;
        };
        if chunk_count <= 0 || pose_offset + POSE_BYTES > payload.len() {
            return;
        }
        // Track every accepted live header, including forward-compatible
        // extensions. The upload budget's exact-length check is separate.
        self.owners.entry(owner).or_default().shared = true;
        if !config.image_cache_enabled || self.images.contains_key(&id) {
            return;
        }
        let count = chunk_count as usize;
        let Some(backbone) = (count as u64).checked_mul(size_of::<Option<Bytes>>() as u64) else {
            return;
        };
        let Some(cost) = (payload.len() as u64).checked_add(backbone) else {
            return;
        };
        if !self.try_reserve(owner, cost, id, config, effects) {
            return;
        }
        self.sequence = self.sequence.wrapping_add(1);
        let mut image = CachedImage {
            owner,
            sequence: self.sequence,
            offered: HashSet::new(),
            delivered: HashSet::new(),
            animation_delivered: HashSet::new(),
            spawn: Bytes::copy_from_slice(payload),
            chunks: vec![None; count],
            chunks_held: 0,
            pose_offset,
            transform: None,
            animation_spawn: None,
            animation_chunks: Vec::new(),
            animation_chunks_held: 0,
            replay_payloads: Vec::new(),
            bytes: cost,
        };
        // Only the original publisher is guaranteed to have the bytes. After
        // a handover the successor may have missed a targeted share or lost
        // an unfinished replay. Delivery marks track who has the image.
        seed_already_held(&mut image, &[owner]);
        if recipients.is_empty() {
            seed_already_held(&mut image, &connected());
        } else {
            seed_already_held(&mut image, recipients);
        }
        self.images.insert(id, image);
    }

    fn observe_animation_spawn(
        &mut self,
        owner: u16,
        payload: &[u8],
        config: &ServerConfig,
        effects: &mut CacheEffects,
    ) {
        // opcode + id + format + total bytes + chunk count + epoch
        const CHUNK_COUNT_OFFSET: usize = HEADER_BYTES + 1 + 4;
        if payload.len() < CHUNK_COUNT_OFFSET + 4 {
            return;
        }
        let Some(id) = read_id(payload) else { return };
        let Some(count) = read_i32(payload, CHUNK_COUNT_OFFSET) else {
            return;
        };
        if count <= 0 {
            return;
        }
        let Some(image) = self.images.get(&id) else {
            return;
        };
        if image.owner != owner || image.animation_spawn.is_some() {
            return;
        }
        let Some(backbone) = (count as u64).checked_mul(size_of::<Option<Bytes>>() as u64) else {
            return;
        };
        let Some(cost) = (payload.len() as u64).checked_add(backbone) else {
            return;
        };
        if !self.try_reserve(owner, cost, id, config, effects) {
            return;
        }
        let image = self
            .images
            .get_mut(&id)
            .expect("entry remains after reservation");
        image.animation_spawn = Some(Bytes::copy_from_slice(payload));
        image.animation_chunks = vec![None; count as usize];
        image.bytes += cost;
    }

    fn observe_chunk(
        &mut self,
        owner: u16,
        payload: &[u8],
        animation: bool,
        peers: CachePeers<'_>,
        config: &ServerConfig,
        effects: &mut CacheEffects,
    ) {
        const CHUNK_INDEX_OFFSET: usize = HEADER_BYTES;
        if payload.len() < CHUNK_INDEX_OFFSET + 8 {
            return;
        }
        let Some(id) = read_id(payload) else { return };
        let Some(index) = read_i32(payload, CHUNK_INDEX_OFFSET) else {
            return;
        };
        if index < 0 {
            return;
        }
        let Some(image) = self.images.get(&id) else {
            return;
        };
        if image.owner != owner {
            return;
        }
        let slots = if animation {
            &image.animation_chunks
        } else {
            &image.chunks
        };
        let Some(slot) = slots.get(index as usize) else {
            return;
        };
        if slot.is_some() {
            return;
        }
        if animation && image.animation_spawn.is_none() {
            return;
        }
        let cost = payload.len() as u64;
        if !self.try_reserve(owner, cost, id, config, effects) {
            return;
        }
        let (still_complete, animation_complete) = {
            let image = self
                .images
                .get_mut(&id)
                .expect("entry remains after reservation");
            if animation {
                image.animation_chunks[index as usize] = Some(Bytes::copy_from_slice(payload));
                image.animation_chunks_held += 1;
            } else {
                image.chunks[index as usize] = Some(Bytes::copy_from_slice(payload));
                image.chunks_held += 1;
            }
            image.bytes += cost;
            (
                image.still_complete(),
                image.animation_complete() && image.still_complete(),
            )
        };

        if !animation && still_complete {
            effects.sends.push(cache_state_send(owner, id, true));
            for peer in (peers.connected)() {
                if let Some(offer) = self.mark_offered(id, peer) {
                    effects.sends.push(offer);
                }
            }
        }
        if animation && animation_complete {
            let recipients: Vec<u16> = self
                .images
                .get(&id)
                .map(|image| {
                    image
                        .delivered
                        .iter()
                        .filter(|peer| {
                            (peers.animation_allowed)(**peer)
                                && !image.animation_delivered.contains(peer)
                        })
                        .copied()
                        .collect()
                })
                .unwrap_or_default();
            for recipient in recipients {
                if let Some(sends) = self.deliver_animation(id, recipient) {
                    effects.sends.extend(sends);
                }
            }
        }
    }

    fn observe_transform(
        &mut self,
        payload: &[u8],
        config: &ServerConfig,
        effects: &mut CacheEffects,
    ) {
        // Cards use cooperative pickup control: the current mover may differ
        // from the original sharer. Preserve the latest relayed world pose,
        // matching the clients and C# cache rather than treating share ownership
        // as movement authority.
        if payload.len() != TRANSFORM_BYTES {
            return;
        }
        let Some(id) = read_id(payload) else { return };
        let Some(image) = self.images.get(&id) else {
            return;
        };
        let first = image.transform.is_none();
        let owner = image.owner;
        if first && !self.try_reserve(owner, TRANSFORM_BYTES as u64, id, config, effects) {
            return;
        }
        let image = self
            .images
            .get_mut(&id)
            .expect("entry remains after reservation");
        if first {
            image.bytes += TRANSFORM_BYTES as u64;
        }
        image.transform = Some(Bytes::copy_from_slice(payload));
    }

    fn try_reserve(
        &mut self,
        owner: u16,
        cost: u64,
        exclude: [u8; 16],
        config: &ServerConfig,
        effects: &mut CacheEffects,
    ) -> bool {
        let cap = if config.image_cache_max_megabytes > 0 {
            (config.image_cache_max_megabytes as u64).saturating_mul(BYTES_PER_MEGABYTE)
        } else {
            0
        };
        if cap == 0 || cost == 0 || cost > cap {
            return false;
        }
        let share = self.owner_share(owner, cap, config);
        if cost > share {
            return false;
        }
        while self.bytes_held_for(owner).saturating_add(cost) > share {
            let Some(id) = self.oldest_owned(owner, exclude) else {
                return false;
            };
            self.drop_image(id, effects);
        }
        while self.total_bytes.saturating_add(cost) > cap {
            let Some(id) = self.oldest_of_heaviest_owner(exclude) else {
                return false;
            };
            self.drop_image(id, effects);
        }
        // Every successful reservation is committed to the protected image.
        // Failed reservations may evict old images, but never charge the new bytes.
        self.total_bytes += cost;
        *self.owner_bytes.entry(owner).or_default() += cost;
        true
    }

    fn owner_share(&self, owner: u16, cap: u64, config: &ServerConfig) -> u64 {
        let owners = self.owner_bytes.len() + usize::from(!self.owner_bytes.contains_key(&owner));
        let fair = cap / owners as u64;
        let floor = if config.image_cache_minimum_per_owner_megabytes > 0 {
            (config.image_cache_minimum_per_owner_megabytes as u64)
                .saturating_mul(BYTES_PER_MEGABYTE)
                .min(cap)
        } else {
            0
        };
        fair.max(floor)
    }

    fn oldest_owned(&self, owner: u16, exclude: [u8; 16]) -> Option<[u8; 16]> {
        self.images
            .iter()
            .filter(|(id, image)| image.owner == owner && **id != exclude)
            .min_by_key(|(_, image)| image.sequence)
            .map(|(id, _)| *id)
    }

    fn oldest_of_heaviest_owner(&self, exclude: [u8; 16]) -> Option<[u8; 16]> {
        let (&heaviest, _) = self.owner_bytes.iter().max_by_key(|(_, bytes)| *bytes)?;
        self.oldest_owned(heaviest, exclude)
    }

    fn drop_image(&mut self, id: [u8; 16], effects: &mut CacheEffects) {
        let Some(image) = self.images.remove(&id) else {
            return;
        };
        image.cancel_replays();
        self.total_bytes -= image.bytes;
        self.release_owner_bytes(image.owner, image.bytes);
        if image.still_complete() {
            effects.sends.push(cache_state_send(image.owner, id, false));
        }
    }

    fn release_owner_bytes(&mut self, owner: u16, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let held = self.owner_bytes.get_mut(&owner).expect("cached owner");
        *held -= bytes;
        if *held == 0 {
            self.owner_bytes.remove(&owner);
        }
    }

    pub(super) fn set_persistence(&mut self, peer: u16, recipients: &[u16], payload: &[u8]) {
        // The wire format reserves sixteen bytes after the opcode for an unused GUID.
        if recipients == [peer]
            && payload.len() == HEADER_BYTES + 1
            && payload[0] == Opcode::Persistence as u8
        {
            self.owners.entry(peer).or_default().persistent = payload[HEADER_BYTES] != 0;
        }
    }

    pub(crate) fn mark_removed(&mut self, peer: u16) {
        self.owners.entry(peer).or_default().removed = true;
    }

    pub(super) fn has_shared(&self, peer: u16) -> bool {
        self.owners.get(&peer).is_some_and(|owner| owner.shared)
    }

    /// Retire the publisher and cancel its replays before queuing any notice.
    /// Some(empty) still requires a handover for live shares outside the cache.
    pub(super) fn remove_player(&mut self, peer: u16, keep_shared: bool) -> Option<Vec<[u8; 16]>> {
        let owner = self.owners.remove(&peer).unwrap_or_default();
        let mut pending =
            (owner.shared && !owner.removed && (keep_shared || owner.persistent)).then(Vec::new);
        let mut discarded = 0;
        self.images.retain(|id, image| {
            if image.owner != peer {
                image.offered.remove(&peer);
                image.delivered.remove(&peer);
                image.animation_delivered.remove(&peer);
                return true;
            }
            image.cancel_replays();
            if let Some(ids) = pending.as_mut().filter(|_| image.still_complete()) {
                image.replay_payloads.clear();
                image.offered.clear();
                image.delivered.clear();
                image.animation_delivered.clear();
                ids.push(*id);
                return true;
            }
            discarded += image.bytes;
            false
        });
        self.total_bytes -= discarded;
        self.release_owner_bytes(peer, discarded);
        if let Some(ids) = &mut pending {
            ids.sort_unstable_by_key(|id| self.images[id].sequence);
        }
        pending
    }

    /// Keep pending cards charged to the leaver until a session admits the notice.
    /// Eviction may have freed an ID for another publisher while we waited.
    pub(super) fn finish_handover(
        &mut self,
        leaver: u16,
        successor: Option<u16>,
        ids: &[[u8; 16]],
    ) {
        let mut transferred = 0;
        for id in ids {
            let Some(image) = self
                .images
                .get_mut(id)
                .filter(|image| image.owner == leaver)
            else {
                continue;
            };
            transferred += image.bytes;
            if let Some(next) = successor {
                image.owner = next;
            } else {
                self.images.remove(id);
            }
        }
        self.release_owner_bytes(leaver, transferred);
        if let Some(next) = successor {
            self.owners.entry(next).or_default().shared = true;
            if transferred != 0 {
                *self.owner_bytes.entry(next).or_default() += transferred;
            }
        } else {
            self.total_bytes -= transferred;
        }
    }

    pub(super) fn handover_sends(
        &mut self,
        recipient: u16,
        successor: u16,
        ids: &[[u8; 16]],
    ) -> Vec<CacheSend> {
        let mut sends = Vec::new();
        for &id in ids {
            // A concurrent despawn or eviction can retire the entry between peers.
            if self
                .images
                .get(&id)
                .is_none_or(|image| image.owner != successor)
            {
                continue;
            }
            if recipient == successor {
                sends.push(cache_state_send(successor, id, true));
            }
            // Offer the card to the successor too. Unity ignores an offer
            // for an image it already holds, so this never forces a download.
            if let Some(offer) = self.mark_offered(id, recipient) {
                sends.push(offer);
            }
        }
        sends
    }

    pub(crate) fn offer_peer(&mut self, peer: u16, config: &ServerConfig) -> Vec<CacheSend> {
        if !config.image_cache_enabled {
            return Vec::new();
        }
        let mut ids: Vec<_> = self
            .images
            .iter()
            .filter(|(_, image)| image.still_complete())
            .map(|(id, image)| (*id, image.sequence))
            .collect();
        ids.sort_by_key(|(_, sequence)| *sequence);
        ids.into_iter()
            .filter_map(|(id, _)| self.mark_offered(id, peer))
            .collect()
    }

    fn mark_offered(&mut self, id: [u8; 16], peer: u16) -> Option<CacheSend> {
        let image = self.images.get_mut(&id)?;
        if !self.owners.contains_key(&image.owner)
            || !image.still_complete()
            || image.offered.contains(&peer)
            || image.delivered.contains(&peer)
        {
            return None;
        }
        image.offered.insert(peer);
        let mut payload = build_spawn(image);
        *payload.first_mut()? = Opcode::CacheOffer as u8;
        Some(CacheSend {
            recipient: peer,
            owner: peer,
            payload: ReplayPayload::new(Bytes::from(payload)),
            paced: false,
        })
    }

    /// Serve a cache request. The C# cache trusts the offered-payload request handshake and
    /// only requires a complete still; it does not require server-side proof of the prior offer.
    pub(crate) fn request(
        &mut self,
        peer: u16,
        payload: &[u8],
        allow_animation: bool,
        config: &ServerConfig,
    ) -> Vec<CacheSend> {
        if !config.image_cache_enabled
            || payload.len() < HEADER_BYTES
            || Opcode::read(payload) != Some(Opcode::CacheRequest)
        {
            return Vec::new();
        }
        let Some(id) = read_id(payload) else {
            return Vec::new();
        };
        let Some(image) = self.images.get_mut(&id) else {
            return Vec::new();
        };
        // The publisher record is absent during successor selection. Never
        // restart a replay under its ID after cancellation.
        if !self.owners.contains_key(&image.owner)
            || !image.still_complete()
            || !image.delivered.insert(peer)
        {
            return Vec::new();
        }
        image.offered.insert(peer);
        let mut payloads = vec![Bytes::from(build_spawn(image))];
        if let Some(transform) = &image.transform {
            payloads.push(transform.clone());
        }
        payloads.extend(image.chunks.iter().filter_map(|chunk| chunk.clone()));
        if allow_animation && image.animation_complete() && image.animation_delivered.insert(peer) {
            append_animation(image, &mut payloads);
        }
        image.wrap_replays(peer, payloads)
    }

    pub(crate) fn resume_animations(
        &mut self,
        allowed_peers: &[u16],
        config: &ServerConfig,
    ) -> Vec<CacheSend> {
        if !config.image_cache_enabled {
            return Vec::new();
        }
        let candidates: Vec<_> = self
            .images
            .iter()
            .flat_map(|(id, image)| {
                if image.still_complete() && image.animation_complete() {
                    image
                        .delivered
                        .iter()
                        .filter(|peer| {
                            allowed_peers.contains(peer)
                                && !image.animation_delivered.contains(peer)
                        })
                        .map(|peer| (*id, *peer))
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                }
            })
            .collect();
        let mut sends = Vec::new();
        for (id, peer) in candidates {
            if let Some(mut batch) = self.deliver_animation(id, peer) {
                sends.append(&mut batch);
            }
        }
        sends
    }

    fn deliver_animation(&mut self, id: [u8; 16], peer: u16) -> Option<Vec<CacheSend>> {
        let image = self.images.get_mut(&id)?;
        if !image.still_complete()
            || !image.animation_complete()
            || !image.delivered.contains(&peer)
            || !image.animation_delivered.insert(peer)
        {
            return None;
        }
        let mut payloads = Vec::new();
        append_animation(image, &mut payloads);
        Some(image.wrap_replays(peer, payloads))
    }
}

fn seed_already_held(image: &mut CachedImage, peers: &[u16]) {
    for peer in peers {
        image.offered.insert(*peer);
        image.delivered.insert(*peer);
        image.animation_delivered.insert(*peer);
    }
}

fn build_spawn(image: &CachedImage) -> Vec<u8> {
    let mut spawn = image.spawn.to_vec();
    if let Some(transform) = &image.transform {
        let transform_pose = &transform[HEADER_BYTES..HEADER_BYTES + POSE_BYTES];
        let end = image.pose_offset.saturating_add(POSE_BYTES);
        if image.pose_offset > 0 && end <= spawn.len() {
            spawn[image.pose_offset..end].copy_from_slice(transform_pose);
        }
    }
    spawn
}

fn append_animation(image: &CachedImage, out: &mut Vec<Bytes>) {
    if let Some(spawn) = &image.animation_spawn {
        out.push(spawn.clone());
    }
    out.extend(
        image
            .animation_chunks
            .iter()
            .filter_map(|chunk| chunk.clone()),
    );
}

fn cache_state_send(owner: u16, id: [u8; 16], held: bool) -> CacheSend {
    let mut payload = Vec::with_capacity(HEADER_BYTES + 1);
    payload.push(Opcode::CacheState as u8);
    payload.extend_from_slice(&id);
    payload.push(u8::from(held));
    CacheSend {
        recipient: owner,
        owner,
        payload: ReplayPayload::new(Bytes::from(payload)),
        paced: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image_share::wire::is_valid_image_upload;

    fn config() -> ServerConfig {
        ServerConfig::default()
    }

    fn spawn(id: u8, owner: u16, chunks: i32, x: f32) -> Vec<u8> {
        let mut payload = vec![Opcode::Spawn as u8];
        payload.extend([id; 16]);
        payload.extend_from_slice(&owner.to_le_bytes());
        payload.push(5); // BinaryWriter's seven-bit string length for "owner".
        payload.extend_from_slice(b"owner");
        for value in [64_i32, 64, chunks.saturating_mul(16), chunks] {
            payload.extend_from_slice(&value.to_le_bytes());
        }
        payload.extend_from_slice(&x.to_le_bytes());
        for value in [0.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0] {
            payload.extend_from_slice(&value.to_le_bytes());
        }
        payload
    }

    fn chunk(id: u8, index: i32, size: usize, opcode: u8) -> Vec<u8> {
        let mut payload = vec![opcode];
        payload.extend([id; 16]);
        payload.extend_from_slice(&index.to_le_bytes());
        payload.extend_from_slice(&(size as i32).to_le_bytes());
        payload.resize(payload.len() + size, 0xab);
        payload
    }

    fn transform(id: u8, x: f32) -> Vec<u8> {
        let mut payload = vec![Opcode::Transform as u8];
        payload.extend([id; 16]);
        payload.extend_from_slice(&x.to_le_bytes());
        for value in [0.0_f32, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0] {
            payload.extend_from_slice(&value.to_le_bytes());
        }
        payload
    }

    #[test]
    fn image_upload_validation_covers_all_data_opcodes_and_exact_lengths() {
        let mut despawn = vec![Opcode::Despawn as u8];
        despawn.extend([1; 16]);
        let mut animation = vec![Opcode::AnimationSpawn as u8];
        animation.extend([1; 16]);
        animation.push(2);
        animation.extend(4_i32.to_le_bytes());
        animation.extend(1_i32.to_le_bytes());
        animation.extend(0_i64.to_le_bytes());
        let frames = [
            spawn(1, 7, 1, 0.0),
            chunk(1, 0, 4, Opcode::Chunk as u8),
            chunk(1, 0, 0, Opcode::Chunk as u8),
            transform(1, 0.0),
            despawn,
            animation.clone(),
            chunk(1, 0, 4, Opcode::AnimationChunk as u8),
            chunk(1, 0, 0, Opcode::AnimationChunk as u8),
        ];
        for frame in frames {
            assert!(is_valid_image_upload(&frame), "valid opcode {}", frame[0]);
            for end in 0..frame.len() {
                assert!(
                    !is_valid_image_upload(&frame[..end]),
                    "opcode {} accepted a frame truncated at {end}",
                    frame[0]
                );
            }
            let mut extra = frame;
            extra.push(0);
            assert!(!is_valid_image_upload(&extra));
        }
        for opcode in [Opcode::Chunk as u8, Opcode::AnimationChunk as u8] {
            for offset in [HEADER_BYTES, HEADER_BYTES + 4] {
                let mut invalid = chunk(1, 0, 4, opcode);
                invalid[offset..offset + 4].copy_from_slice(&(-1_i32).to_le_bytes());
                assert!(!is_valid_image_upload(&invalid));
            }
        }
        for (offset, value) in [
            (HEADER_BYTES + 1, -1_i32),
            (HEADER_BYTES + 5, 0),
            (HEADER_BYTES + 5, -1),
        ] {
            let mut invalid = animation.clone();
            invalid[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
            assert!(!is_valid_image_upload(&invalid));
        }
        assert!(!is_valid_image_upload(&spawn(1, 7, 0, 0.0)));
        assert!(!is_valid_image_upload(&spawn(1, 7, -1, 0.0)));
        for opcode in [
            5,
            Opcode::CacheState as u8,
            Opcode::CacheOffer as u8,
            Opcode::CacheRequest as u8,
            Opcode::Handover as u8,
            Opcode::Persistence as u8,
        ] {
            let mut control = vec![opcode];
            control.extend([1; 16]);
            assert!(!is_valid_image_upload(&control));
        }
    }

    #[test]
    fn cache_only_fetches_a_roster_for_broadcast_spawns_and_completed_stills() {
        for population in [8, 256, 1000] {
            for enabled in [false, true] {
                let mut config = config();
                config.image_cache_enabled = enabled;
                let mut cache = ImageCache::default();
                let calls = std::cell::Cell::new(0);
                let connected = || {
                    calls.set(calls.get() + 1);
                    (0..population).collect()
                };
                let peers = CachePeers {
                    connected: &connected,
                    animation_allowed: &|_| {
                        panic!("static images do not require animation eligibility")
                    },
                };
                cache.observe(7, &spawn(1, 7, 2, 0.0), &[], peers, true, &config);
                assert_eq!(calls.get(), usize::from(enabled));
                cache.observe(7, &transform(1, 2.0), &[], peers, true, &config);
                cache.observe(
                    7,
                    &chunk(1, 0, 4, Opcode::Chunk as u8),
                    &[],
                    peers,
                    true,
                    &config,
                );
                cache.observe(7, &spawn(2, 7, 2, 0.0), &[7], peers, true, &config);
                assert_eq!(calls.get(), usize::from(enabled));
                cache.observe(
                    7,
                    &chunk(1, 1, 4, Opcode::Chunk as u8),
                    &[],
                    peers,
                    true,
                    &config,
                );
                assert_eq!(calls.get(), 2 * usize::from(enabled));
            }
        }
    }

    fn assert_accounting(cache: &ImageCache) {
        let mut by_owner = HashMap::<u16, u64>::new();
        for image in cache.images.values() {
            let slots = image.chunks.len() + image.animation_chunks.len();
            let bytes = image.spawn.len()
                + image.transform.as_ref().map_or(0, Bytes::len)
                + image.animation_spawn.as_ref().map_or(0, Bytes::len)
                + slots * size_of::<Option<Bytes>>()
                + image
                    .chunks
                    .iter()
                    .chain(&image.animation_chunks)
                    .flatten()
                    .map(Bytes::len)
                    .sum::<usize>();
            assert_eq!(image.bytes, bytes as u64);
            *by_owner.entry(image.owner).or_default() += bytes as u64;
        }
        assert_eq!(cache.total_bytes(), by_owner.values().sum::<u64>());
        assert_eq!(cache.owner_bytes, by_owner);
    }

    fn observe(
        cache: &mut ImageCache,
        owner: u16,
        payload: &[u8],
        connected: &[u16],
        config: &ServerConfig,
    ) -> CacheEffects {
        let effects = cache.observe(
            owner,
            payload,
            &[],
            CachePeers {
                connected: &|| connected.to_vec(),
                animation_allowed: &|peer| connected.contains(&peer),
            },
            true,
            config,
        );
        assert_accounting(cache);
        effects
    }

    #[test]
    fn complete_image_offers_pose_header_and_request_replays_owner_stamped_order() {
        let config = config();
        let mut cache = ImageCache::default();
        cache.observe(
            7,
            &spawn(1, 7, 2, 12.5),
            &[7],
            CachePeers {
                connected: &|| vec![7, 9],
                animation_allowed: &|peer| [7, 9].contains(&peer),
            },
            true,
            &config,
        );
        observe(
            &mut cache,
            7,
            &chunk(1, 0, 4, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );
        let completed = observe(
            &mut cache,
            7,
            &chunk(1, 1, 4, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );
        assert_eq!(cache.servable_count(), 1);
        assert_eq!(completed.sends.len(), 2); // held notice + offer to peer 9
        assert_eq!(
            completed.sends[0].payload.snapshot()[0],
            Opcode::CacheState as u8
        );
        assert_eq!(
            completed.sends[1].payload.snapshot()[0],
            Opcode::CacheOffer as u8
        );
        assert_eq!(completed.sends[1].owner, 9);
        assert_eq!(
            f32::from_le_bytes(
                completed.sends[1].payload.snapshot()[41..45]
                    .try_into()
                    .unwrap()
            ),
            12.5
        );

        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([1; 16]);
        let replay = cache.request(9, &request, true, &config);
        assert_eq!(replay.len(), 3);
        assert!(replay
            .iter()
            .all(|send| send.owner == 7 && send.recipient == 9 && send.paced));
        assert_eq!(replay[0].payload.snapshot()[0], Opcode::Spawn as u8);
        assert_eq!(replay[1].payload.snapshot()[0], Opcode::Chunk as u8);
        assert_eq!(replay[2].payload.snapshot()[0], Opcode::Chunk as u8);
        assert!(cache.request(9, &request, true, &config).is_empty());
    }

    fn completed_image(cache: &mut ImageCache, id: u8, config: &ServerConfig) {
        cache.observe(
            7,
            &spawn(id, 7, 1, 1.0),
            &[7],
            CachePeers {
                connected: &|| vec![7, 9],
                animation_allowed: &|peer| [7, 9].contains(&peer),
            },
            true,
            config,
        );
        observe(
            cache,
            7,
            &chunk(id, 0, 128, Opcode::Chunk as u8),
            &[7, 9],
            config,
        );
    }

    fn persistence(enabled: bool) -> Vec<u8> {
        let mut body = vec![Opcode::Persistence as u8];
        body.extend([0; 16]);
        body.push(u8::from(enabled));
        body
    }

    #[test]
    fn handover_cancels_old_sender_replays_and_only_transfers_complete_cards() {
        let config = config();
        let mut cache = ImageCache::default();
        completed_image(&mut cache, 1, &config);
        let bytes = cache.total_bytes();
        observe(&mut cache, 7, &spawn(2, 7, 2, 0.0), &[7], &config);
        let request = [Opcode::CacheRequest as u8]
            .into_iter()
            .chain([1; 16])
            .collect::<Vec<_>>();
        assert!(cache.request(7, &request, true, &config).is_empty());
        let stale = cache.request(8, &request, true, &config);
        assert_eq!(stale.len(), 2);
        cache.set_persistence(7, &[7], &persistence(true));
        let handed = cache.remove_player(7, false).unwrap();
        assert_eq!(handed, vec![[1; 16]]);
        assert_eq!(cache.count(), 1);
        assert_eq!(cache.total_bytes(), bytes);
        assert!(stale.iter().all(|send| send.payload.read().is_none()));
        assert!(cache.request(8, &request, true, &config).is_empty());
        assert!(cache.offer_peer(9, &config).is_empty());
        assert_eq!(cache.bytes_held_for(7), bytes);
        assert_accounting(&cache);
        cache.finish_handover(7, Some(8), &handed);
        assert_accounting(&cache);
        assert_eq!(cache.bytes_held_for(7), 0);
        assert_eq!(cache.bytes_held_for(8), bytes);
        let inherited = cache.handover_sends(8, 8, &handed);
        assert_eq!(inherited.len(), 2);
        assert_eq!(inherited[0].payload.snapshot()[0], Opcode::CacheState as u8);
        assert_eq!(inherited[1].payload.snapshot()[0], Opcode::CacheOffer as u8);
        let replacement = cache.request(8, &request, true, &config);
        assert_eq!(replacement.len(), 2);
        assert!(replacement
            .iter()
            .all(|send| send.owner == 8 && send.recipient == 8 && send.paced));
        assert!(cache.request(8, &request, true, &config).is_empty());
        assert_eq!(
            cache.handover_sends(9, 8, &handed)[0].payload.snapshot()[0],
            Opcode::CacheOffer as u8
        );
        let replay = cache.request(9, &request, true, &config);
        assert_eq!(replay.len(), 2);
        assert!(replay.iter().all(|send| send.owner == 8));
        // Neither the successor nor a new connection reusing the old ID
        // inherits the original sharer's persistence choice.
        assert_eq!(cache.remove_player(8, false), None);
        assert_eq!(cache.total_bytes(), 0);
        completed_image(&mut cache, 3, &config);
        assert_eq!(cache.remove_player(7, false), None);
        assert!(!cache.has_shared(7));
    }

    #[test]
    fn handover_accounts_only_for_cards_still_owned_by_the_leaver() {
        let config = config();
        for successor in [Some(8), None] {
            let mut cache = ImageCache::default();
            completed_image(&mut cache, 1, &config);
            completed_image(&mut cache, 2, &config);
            observe(&mut cache, 8, &spawn(3, 8, 1, 0.0), &[8], &config);
            let prior_bytes = cache.bytes_held_for(8);
            let pending = cache.remove_player(7, true).unwrap();
            assert_accounting(&cache);

            // An eviction can free a card ID while the candidate's queue is full.
            cache.drop_image([1; 16], &mut CacheEffects::default());
            observe(&mut cache, 9, &spawn(1, 9, 1, 0.0), &[9], &config);
            let retained = cache.bytes_held_for(7);
            assert!(retained > 0);
            cache.finish_handover(7, successor, &pending);
            assert_accounting(&cache);
            assert_eq!(cache.bytes_held_for(7), 0);
            assert_eq!(cache.images[&[1; 16]].owner, 9);
            assert_eq!(
                cache.images.get(&[2; 16]).map(|image| image.owner),
                successor
            );
            assert_eq!(
                cache.bytes_held_for(8),
                prior_bytes + if successor.is_some() { retained } else { 0 }
            );
        }
    }

    #[test]
    fn extended_spawn_tracks_ownership_without_an_upload_exemption() {
        let mut cache = ImageCache::default();
        let config = config();
        let mut extended = spawn(1, 7, 1, 0.0);
        extended.push(42);
        assert!(!is_valid_image_upload(&extended));
        observe(&mut cache, 7, &extended, &[7], &config);
        observe(
            &mut cache,
            7,
            &chunk(1, 0, 4, Opcode::Chunk as u8),
            &[7],
            &config,
        );
        let ids = cache.remove_player(7, true).unwrap();
        assert_eq!(ids, vec![[1; 16]]);
        cache.finish_handover(7, None, &ids);
        assert_accounting(&cache);
        assert_eq!(cache.count(), 0);
        assert_eq!(cache.total_bytes(), 0);
    }

    #[test]
    fn handover_honors_media_settings_and_moderation_even_without_a_cache() {
        let mut cache = ImageCache::default();
        let mut config = config();
        config.image_cache_enabled = false;
        for (target, len) in [
            (&[][..], 18),
            (&[9], 18),
            (&[7, 7], 18),
            (&[7], 17),
            (&[7], 19),
        ] {
            let mut data = persistence(true);
            data.resize(len, 1);
            cache.set_persistence(7, target, &data);
            observe(&mut cache, 7, &spawn(1, 7, 1, 0.0), &[7], &config);
            assert_eq!(cache.remove_player(7, false), None);
        }
        for (opt_in, global, removed, remaining, transferred) in [
            (true, false, false, Some(9), true),
            (false, true, false, Some(9), true),
            (false, false, false, Some(9), false),
            (true, true, true, Some(9), false),
            (true, true, false, None, false),
        ] {
            cache.set_persistence(7, &[7], &persistence(true));
            if removed {
                cache.mark_removed(7);
            }
            cache.set_persistence(7, &[7], &persistence(opt_in));
            observe(&mut cache, 7, &spawn(1, 7, 1, 0.0), &[7], &config);
            assert!(cache.has_shared(7));
            if let Some(ids) = cache.remove_player(7, global) {
                assert!(ids.is_empty());
                cache.finish_handover(7, remaining, &ids);
            }
            assert_accounting(&cache);
            assert_eq!(cache.has_shared(9), transferred);
            assert_eq!(cache.total_bytes(), 0);
            cache.reset();
        }
    }

    #[test]
    fn queued_replays_are_canceled_on_despawn_eviction_reset_and_owner_departure() {
        let config = config();
        for removal in 0..4 {
            let mut cache = ImageCache::default();
            completed_image(&mut cache, 1, &config);
            let mut request = vec![Opcode::CacheRequest as u8];
            request.extend([1; 16]);
            let queued = cache.request(9, &request, false, &config);
            assert!(!queued.is_empty());
            let retained = queued[0].payload.clone();
            let chunk_buffer = queued[1].payload.read().as_ref().unwrap().clone();
            assert!(!chunk_buffer.is_unique());
            match removal {
                0 => {
                    let despawn = [Opcode::Despawn as u8]
                        .into_iter()
                        .chain([1; 16])
                        .collect::<Vec<_>>();
                    observe(&mut cache, 7, &despawn, &[7, 9], &config);
                }
                1 => {
                    cache.drop_image([1; 16], &mut CacheEffects::default());
                }
                2 => cache.reset(),
                _ => {
                    cache.remove_player(7, false);
                }
            }
            assert_accounting(&cache);
            assert_eq!(retained.len(), 0);
            assert!(retained.read().is_none());
            assert!(queued.iter().all(|send| send.payload.read().is_none()));
            assert!(
                chunk_buffer.is_unique(),
                "canceled queues must release the cache's chunk buffer"
            );
        }
    }

    #[test]
    fn replay_registration_prunes_expired_entries() {
        let config = config();
        let mut cache = ImageCache::default();
        completed_image(&mut cache, 1, &config);
        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([1; 16]);
        drop(cache.request(9, &request, false, &config));
        assert_eq!(cache.images[&[1; 16]].replay_payloads.len(), 2);
        // A distinct delivered peer allows another request and prunes the previous weak handles.
        drop(cache.request(8, &request, false, &config));
        assert_eq!(cache.images[&[1; 16]].replay_payloads.len(), 2);
    }

    #[test]
    fn slow_download_churn_releases_evicted_buffers_and_invalidates_taken_batches() {
        use crate::image_share::governor::{ImageBandwidthGovernor, PendingPayload};
        let mut config = config();
        config.image_cache_max_megabytes = 1;
        config.image_cache_minimum_per_owner_megabytes = 0;
        config.image_share_download_megabits_per_second = 1;
        let mut cache = ImageCache::default();
        let governor = ImageBandwidthGovernor::<()>::default();
        let now = std::time::Instant::now();
        let mut taken = Vec::new();
        for id in 1..=12 {
            observe(&mut cache, 7, &spawn(id, 7, 1, 0.0), &[7], &config);
            observe(
                &mut cache,
                7,
                &chunk(id, 0, 300_000, Opcode::Chunk as u8),
                &[7],
                &config,
            );
            let request = [Opcode::CacheRequest as u8]
                .into_iter()
                .chain([id; 16])
                .collect::<Vec<_>>();
            let sends = cache.request(9, &request, false, &config);
            assert_eq!(sends.len(), 2);
            governor.enqueue_replay(
                9,
                (),
                sends
                    .into_iter()
                    .map(|send| PendingPayload {
                        owner: send.owner,
                        payload: send.payload,
                    })
                    .collect(),
                &config,
                now,
            );
            if id == 1 {
                taken = governor.pump(&config, now);
            }
            // The slow recipient stays in debt while uploads replace the cache.
            // Its queued buffers may only refer to the currently retained images.
            assert!(governor.queued_replay_bytes() <= cache.total_bytes() as usize);
            assert!(cache.total_bytes() <= 1024 * 1024);
        }
        assert!(taken
            .iter()
            .flat_map(|(_, payloads)| payloads)
            .all(|pending| pending.payload.read().is_none()));
        cache.remove_player(7, false);
        assert_eq!(governor.queued_replay_bytes(), 0);
        assert!(governor.pump(&config, now).is_empty());
        // Reusing the owner and image IDs does not revive the old lifetime handles.
        completed_image(&mut cache, 1, &config);
        assert!(taken
            .iter()
            .flat_map(|(_, payloads)| payloads)
            .all(|pending| pending.payload.read().is_none()));
    }

    #[test]
    fn another_players_pickup_motion_updates_the_cached_world_pose() {
        let config = config();
        let mut cache = ImageCache::default();
        completed_image(&mut cache, 1, &config);
        observe(&mut cache, 9, &transform(1, 25.0), &[7, 9], &config);
        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([1; 16]);
        let replay = cache.request(8, &request, false, &config);
        assert_eq!(
            f32::from_le_bytes(replay[0].payload.snapshot()[41..45].try_into().unwrap()),
            25.0
        );
        assert_eq!(replay[1].payload.snapshot()[0], Opcode::Transform as u8);
        assert!(replay.iter().all(|send| send.owner == 7));
    }

    #[test]
    fn targeted_share_does_not_reoffer_existing_recipient_and_despawn_requires_owner() {
        let config = config();
        let mut cache = ImageCache::default();
        cache.observe(
            7,
            &spawn(2, 7, 1, 0.0),
            &[9],
            CachePeers {
                connected: &|| vec![7, 9, 11],
                animation_allowed: &|peer| [7, 9, 11].contains(&peer),
            },
            true,
            &config,
        );
        let done = observe(
            &mut cache,
            7,
            &chunk(2, 0, 2, Opcode::Chunk as u8),
            &[7, 9, 11],
            &config,
        );
        assert_eq!(
            done.sends
                .iter()
                .filter(|send| send.payload.snapshot()[0] == Opcode::CacheOffer as u8)
                .count(),
            1
        );
        assert_eq!(
            done.sends
                .iter()
                .find(|send| send.payload.snapshot()[0] == Opcode::CacheOffer as u8)
                .unwrap()
                .recipient,
            11
        );
        let wrong_owner = observe(
            &mut cache,
            11,
            &[Opcode::Despawn as u8]
                .into_iter()
                .chain([2; 16])
                .collect::<Vec<_>>(),
            &[],
            &config,
        );
        assert_eq!(cache.count(), 1);
        assert!(wrong_owner.sends.is_empty());
        observe(
            &mut cache,
            7,
            &[Opcode::Despawn as u8]
                .into_iter()
                .chain([2; 16])
                .collect::<Vec<_>>(),
            &[],
            &config,
        );
        assert_eq!(cache.count(), 0);
    }

    #[test]
    fn incomplete_and_unbounded_chunk_headers_are_not_served_or_allocated() {
        let mut config = config();
        config.image_cache_max_megabytes = 1;
        let mut cache = ImageCache::default();
        observe(&mut cache, 7, &spawn(3, 7, 100_000_000, 0.0), &[], &config);
        assert_eq!(cache.count(), 0);

        observe(&mut cache, 7, &spawn(4, 7, 2, 0.0), &[], &config);
        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([4; 16]);
        assert!(cache.request(9, &request, true, &config).is_empty());
    }

    #[test]
    fn animation_waits_for_complete_still_and_is_sent_once_after_unlock() {
        let config = config();
        let mut cache = ImageCache::default();
        observe(&mut cache, 7, &spawn(5, 7, 1, 0.0), &[], &config);
        let mut anim = vec![Opcode::AnimationSpawn as u8];
        anim.extend([5; 16]);
        anim.push(2);
        anim.extend_from_slice(&4_i32.to_le_bytes());
        anim.extend_from_slice(&1_i32.to_le_bytes());
        anim.extend_from_slice(&0_i64.to_le_bytes());
        observe(&mut cache, 7, &anim, &[], &config);
        observe(
            &mut cache,
            7,
            &chunk(5, 0, 4, Opcode::AnimationChunk as u8),
            &[],
            &config,
        );
        observe(
            &mut cache,
            7,
            &chunk(5, 0, 4, Opcode::Chunk as u8),
            &[],
            &config,
        );
        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([5; 16]);
        assert_eq!(cache.request(9, &request, false, &config).len(), 2);
        let resumed = cache.resume_animations(&[9], &config);
        assert_eq!(resumed.len(), 2);
        assert_eq!(
            resumed[0].payload.snapshot()[0],
            Opcode::AnimationSpawn as u8
        );
        assert_eq!(
            resumed[1].payload.snapshot()[0],
            Opcode::AnimationChunk as u8
        );
        assert!(cache.resume_animations(&[9], &config).is_empty());
    }

    #[test]
    fn owner_disconnect_releases_its_bytes_and_peer_delivery_marks() {
        let config = config();
        let mut cache = ImageCache::default();
        observe(&mut cache, 7, &spawn(6, 7, 1, 0.0), &[], &config);
        observe(
            &mut cache,
            7,
            &chunk(6, 0, 8, Opcode::Chunk as u8),
            &[],
            &config,
        );
        assert!(cache.total_bytes() > 0);
        assert_eq!(cache.remove_player(7, false), None);
        assert_eq!(cache.total_bytes(), 0);
        assert_eq!(cache.count(), 0);
        assert_accounting(&cache);
    }

    #[test]
    fn transform_replaces_offer_pose_and_precedes_chunks_on_replay() {
        let config = config();
        let mut cache = ImageCache::default();
        observe(&mut cache, 7, &spawn(8, 7, 1, 1.0), &[7], &config);
        observe(&mut cache, 7, &transform(8, 42.25), &[7], &config);
        let completed = observe(
            &mut cache,
            7,
            &chunk(8, 0, 3, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );
        let offer = completed
            .sends
            .iter()
            .find(|send| send.payload.snapshot()[0] == Opcode::CacheOffer as u8)
            .unwrap();
        assert_eq!(
            f32::from_le_bytes(offer.payload.snapshot()[41..45].try_into().unwrap()),
            42.25
        );

        let mut request = vec![Opcode::CacheRequest as u8];
        request.extend([8; 16]);
        let replay = cache.request(9, &request, false, &config);
        assert_eq!(replay.len(), 3);
        assert_eq!(replay[0].payload.snapshot()[0], Opcode::Spawn as u8);
        assert_eq!(
            f32::from_le_bytes(replay[0].payload.snapshot()[41..45].try_into().unwrap()),
            42.25
        );
        assert_eq!(replay[1].payload.snapshot()[0], Opcode::Transform as u8);
        assert_eq!(
            f32::from_le_bytes(replay[1].payload.snapshot()[17..21].try_into().unwrap()),
            42.25
        );
        assert_eq!(replay[2].payload.snapshot()[0], Opcode::Chunk as u8);
    }

    #[test]
    fn per_owner_budget_evicts_that_owners_oldest_image_without_evicting_neighbor() {
        let mut config = config();
        config.image_cache_max_megabytes = 1;
        config.image_cache_minimum_per_owner_megabytes = 0;
        let mut cache = ImageCache::default();

        observe(&mut cache, 7, &spawn(10, 7, 1, 0.0), &[7, 9], &config);
        observe(
            &mut cache,
            7,
            &chunk(10, 0, 400_000, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );
        observe(&mut cache, 9, &spawn(11, 9, 1, 0.0), &[7, 9], &config);
        observe(
            &mut cache,
            9,
            &chunk(11, 0, 400_000, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );
        observe(&mut cache, 7, &spawn(12, 7, 1, 0.0), &[7, 9], &config);
        let replacement = observe(
            &mut cache,
            7,
            &chunk(12, 0, 200_000, Opcode::Chunk as u8),
            &[7, 9],
            &config,
        );

        assert_eq!(cache.count(), 2);
        assert_eq!(cache.servable_count(), 2);
        assert!(cache.bytes_held_for(7) < 300_000);
        assert!(cache.bytes_held_for(9) > 400_000);
        assert!(replacement.sends.iter().any(|send| {
            send.payload.snapshot()[0] == Opcode::CacheState as u8
                && send.payload.snapshot().last() == Some(&0)
        }));
    }

    #[test]
    fn global_cap_evicts_the_oldest_image_of_the_heaviest_owner() {
        let config = ServerConfig {
            image_cache_max_megabytes: 1,
            image_cache_minimum_per_owner_megabytes: 1,
            ..config()
        };
        let mut cache = ImageCache::default();
        for (id, owner, bytes) in [
            (1, 9, 300_000),
            (2, 7, 200_000),
            (3, 7, 400_000),
            (4, 8, 250_000),
        ] {
            observe(&mut cache, owner, &spawn(id, owner, 1, 0.0), &[], &config);
            observe(
                &mut cache,
                owner,
                &chunk(id, 0, bytes, Opcode::Chunk as u8),
                &[],
                &config,
            );
        }
        assert_eq!(cache.servable_count(), 3);
        assert!(!cache.images.contains_key(&[2; 16]));
        assert_eq!(cache.owner_bytes.len(), 3);
    }

    #[test]
    fn owner_totals_track_replacements_failed_reservations_and_last_image_removal() {
        let config = ServerConfig {
            image_cache_max_megabytes: 1,
            image_cache_minimum_per_owner_megabytes: 0,
            ..config()
        };
        let mut cache = ImageCache::default();
        completed_image(&mut cache, 1, &config);
        observe(&mut cache, 7, &spawn(2, 7, 2, 0.0), &[], &config);
        observe(&mut cache, 9, &spawn(3, 9, 1, 0.0), &[], &config);
        observe(&mut cache, 9, &transform(2, 1.0), &[], &config);
        let before = cache.total_bytes();
        observe(&mut cache, 9, &transform(2, 2.0), &[], &config);
        observe(
            &mut cache,
            7,
            &chunk(2, 0, 600_000, Opcode::Chunk as u8),
            &[],
            &config,
        );
        assert_eq!(cache.total_bytes(), before);

        // The last chunk cannot fit even after evicting the other image of owner 7.
        observe(
            &mut cache,
            7,
            &chunk(2, 0, 400_000, Opcode::Chunk as u8),
            &[],
            &config,
        );
        observe(
            &mut cache,
            7,
            &chunk(2, 1, 200_000, Opcode::Chunk as u8),
            &[],
            &config,
        );
        assert!(!cache.images.contains_key(&[1; 16]));
        assert_eq!(cache.images[&[2; 16]].chunks_held, 1);
        cache.remove_player(9, false);
        assert_accounting(&cache);
        assert_eq!(cache.owner_bytes.len(), 1);

        // The remaining owner can now use the full cap.
        observe(
            &mut cache,
            7,
            &chunk(2, 1, 200_000, Opcode::Chunk as u8),
            &[],
            &config,
        );
        assert_eq!(cache.servable_count(), 1);
        cache.reset();
        assert_accounting(&cache);
    }

    #[test]
    fn every_truncated_spawn_prefix_and_malformed_owner_length_is_safe() {
        let config = config();
        let mut cache = ImageCache::default();
        let valid = spawn(14, 7, 1, 0.0);
        for end in 0..valid.len() {
            let _ = observe(&mut cache, 7, &valid[..end], &[], &config);
        }
        assert_eq!(cache.count(), 0);

        let mut malformed = valid;
        malformed[19] = 0xff;
        assert!(observe(&mut cache, 7, &malformed, &[], &config)
            .sends
            .is_empty());
        assert_eq!(cache.count(), 0);
    }
}
