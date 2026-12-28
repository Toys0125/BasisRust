//! Per-tick bundle identity, bounded cache admission and MTU-aware packet packing.

use super::{
    bundle_codec::TickBundleCodec, AvatarSyncConfig, BsrProfiler, BytePool, OutboundAvatarSend,
    PeerFrame,
};
use anyhow::Result;
use basis_protocol::{
    avatar::{
        try_encode_avatar_bundle_slices_with_compression, AvatarBundleCompression,
        AvatarBundleSlice, BitQuality, EncodedAvatarBundle, AVATAR_BUNDLE_DICTIONARY_GENERATION,
    },
    channels,
};
use basis_transport::PeerId;
use bytes::Bytes;
use dashmap::DashMap;
use std::{
    borrow::Borrow,
    hash::{Hash, Hasher},
    ops::Range,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    time::Instant,
};

pub(super) const AVATAR_BUNDLE_WIRE_BUDGET_BYTES: usize = 1100;
// Match LiteNetLib's 32-byte datagram headroom plus the three-byte bundle header.
const AVATAR_BUNDLE_MTU_HEADROOM_BYTES: usize = 35;
const AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES: usize = 1200;
pub(super) const AVATAR_BUNDLE_INITIAL_RATIO: f32 = 0.60;
const AVATAR_BUNDLE_MIN_RATIO: f32 = 0.05;
const AVATAR_BUNDLE_MAX_RATIO: f32 = 0.95;

#[inline]
pub(super) fn bundle_wire_budget(mtu: usize) -> usize {
    let available = mtu.saturating_sub(AVATAR_BUNDLE_MTU_HEADROOM_BYTES);
    if mtu > AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES {
        available
    } else {
        available.min(AVATAR_BUNDLE_WIRE_BUDGET_BYTES)
    }
}

#[derive(Debug, Clone)]
pub(super) struct BundleAvatarSend<'a> {
    pub(super) sender_id: PeerId,
    pub(super) original_channel: u8,
    pub(super) payload: &'a Bytes,
    pub(super) interval_offset: usize,
    pub(super) interval_byte: u8,
}

const MAX_BUNDLE_CACHE_ENTRIES_PER_TICK: usize = 4096;
const MAX_BUNDLE_CACHE_BYTES_PER_TICK: usize = 16 * 1024 * 1024;

#[derive(Debug, Hash, PartialEq, Eq)]
struct BundleCacheItemIdentity {
    backing_address: usize,
    payload_len: usize,
    channel: u8,
    patch_offset: usize,
    patch_byte: u8,
}

#[derive(Debug, PartialEq, Eq)]
struct BundleCacheLookup {
    flags: u8,
    zstd_level: i32,
    raw_len: usize,
    items: Vec<BundleCacheItemIdentity>,
    fingerprint: u64,
}

impl Hash for BundleCacheLookup {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // The map retains its randomized hasher, but only hashes this compact
        // fingerprint. Full equality still checks every item and codec field.
        state.write_u64(self.fingerprint);
    }
}

struct BundleCacheKey {
    lookup: BundleCacheLookup,
    // Retain immutable backing allocations for the full cache lifetime so an address
    // cannot be reused for different payload bytes during this tick.
    _owners: Vec<Bytes>,
}

impl Borrow<BundleCacheLookup> for BundleCacheKey {
    fn borrow(&self) -> &BundleCacheLookup {
        &self.lookup
    }
}

impl Hash for BundleCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.lookup.hash(state);
    }
}

impl PartialEq for BundleCacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.lookup == other.lookup
    }
}

impl Eq for BundleCacheKey {}

impl BundleCacheLookup {
    fn new(items: &[BundleAvatarSend<'_>], compression: AvatarBundleCompression) -> Self {
        let mut channel_counts = [0u8; 256];
        let mut raw_len = 0usize;
        let mut identities = Vec::with_capacity(items.len());
        let mut fingerprint = rustc_hash::FxHasher::default();
        for item in items {
            let count = &mut channel_counts[item.original_channel as usize];
            if *count == 0 {
                raw_len += 2; // Channel and group size headers, once per group of 255.
            }
            *count = if *count == u8::MAX - 1 { 0 } else { *count + 1 };
            raw_len += 2 + item.payload.len(); // Item size and patched payload.
            let identity = BundleCacheItemIdentity {
                backing_address: item.payload.as_ptr() as usize,
                payload_len: item.payload.len(),
                channel: item.original_channel,
                patch_offset: item.interval_offset,
                patch_byte: item.interval_byte,
            };
            identity.hash(&mut fingerprint);
            identities.push(identity);
        }
        let (flags, zstd_level) = match compression {
            AvatarBundleCompression::Lz4 => (0, 0),
            AvatarBundleCompression::ZstdDictionary { level } => {
                (1 | (AVATAR_BUNDLE_DICTIONARY_GENERATION << 3), level)
            }
        };
        flags.hash(&mut fingerprint);
        zstd_level.hash(&mut fingerprint);
        raw_len.hash(&mut fingerprint);
        identities.len().hash(&mut fingerprint);
        Self {
            flags,
            zstd_level,
            raw_len,
            items: identities,
            fingerprint: fingerprint.finish(),
        }
    }

    fn admission_charge(&self) -> usize {
        // A successful encoded raw payload is at most u16::MAX bytes. Charge twice
        // that size for either codec's output plus the key's two item vectors and
        // generous map/cell overhead. Bytes owners share their backing allocations.
        self.raw_len
            .saturating_mul(2)
            .saturating_add(self.items.len().saturating_mul(
                std::mem::size_of::<BundleCacheItemIdentity>() + std::mem::size_of::<Bytes>(),
            ))
            .saturating_add(512)
    }
}

struct CachedAvatarBundle {
    bytes: Bytes,
    raw_len: usize,
    compressed_len: usize,
}

impl From<EncodedAvatarBundle> for CachedAvatarBundle {
    fn from(encoded: EncodedAvatarBundle) -> Self {
        Self {
            bytes: Bytes::from(encoded.bytes),
            raw_len: encoded.raw_len,
            compressed_len: encoded.compressed_len,
        }
    }
}

#[derive(Default)]
struct BundleCacheCell {
    encoded: OnceLock<CachedAvatarBundle>,
    build_lock: parking_lot::Mutex<()>,
}

impl BundleCacheCell {
    fn get_or_encode(
        &self,
        encode: impl FnOnce() -> Result<EncodedAvatarBundle>,
    ) -> Result<(&CachedAvatarBundle, u64)> {
        if let Some(encoded) = self.encoded.get() {
            return Ok((encoded, 0));
        }
        let _guard = self.build_lock.lock();
        if let Some(encoded) = self.encoded.get() {
            return Ok((encoded, 0));
        }
        let started = Instant::now();
        let encoded = encode()?;
        let micros = started.elapsed().as_micros() as u64;
        let _ = self.encoded.set(encoded.into());
        Ok((
            self.encoded.get().expect("encoded under build lock"),
            micros,
        ))
    }
}

pub(super) const RECEIVER_COHORT_SIZE: usize = 16;

pub(super) fn peers_are_colocated(peers: &[PeerFrame], high_distance_sq: f32) -> bool {
    let mut low = [f32::INFINITY; 3];
    let mut high = [f32::NEG_INFINITY; 3];
    for (_, state) in peers.iter() {
        for axis in 0..3 {
            let value = state.position[axis];
            if !value.is_finite() {
                return false;
            }
            low[axis] = low[axis].min(value);
            high[axis] = high[axis].max(value);
        }
    }
    let span: [f32; 3] = std::array::from_fn(|i| high[i] - low[i]);
    span.iter().map(|v| v * v).sum::<f32>() <= high_distance_sq
}

pub(super) struct AvatarBundleCache {
    large_room: bool,
    codec: TickBundleCodec,
    prefer_full: [[OnceLock<bool>; 2]; 4],
    entries: DashMap<BundleCacheKey, Arc<BundleCacheCell>>,
    reserved_entries: AtomicUsize,
    reserved_bytes: AtomicUsize,
    entry_limit: usize,
    byte_limit: usize,
}

impl Default for AvatarBundleCache {
    fn default() -> Self {
        Self {
            large_room: false,
            codec: TickBundleCodec::default(),
            prefer_full: Default::default(),
            entries: DashMap::new(),
            reserved_entries: AtomicUsize::new(0),
            reserved_bytes: AtomicUsize::new(0),
            entry_limit: MAX_BUNDLE_CACHE_ENTRIES_PER_TICK,
            byte_limit: MAX_BUNDLE_CACHE_BYTES_PER_TICK,
        }
    }
}

impl AvatarBundleCache {
    pub(super) fn for_tick(codec: TickBundleCodec, large_room: bool) -> Self {
        Self {
            codec,
            large_room,
            ..Self::default()
        }
    }

    fn reserve(&self, charge: usize) -> bool {
        if self
            .reserved_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(charge)
                    .filter(|total| *total <= self.byte_limit)
            })
            .is_err()
        {
            return false;
        }
        if self
            .reserved_entries
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < self.entry_limit).then_some(count + 1)
            })
            .is_err()
        {
            self.reserved_bytes.fetch_sub(charge, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn cell_for(
        &self,
        items: &[BundleAvatarSend<'_>],
        compression: AvatarBundleCompression,
    ) -> Option<Arc<BundleCacheCell>> {
        // Colocated cohorts already share each encode. Spread-out large rooms
        // have too few identical chunks to justify a per-bundle lookup.
        if self.large_room {
            return None;
        }
        let lookup = BundleCacheLookup::new(items, compression);
        if let Some(cell) = self.entries.get(&lookup) {
            return Some(Arc::clone(cell.value()));
        }
        let charge = lookup.admission_charge();
        if !self.reserve(charge) {
            return None;
        }
        let key = BundleCacheKey {
            lookup,
            _owners: items
                .iter()
                .map(|item| Bytes::clone(item.payload))
                .collect(),
        };
        match self.entries.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(entry) => {
                self.reserved_entries.fetch_sub(1, Ordering::Relaxed);
                self.reserved_bytes.fetch_sub(charge, Ordering::Relaxed);
                Some(Arc::clone(entry.get()))
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                let cell = Arc::new(BundleCacheCell::default());
                entry.insert(Arc::clone(&cell));
                Some(cell)
            }
        }
    }
}

impl AvatarBundleCache {
    // Full and delta bundles have different wire layouts. In a dense room, transposing
    // variable-length script data can make deltas more expensive even when each
    // uncompressed delta is shorter. Estimate both encodings on the same sender frames.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prefer_full_poses(
        &self,
        peers: &[PeerFrame],
        config: &AvatarSyncConfig,
        now_ms: u64,
        quality: BitQuality,
        has_extras: bool,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> bool {
        *self.prefer_full[quality as usize][usize::from(has_extras)].get_or_init(|| {
            let codec = &self.codec;
            if peers.len() < 64
                || !config.enable_delta_compression
                || !config.enable_bundle_compression
            {
                return false;
            }
            let mut full = Vec::with_capacity(16);
            let mut delta = Vec::with_capacity(16);
            let start = now_ms as usize % peers.len();
            for step in 0..64 {
                let (_, state) = &peers[(start + step * peers.len() / 64) % peers.len()];
                if state.current_is_keyframe() {
                    continue;
                }
                let Some(frame) = state.current_quality(quality, pool, profiler) else {
                    continue;
                };
                if frame.additional_data.is_empty() == has_extras {
                    continue;
                }
                let Some(change) = state.delta_quality(quality, pool, profiler) else {
                    continue;
                };
                let (channel, pose, diff) = if state.small_id {
                    (frame.channel_small, &frame.bytes_small, &change.bytes_small)
                } else {
                    (frame.channel_large, &frame.bytes_large, &change.bytes_large)
                };
                // Oversized samples would measure an encoding that cannot be emitted as
                // a normal bundle. Keep sampling work bounded independently of script data.
                if pose.len().max(diff.len()) > AVATAR_BUNDLE_WIRE_BUDGET_BYTES {
                    continue;
                }
                full.push(AvatarBundleSlice {
                    original_channel: channel,
                    payload: pose,
                    interval_patch: None,
                });
                delta.push(AvatarBundleSlice {
                    original_channel: channels::DELTA_AVATAR,
                    payload: diff,
                    interval_patch: None,
                });
                if full.len() == 16 {
                    break;
                }
            }
            if full.len() < config.bundle_min_messages.max(8) {
                return false;
            }
            if full.iter().map(|item| item.payload.len()).sum::<usize>() < config.bundle_min_bytes
                || delta.iter().map(|item| item.payload.len()).sum::<usize>()
                    < config.bundle_min_bytes
            {
                return false;
            }
            prefer_encoded_full_bundle(
                &full,
                &delta,
                codec.selected_codec(config, false),
                codec.selected_codec(config, true),
            )
        })
    }
}

fn prefer_encoded_full_bundle(
    full: &[AvatarBundleSlice<'_>],
    delta: &[AvatarBundleSlice<'_>],
    full_codec: AvatarBundleCompression,
    delta_codec: AvatarBundleCompression,
) -> bool {
    let size = |items: &[AvatarBundleSlice<'_>], compression| {
        try_encode_avatar_bundle_slices_with_compression(items, compression)
            .ok()
            .map(|v| v.bytes.len())
    };
    matches!((size(full, full_codec), size(delta, delta_codec)),
        // At similar wire sizes, prefer contiguous full-frame copies to
        // transposing each receiver's delta bodies byte by byte.
        (Some(f), Some(d)) if f * 100 <= d * 105)
}

pub(super) fn emit_greedy_avatar_bundles<'a>(
    direct: &mut Vec<OutboundAvatarSend<'a>>,
    bundle: &[BundleAvatarSend<'a>],
    bundle_ratio: &mut f32,
    profiler: &BsrProfiler,
    config: &AvatarSyncConfig,
    bundle_cache: &AvatarBundleCache,
    wire_budget: usize,
) {
    if bundle.is_empty() {
        return;
    }

    let mut cursor = 0usize;
    let count = bundle.len();
    let mut slice_scratch = Vec::with_capacity(count.min(96));
    while count - cursor >= config.bundle_min_messages.max(1) {
        let target_raw = ((wire_budget as f32 * 0.95) / valid_bundle_ratio(*bundle_ratio)) as usize;
        let mut end = pick_bundle_chunk_end(bundle, cursor, count, target_raw);
        let mut weight = 0.3;
        loop {
            if end - cursor < config.bundle_min_messages.max(1)
                || bundle_range_raw_len(bundle, cursor, end) < config.bundle_min_bytes
            {
                // An individual large or poorly compressible item must not prevent
                // the remaining senders from being bundled.
                let item = &bundle[cursor];
                direct.push(OutboundAvatarSend::Borrowed {
                    sender_id: Some(item.sender_id),
                    channel: item.original_channel,
                    payload: item.payload,
                    patch: Some((item.interval_offset, item.interval_byte)),
                });
                profiler.add_bundle_tail_uncompressed(1);
                cursor += 1;
                break;
            }
            match try_emit_bundle_range(
                direct,
                bundle,
                cursor..end,
                profiler,
                config,
                bundle_cache,
                wire_budget,
                &mut slice_scratch,
            ) {
                Ok(BundleEmit::Emitted {
                    raw_len,
                    compressed_len,
                }) => {
                    update_bundle_ratio(bundle_ratio, compressed_len, raw_len, weight);
                    cursor = end;
                    break;
                }
                Ok(BundleEmit::Overshot {
                    raw_len,
                    compressed_len,
                }) => {
                    update_bundle_ratio(bundle_ratio, compressed_len, raw_len, 0.7);
                    let observed = compressed_len as f32 / raw_len.max(1) as f32;
                    let retry_raw = (wire_budget as f32 * 0.92 / observed) as usize;
                    let retry_end = pick_bundle_chunk_end(bundle, cursor, end, retry_raw);
                    // Bound failed attempts even when the size estimate barely changes.
                    end = retry_end.min(cursor + (end - cursor) * 3 / 4);
                    profiler.add_bundle_retry();
                    weight = 0.5;
                }
                Err(_) => {
                    profiler.add_bundle_fallback();
                    end = cursor;
                }
            }
        }
    }

    if cursor < count {
        profiler.add_bundle_tail_uncompressed((count - cursor) as u64);
    }
    direct.extend(
        bundle[cursor..]
            .iter()
            .map(|item| OutboundAvatarSend::Borrowed {
                sender_id: Some(item.sender_id),
                channel: item.original_channel,
                payload: item.payload,
                patch: Some((item.interval_offset, item.interval_byte)),
            }),
    );
}

enum BundleEmit {
    Emitted {
        raw_len: usize,
        compressed_len: usize,
    },
    Overshot {
        raw_len: usize,
        compressed_len: usize,
    },
}

#[allow(clippy::too_many_arguments)]
fn try_emit_bundle_range<'a>(
    direct: &mut Vec<OutboundAvatarSend<'a>>,
    bundle: &[BundleAvatarSend<'a>],
    range: Range<usize>,
    profiler: &BsrProfiler,
    config: &AvatarSyncConfig,
    bundle_cache: &AvatarBundleCache,
    wire_budget: usize,
    slices: &mut Vec<AvatarBundleSlice<'a>>,
) -> Result<BundleEmit> {
    let delta_only = bundle[range.clone()]
        .iter()
        .all(|item| item.original_channel == channels::DELTA_AVATAR);
    let compression = bundle_cache.codec.selected_codec(config, delta_only);
    let cell = bundle_cache.cell_for(&bundle[range.clone()], compression);
    let mut encode = || {
        // Cache hits already own the encoded bytes. Only construct the borrowed
        // encoder input when this caller actually needs to encode a bundle.
        slices.clear();
        slices.extend(bundle[range.clone()].iter().map(|item| AvatarBundleSlice {
            original_channel: item.original_channel,
            payload: item.payload,
            interval_patch: Some((item.interval_offset, item.interval_byte)),
        }));
        bundle_cache.codec.encode(
            slices,
            compression,
            config,
            delta_only,
            range.start == 0,
            wire_budget,
        )
    };
    let (encoded, deflate_micros);
    let uncached;
    if let Some(cell) = &cell {
        (encoded, deflate_micros) = cell.get_or_encode(encode)?;
    } else {
        let started = Instant::now();
        uncached = CachedAvatarBundle::from(encode()?);
        deflate_micros = started.elapsed().as_micros() as u64;
        encoded = &uncached;
    }
    let compressed_len = encoded.compressed_len;
    if encoded.bytes.len() > wire_budget {
        return Ok(BundleEmit::Overshot {
            raw_len: encoded.raw_len,
            compressed_len,
        });
    }
    direct.push(OutboundAvatarSend::Owned {
        sender_id: None,
        channel: channels::COMPRESSED_AVATAR_BUNDLE,
        payload: encoded.bytes.clone(),
        patch: None,
    });
    profiler.add_bundle_emitted(
        range.len() as u64,
        encoded.raw_len as u64,
        compressed_len as u64,
        deflate_micros,
        matches!(compression, AvatarBundleCompression::ZstdDictionary { .. }),
    );
    Ok(BundleEmit::Emitted {
        raw_len: encoded.raw_len,
        compressed_len,
    })
}

fn pick_bundle_chunk_end(
    bundle: &[BundleAvatarSend<'_>],
    cursor: usize,
    hard_end: usize,
    target_raw: usize,
) -> usize {
    let mut chunk_end = cursor;
    let mut raw_accum = 0usize;
    while chunk_end < hard_end {
        let entry_size = 3 + bundle[chunk_end].payload.len();
        if chunk_end > cursor && raw_accum + entry_size > target_raw {
            break;
        }
        raw_accum += entry_size;
        chunk_end += 1;
    }
    chunk_end
}

fn bundle_range_raw_len(bundle: &[BundleAvatarSend<'_>], start: usize, end: usize) -> usize {
    bundle[start..end]
        .iter()
        .map(|item| 3 + item.payload.len())
        .sum()
}

fn valid_bundle_ratio(ratio: f32) -> f32 {
    if (AVATAR_BUNDLE_MIN_RATIO..=AVATAR_BUNDLE_MAX_RATIO).contains(&ratio) {
        ratio
    } else {
        AVATAR_BUNDLE_INITIAL_RATIO
    }
}

fn update_bundle_ratio(
    ratio: &mut f32,
    compressed_len: usize,
    raw_len: usize,
    observed_weight: f32,
) {
    if raw_len == 0 {
        return;
    }
    let observed = (compressed_len as f32 / raw_len as f32)
        .clamp(AVATAR_BUNDLE_MIN_RATIO, AVATAR_BUNDLE_MAX_RATIO);
    *ratio = (*ratio * (1.0 - observed_weight) + observed * observed_weight)
        .clamp(AVATAR_BUNDLE_MIN_RATIO, AVATAR_BUNDLE_MAX_RATIO);
}

#[cfg(test)]
mod tests;
