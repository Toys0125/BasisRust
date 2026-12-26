//! Avatar ingestion, receiver scheduling, frame selection and transport flush.
//!
//! A tick borrows one sorted snapshot of immutable frames. Receiver rows are
//! independently locked, and membership is checked again after encoding so a
//! replacement player cannot inherit another session's frames or baselines.

mod bundle_codec;
mod runtime;
mod send_workers;

use self::bundle_codec::TickBundleCodec;
use self::runtime::AvatarRuntimeConfig;
pub use self::runtime::AvatarSyncConfig;
pub(crate) use self::runtime::DEFAULT_RECEIVER_FLUSH_LANES;
pub use self::send_workers::{SendWorkerStats, WORKERS_PER_SOCKET};
use anyhow::Result;
use basis_protocol::{
    avatar::{
        read_position, repack_high_to_lower_into, try_encode_avatar_bundle_slices_with_compression,
        AvatarBundleCompression, AvatarBundleSlice, BitQuality, EncodedAvatarBundle,
        AVATAR_BUNDLE_DICTIONARY_GENERATION,
    },
    avatar_delta::build_delta_into,
    channels,
};
use basis_transport::{PeerId, TransportHandle, UnreliablePacket};
use bytes::Bytes;
use dashmap::DashMap;
use rayon::prelude::*;
use std::{
    borrow::Borrow,
    collections::HashMap,
    env,
    hash::{BuildHasherDefault, Hash, Hasher},
    ops::Range,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tracing::warn;

use crate::gpu_distance::{
    distance_sq_position, DistanceOffload, DistancePeer, DistanceRow, GpuDistanceStats,
    OffloadSettings, ReductionDecision, ReductionPolicy,
};
use crate::p2p::pack_pair;

const DISTANCE_UPDATE_INTERVAL_MS: u64 = 500;
const AVATAR_TICK_INTERVAL_MS: u64 = 4;
const MAX_AVATAR_TICK_INTERVAL_MS: u64 = 12;
const RECEIVER_BUILD_MIN_BATCH: usize = 4;
const RECEIVER_FLUSH_MIN_BATCH: usize = 8;
const TICK_SPIN_RESERVE_MICROS: u64 = 100;
const MAX_SLICE_COUNT: usize = 32;
const NO_RECEIVER_BASELINE: u64 = u64::MAX;
const AVATAR_BUNDLE_WIRE_BUDGET_BYTES: usize = 1100;
// Match LiteNetLib's 32-byte datagram headroom plus the three-byte bundle header.
const AVATAR_BUNDLE_MTU_HEADROOM_BYTES: usize = 35;
const AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES: usize = 1200;
const AVATAR_BUNDLE_INITIAL_RATIO: f32 = 0.60;
const AVATAR_BUNDLE_MIN_RATIO: f32 = 0.05;
const AVATAR_BUNDLE_MAX_RATIO: f32 = 0.95;
const SMALL_HIGH_DELTA_BYTES: usize = 40;
const SMALL_DELTA_STREAK_TO_STRETCH: u8 = 4;

// Windows socket flushes cost more than Linux's receive/send path. A larger
// work budget avoids cutting receiver cadence while the machine has capacity.
#[cfg(windows)]
pub(crate) const DEFAULT_AVATAR_TICK_BUDGET_MS: f64 = 6.0;
#[cfg(not(windows))]
pub(crate) const DEFAULT_AVATAR_TICK_BUDGET_MS: f64 = 3.0;
#[cfg(target_os = "linux")]
pub(crate) const DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS: f64 = 35.0;
#[cfg(not(target_os = "linux"))]
pub(crate) const DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS: f64 = 180.0;

#[derive(Default)]
struct PeerIdHasher {
    state: u64,
}

impl Hasher for PeerIdHasher {
    fn finish(&self) -> u64 {
        self.state
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.state = (self.state << 8) | u64::from(*byte);
        }
    }

    fn write_u16(&mut self, value: u16) {
        self.state = u64::from(value);
    }
}

type PeerIdMap<V> = HashMap<PeerId, V, BuildHasherDefault<PeerIdHasher>>;

type PeerFrame = (PeerId, Arc<PlayerAvatarState>);
type TrackingRow = Arc<parking_lot::Mutex<ReceiverTrackingState>>;
type ReceiverGroup<'a> = (basis_transport::PeerSession, OutboundAvatarBatch<'a>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreSerializedQuality {
    channel_small: u8,
    channel_large: u8,
    bytes_small: Bytes,
    bytes_large: Bytes,
    additional_data: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreSerializedDelta {
    bytes_small: Bytes,
    bytes_large: Bytes,
}

/// Immutable source data for quality packets from one sender generation.
/// High is materialized eagerly; lower qualities are cached on their first
/// receiver request. The captured fields keep lazy work independent of later
/// config changes and pooled inbound buffers.
#[derive(Debug)]
struct LazyQualityFrame {
    peer_id: PeerId,
    outbound_sequence: u8,
    source_quality: BitQuality,
    source_payload: Bytes,
    additional_data: Bytes,
    strip_additional_data_at_low_quality: bool,
    qualities: [OnceLock<Result<Option<PreSerializedQuality>, String>>; 4],
    #[cfg(test)]
    init_counts: [AtomicU64; 4],
    #[cfg(test)]
    request_counts: [AtomicU64; 4],
}

impl LazyQualityFrame {
    fn new(
        profiler: &BsrProfiler,
        peer_id: PeerId,
        outbound_sequence: u8,
        source_quality: BitQuality,
        payload: &[u8],
        additional_data: &[u8],
        strip_additional_data_at_low_quality: bool,
    ) -> Result<Arc<Self>> {
        // Preserve the eager builder's validation timing. These are the only
        // fallible preconditions in repack_high_to_lower_into; inbound High
        // payloads have exactly the validated fixed length and outputs below
        // are allocated at the target's fixed length.
        if source_quality == BitQuality::High {
            anyhow::ensure!(
                payload.len() >= BitQuality::High.payload_len(),
                "high payload too small"
            );
            for target in [BitQuality::Medium, BitQuality::Low, BitQuality::VeryLow] {
                validate_repack_preconditions(payload.len(), target, target.payload_len())?;
            }
        }

        let source_additional = if strip_additional_data_at_low_quality
            && matches!(source_quality, BitQuality::Low | BitQuality::VeryLow)
        {
            &[][..]
        } else {
            additional_data
        };
        let source_packet = pre_serialize(
            peer_id,
            outbound_sequence,
            source_quality,
            payload,
            source_additional,
        );
        profiler.add_pre_serializations(1);
        let source_payload_len = source_quality.payload_len();
        let source_payload = source_packet
            .bytes_small
            .get(3..3 + source_payload_len)
            .map(|_| source_packet.bytes_small.slice(3..3 + source_payload_len))
            .ok_or_else(|| anyhow::anyhow!("serialized avatar payload is truncated"))?;
        let qualities: [OnceLock<Result<Option<PreSerializedQuality>, String>>; 4] =
            std::array::from_fn(|_| OnceLock::new());
        let source_index = source_quality as usize;
        let _ = qualities[source_index].set(Ok(Some(source_packet.clone())));
        Ok(Arc::new(Self {
            peer_id,
            outbound_sequence,
            source_quality,
            source_payload,
            additional_data: source_packet.additional_data.clone(),
            strip_additional_data_at_low_quality,
            qualities,
            #[cfg(test)]
            init_counts: std::array::from_fn(|_| AtomicU64::new(0)),
            #[cfg(test)]
            request_counts: std::array::from_fn(|_| AtomicU64::new(0)),
        }))
    }

    fn quality(
        &self,
        pool: &BytePool,
        profiler: &BsrProfiler,
        quality: BitQuality,
    ) -> Result<Option<&PreSerializedQuality>> {
        #[cfg(test)]
        self.request_counts[quality as usize].fetch_add(1, Ordering::Relaxed);
        let slot = &self.qualities[quality as usize];
        let result = slot.get_or_init(|| {
            #[cfg(test)]
            self.init_counts[quality as usize].fetch_add(1, Ordering::Relaxed);
            let built = (|| -> Result<Option<PreSerializedQuality>> {
                if self.source_quality != BitQuality::High || quality == BitQuality::High {
                    return Ok(None);
                }
                let mut repacked = pool.take(quality.payload_len());
                let repack_result =
                    repack_high_to_lower_into(&self.source_payload, quality, &mut repacked);
                if let Err(error) = repack_result {
                    pool.put(repacked);
                    return Err(error);
                }
                let additional_data = if self.strip_additional_data_at_low_quality
                    && matches!(quality, BitQuality::Low | BitQuality::VeryLow)
                {
                    &[][..]
                } else {
                    self.additional_data.as_ref()
                };
                let packet = pre_serialize(
                    self.peer_id,
                    self.outbound_sequence,
                    quality,
                    &repacked,
                    additional_data,
                );
                pool.put(repacked);
                profiler.add_pre_serializations(1);
                Ok(Some(packet))
            })();
            built.map_err(|error| format!("{error:#}"))
        });
        match result {
            Ok(packet) => Ok(packet.as_ref()),
            Err(error) => anyhow::bail!("{error}"),
        }
    }

    fn payload(
        &self,
        pool: &BytePool,
        profiler: &BsrProfiler,
        quality: BitQuality,
    ) -> Result<Option<Bytes>> {
        let Some(packet) = self.quality(pool, profiler, quality)? else {
            return Ok(None);
        };
        let end = 3 + quality.payload_len();
        Ok(packet
            .bytes_small
            .get(3..end)
            .map(|_| packet.bytes_small.slice(3..end)))
    }
}

/// Per-current-generation lazy deltas against the frozen keyframe frame.
/// Each quality is initialized at most once across parallel receiver builds.
#[derive(Debug)]
struct LazyDeltaFrame {
    current: Arc<LazyQualityFrame>,
    baseline: Arc<LazyQualityFrame>,
    deltas: [OnceLock<Option<PreSerializedDelta>>; 4],
    #[cfg(test)]
    init_counts: [AtomicU64; 4],
}

impl LazyDeltaFrame {
    fn new(
        current: Arc<LazyQualityFrame>,
        baseline: Arc<LazyQualityFrame>,
        high_delta: &[u8],
    ) -> Arc<Self> {
        debug_assert_eq!(current.source_quality, BitQuality::High);
        debug_assert_eq!(baseline.source_quality, BitQuality::High);
        let high = pre_serialize_delta(
            current.peer_id,
            current.outbound_sequence,
            baseline.outbound_sequence,
            BitQuality::High,
            high_delta,
            &current.additional_data,
        );
        let deltas: [OnceLock<Option<PreSerializedDelta>>; 4] =
            std::array::from_fn(|_| OnceLock::new());
        let _ = deltas[BitQuality::High as usize].set(Some(high));
        Arc::new(Self {
            current,
            baseline,
            deltas,
            #[cfg(test)]
            init_counts: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }

    fn quality(
        &self,
        pool: &BytePool,
        profiler: &BsrProfiler,
        quality: BitQuality,
    ) -> Result<Option<&PreSerializedDelta>> {
        let slot = &self.deltas[quality as usize];
        let result = slot.get_or_init(|| {
            #[cfg(test)]
            self.init_counts[quality as usize].fetch_add(1, Ordering::Relaxed);
            let built = (|| -> Result<Option<PreSerializedDelta>> {
                let Some(baseline) = self.baseline.payload(pool, profiler, quality)? else {
                    return Ok(None);
                };
                let Some(current) = self.current.payload(pool, profiler, quality)? else {
                    return Ok(None);
                };
                let mut body = pool.take(0);
                if build_delta_into(baseline.as_ref(), current.as_ref(), quality, &mut body)
                    .is_err()
                {
                    pool.put(body);
                    return Ok(None);
                }
                let additional_data = self
                    .current
                    .quality(pool, profiler, quality)?
                    .map(|packet| packet.additional_data.as_ref())
                    .unwrap_or(&[]);
                let delta = pre_serialize_delta(
                    self.current.peer_id,
                    self.current.outbound_sequence,
                    self.baseline.outbound_sequence,
                    quality,
                    &body,
                    additional_data,
                );
                pool.put(body);
                Ok(Some(delta))
            })();
            built.ok().flatten()
        });
        Ok(result.as_ref())
    }
}

fn validate_repack_preconditions(
    source_len: usize,
    target: BitQuality,
    output_len: usize,
) -> Result<()> {
    anyhow::ensure!(target != BitQuality::High, "target must be lower than High");
    anyhow::ensure!(
        source_len >= BitQuality::High.payload_len(),
        "high payload too small"
    );
    anyhow::ensure!(
        output_len >= target.payload_len(),
        "target output buffer too small"
    );
    Ok(())
}

#[derive(Debug, Clone)]
struct PlayerAvatarState {
    incarnation: u64,
    small_id: bool,
    position: [f32; 3],
    generation: u64,
    last_inbound_sequence: u8,
    keyframe_generation: u64,
    last_keyframe: Instant,
    keyframe_stretch_shift: u8,
    small_delta_streak: u8,
    current: Arc<LazyQualityFrame>,
    keyframe: Arc<LazyQualityFrame>,
    deltas: Option<Arc<LazyDeltaFrame>>,
}

impl PlayerAvatarState {
    fn new(
        incarnation: u64,
        position: [f32; 3],
        generation: u64,
        inbound_sequence: u8,
        frame: Arc<LazyQualityFrame>,
        now: Instant,
    ) -> Self {
        Self {
            incarnation,
            small_id: frame.peer_id <= u8::MAX as PeerId,
            position,
            generation,
            last_inbound_sequence: inbound_sequence,
            keyframe_generation: generation,
            last_keyframe: now,
            keyframe_stretch_shift: 0,
            small_delta_streak: 0,
            current: Arc::clone(&frame),
            keyframe: frame,
            deltas: None,
        }
    }

    #[inline]
    fn current_is_keyframe(&self) -> bool {
        self.deltas.is_none()
    }

    #[inline]
    fn current_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedQuality> {
        self.current.quality(pool, profiler, quality).ok().flatten()
    }

    #[inline]
    fn keyframe_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedQuality> {
        self.keyframe
            .quality(pool, profiler, quality)
            .ok()
            .flatten()
    }

    #[inline]
    fn delta_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedDelta> {
        self.deltas
            .as_ref()?
            .quality(pool, profiler, quality)
            .ok()
            .flatten()
    }

    fn advance_frame(
        &mut self,
        current: Arc<LazyQualityFrame>,
        generation: u64,
        config: &AvatarSyncConfig,
        now: Instant,
        pool: &BytePool,
    ) {
        let interval = effective_keyframe_interval_ms(config, self.keyframe_stretch_shift);
        // High is the only source that can produce a High packet. Its captured
        // payload is already the exact fixed-length slice needed for the delta.
        let mut deltas = None;
        if config.enable_delta_compression
            && self.keyframe.source_quality == BitQuality::High
            && current.source_quality == BitQuality::High
            && now.duration_since(self.last_keyframe) < Duration::from_millis(interval.max(1))
        {
            let mut delta = pool.take(0);
            match build_delta_into(
                &self.keyframe.source_payload,
                &current.source_payload,
                BitQuality::High,
                &mut delta,
            ) {
                Ok(len) if len < BitQuality::High.payload_len() => {
                    update_keyframe_stretch(self, config, len);
                    deltas = Some(LazyDeltaFrame::new(
                        Arc::clone(&current),
                        Arc::clone(&self.keyframe),
                        &delta,
                    ));
                }
                Ok(_) | Err(_) => {
                    self.keyframe_stretch_shift = 0;
                    self.small_delta_streak = 0;
                }
            }
            pool.put(delta);
        }
        if deltas.is_none() {
            self.keyframe = Arc::clone(&current);
            self.keyframe_generation = generation;
            self.last_keyframe = now;
        }
        self.generation = generation;
        self.deltas = deltas;
        self.current = current;
    }
}

#[derive(Debug, Clone)]
struct PendingAvatarUpdate {
    incarnation: u64,
    channel: u8,
    payload: Vec<u8>,
}

// A delayed tick can see a short burst of valid frames from a fast sender.
// Keep the common single-pose case allocation-free beyond its payload. Bound
// both memory and decoding work, dropping the oldest only on overflow.
const MAX_PENDING_POSES: usize = 8;

#[derive(Debug)]
struct PendingPoses {
    latest: PendingAvatarUpdate,
    earlier: Vec<PendingAvatarUpdate>,
}

impl PendingPoses {
    fn into_updates(self) -> impl Iterator<Item = PendingAvatarUpdate> {
        self.earlier.into_iter().chain(std::iter::once(self.latest))
    }
}

#[derive(Debug)]
struct ProcessedAvatarUpdate {
    incarnation: u64,
    peer_id: PeerId,
    inbound_sequence: u8,
    position: [f32; 3],
    quality: BitQuality,
    payload: Vec<u8>,
    payload_len: usize,
}

#[derive(Debug, Clone)]
struct ReceiverTracking {
    incarnation: u64,
    last_seen_generation: u64,
    last_sent_ms: u64,
    // Bounded lateness of the last visit, separate from the actual send timestamp.
    late_ms: u8,
    cached_quality_index: u8,
    cached_interval_byte: u8,
    cached_interval_ms: u64,
    baseline_keyframe_generation: u64,
    baseline_quality: u8,
}

impl ReceiverTracking {
    #[inline]
    fn due_lateness(
        &self,
        generation: u64,
        now_ms: u64,
        minimum_interval_ms: u64,
        bypass: bool,
    ) -> Option<u8> {
        if generation <= self.last_seen_generation {
            return None;
        }
        if bypass || self.last_seen_generation == 0 {
            return Some(0);
        }
        let interval = self.cached_interval_ms.max(minimum_interval_ms);
        let elapsed = now_ms.saturating_sub(self.last_sent_ms);
        let late = elapsed
            .saturating_add(u64::from(self.late_ms))
            .checked_sub(interval)?;
        // Carry visit rounding error, but discard idle debt and never catch up in bursts.
        Some(if late >= interval {
            0
        } else {
            late.min(interval / 2).min(u64::from(u8::MAX)) as u8
        })
    }

    fn new(incarnation: u64, decision: ReductionDecision) -> Self {
        Self {
            incarnation,
            last_seen_generation: 0,
            last_sent_ms: 0,
            late_ms: 0,
            cached_quality_index: decision.quality,
            cached_interval_byte: decision.interval_byte,
            cached_interval_ms: decision.interval_ms,
            baseline_keyframe_generation: 0,
            baseline_quality: u8::MAX,
        }
    }
}

/// Borrow the row and its fast-skip slot together. Sparse senders have no slot
/// until growth migrates their full tracking state into the dense table.
struct SenderEntry<'a> {
    tracking: &'a mut ReceiverTracking,
    seen: Option<&'a mut u64>,
}

impl SenderEntry<'_> {
    #[inline]
    fn record_send(&mut self, generation: u64, now_ms: u64, late_ms: u8) {
        self.tracking.last_seen_generation = generation;
        self.tracking.last_sent_ms = now_ms;
        self.tracking.late_ms = late_ms;
        if let Some(seen) = &mut self.seen {
            **seen = generation;
        }
    }

    fn reset_incarnation(&mut self, incarnation: u64, decision: ReductionDecision) {
        *self.tracking = ReceiverTracking::new(incarnation, decision);
        // No packet may be available at the requested quality on the first visit.
        if let Some(seen) = &mut self.seen {
            **seen = 0;
        }
    }
}

/// Transport normally assigns IDs from zero upward. Index those senders directly;
/// keep isolated high IDs in the map so one such ID cannot allocate a 64K row.
#[derive(Debug, Default)]
struct SenderTracking {
    dense: Vec<Option<ReceiverTracking>>,
    // Compact mirror of `dense[id].last_seen_generation` (0 if absent/reset) so
    // non-distance-refresh ticks skip unchanged senders without loading 56-byte rows.
    last_seen_dense: Vec<u64>,
    sparse: PeerIdMap<ReceiverTracking>,
}

impl SenderTracking {
    #[inline]
    fn prepare_sender(
        &mut self,
        id: PeerId,
        population: usize,
        incarnation: u64,
        refresh: bool,
        decide: impl Fn() -> ReductionDecision,
    ) -> SenderEntry<'_> {
        let mut inserted = false;
        let mut entry = self.get_or_insert_with(id, population, || {
            inserted = true;
            ReceiverTracking::new(incarnation, decide())
        });
        if entry.tracking.incarnation != incarnation {
            entry.reset_incarnation(incarnation, decide());
        } else if refresh && !inserted {
            let decision = decide();
            let row = &mut *entry.tracking;
            if row.cached_interval_ms != decision.interval_ms {
                row.late_ms = 0;
            }
            row.cached_quality_index = decision.quality;
            row.cached_interval_byte = decision.interval_byte;
            row.cached_interval_ms = decision.interval_ms;
        }
        entry
    }

    #[inline]
    fn fast_seen_up_to(&self, id: PeerId, generation: u64) -> bool {
        self.last_seen_dense
            .get(usize::from(id))
            .is_some_and(|&seen| seen != 0 && generation <= seen)
    }

    fn reset_sender_baseline(&mut self, id: PeerId, incarnation: u64) {
        if let Some(tracking) = self.get_mut(&id) {
            if tracking.incarnation != incarnation {
                return;
            }
            tracking.baseline_keyframe_generation = 0;
            tracking.baseline_quality = u8::MAX;
            tracking.last_seen_generation = 0;
            tracking.last_sent_ms = 0;
            if let Some(slot) = self.last_seen_dense.get_mut(usize::from(id)) {
                *slot = 0;
            }
        }
    }

    // A partial send may have lost a keyframe. Send full poses on the next
    // update without replaying the successfully delivered prefix.
    fn invalidate_delta_baselines(&mut self) {
        for sender in self.values_mut() {
            sender.baseline_keyframe_generation = 0;
            sender.baseline_quality = u8::MAX;
        }
    }

    fn reset_all_baselines(&mut self) {
        self.last_seen_dense.fill(0);
        for sender in self.values_mut() {
            sender.last_seen_generation = 0;
            sender.last_sent_ms = 0;
            sender.baseline_keyframe_generation = 0;
            sender.baseline_quality = u8::MAX;
        }
    }

    fn get(&self, id: &PeerId) -> Option<&ReceiverTracking> {
        match self.dense.get(usize::from(*id)) {
            Some(slot) => slot.as_ref(),
            None => self.sparse.get(id),
        }
    }

    fn get_mut(&mut self, id: &PeerId) -> Option<&mut ReceiverTracking> {
        match self.dense.get_mut(usize::from(*id)) {
            Some(slot) => slot.as_mut(),
            None => self.sparse.get_mut(id),
        }
    }

    fn get_or_insert_with(
        &mut self,
        id: PeerId,
        population: usize,
        init: impl FnOnce() -> ReceiverTracking,
    ) -> SenderEntry<'_> {
        let index = usize::from(id);
        if index >= self.dense.len() {
            if index >= population.saturating_mul(2) {
                return SenderEntry {
                    tracking: self.sparse.entry(id).or_insert_with(init),
                    seen: None,
                };
            }
            self.grow_dense((index + 1).next_power_of_two());
        }
        let seen = &mut self.last_seen_dense[index];
        let tracking = self.dense[index].get_or_insert_with(|| {
            let tracking = init();
            *seen = tracking.last_seen_generation;
            tracking
        });
        SenderEntry {
            tracking,
            seen: Some(seen),
        }
    }

    #[cold]
    fn grow_dense(&mut self, len: usize) {
        self.dense.resize_with(len, || None);
        self.last_seen_dense.resize(len, 0);
        for (id, tracking) in self.sparse.extract_if(|id, _| usize::from(*id) < len) {
            let idx = usize::from(id);
            self.last_seen_dense[idx] = tracking.last_seen_generation;
            self.dense[idx] = Some(tracking);
        }
    }

    fn remove(&mut self, id: &PeerId) {
        let idx = usize::from(*id);
        if let Some(slot) = self.dense.get_mut(idx) {
            *slot = None;
            if let Some(seen) = self.last_seen_dense.get_mut(idx) {
                *seen = 0;
            }
        } else {
            self.sparse.remove(id);
        }
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut ReceiverTracking> {
        self.dense
            .iter_mut()
            .flatten()
            .chain(self.sparse.values_mut())
    }

    fn shrink_to_fit(&mut self) {
        let live = self.dense.iter().flatten().count();
        let keep = live.saturating_mul(2).min(self.dense.len());
        for (i, slot) in self.dense.drain(keep..).enumerate() {
            if let Some(tracking) = slot {
                self.sparse.insert((keep + i) as PeerId, tracking);
            }
        }
        self.dense.shrink_to_fit();
        self.last_seen_dense.truncate(keep);
        self.last_seen_dense.shrink_to_fit();
        self.sparse.shrink_to_fit();
    }
}

#[derive(Debug, Default)]
struct ReceiverTrackingState {
    senders: SenderTracking,
    last_distance_update_ms: Option<u64>,
    last_gpu_epoch: Option<u64>,
    last_reduction_policy: Option<ReductionPolicy>,
}

impl ReceiverTrackingState {
    fn refresh_due(
        &mut self,
        id: PeerId,
        peer_count: usize,
        policy: ReductionPolicy,
        gpu_epoch: Option<u64>,
        now_ms: u64,
    ) -> bool {
        if self.last_reduction_policy == Some(policy)
            && self.last_gpu_epoch == gpu_epoch
            && self
                .last_distance_update_ms
                .is_some_and(|last| now_ms.saturating_sub(last) < DISTANCE_UPDATE_INTERVAL_MS)
        {
            return false;
        }
        // Each receiver has its own deadline. Spread initial refreshes in
        // large rooms to avoid a synchronized O(N²) spike every 500 ms.
        let stamped_ms = if self.last_distance_update_ms.is_none() && peer_count >= 64 {
            now_ms.saturating_sub((u64::from(id).wrapping_mul(17)) % DISTANCE_UPDATE_INTERVAL_MS)
        } else {
            now_ms
        };
        self.last_distance_update_ms = Some(stamped_ms);
        self.last_gpu_epoch = gpu_epoch;
        self.last_reduction_policy = Some(policy);
        true
    }
}

#[derive(Debug, Clone)]
struct ReceiverCycle {
    roster: Vec<(PeerId, u64)>,
    cursor: usize,
    slice_count: usize,
    started_at: Instant,
}

struct ReceiverSlicePlan {
    receiver_cycle: usize,
    tick_period_ms: u64,
    receivers: Vec<PeerFrame>,
    effective_tick_interval_ms: u64,
    bypass_empty: bool,
}

#[derive(Debug, Clone)]
struct SliceState {
    slice_count: usize,
    cycle: Option<ReceiverCycle>,
    tick_period_ms: u64,
    smoothed_tick_micros: u64,
    last_completed_cycle_micros: u64,
}

#[derive(Debug, Clone)]
enum OutboundAvatarSend<'a> {
    Borrowed {
        sender_id: Option<PeerId>,
        channel: u8,
        payload: &'a Bytes,
        patch: Option<(usize, u8)>,
    },
    Owned {
        sender_id: Option<PeerId>,
        channel: u8,
        payload: Bytes,
        patch: Option<(usize, u8)>,
    },
}

impl UnreliablePacket for OutboundAvatarSend<'_> {
    #[inline]
    fn channel(&self) -> u8 {
        match self {
            Self::Borrowed { channel, .. } | Self::Owned { channel, .. } => *channel,
        }
    }

    #[inline]
    fn payload(&self) -> &[u8] {
        match self {
            Self::Borrowed { payload, .. } => payload.as_ref(),
            Self::Owned { payload, .. } => payload.as_ref(),
        }
    }

    #[inline]
    fn interval_patch(&self) -> Option<(usize, u8)> {
        match self {
            Self::Borrowed { patch, .. } | Self::Owned { patch, .. } => *patch,
        }
    }
}

#[derive(Debug)]
struct OutboundAvatarBatch<'a> {
    receiver: PeerId,
    sends: Vec<OutboundAvatarSend<'a>>,
    diagnostic_items: Vec<(PeerId, u8, bool)>,
    logical_sends: usize,
    plan: Option<CohortPlan>,
}

#[derive(Debug)]
struct CohortPlan {
    entries: Vec<PacketToken>,
    wire_budget: usize,
    ratio: f32,
    commit: ReceiverCommit,
}

impl CohortPlan {
    fn senders<'a>(&'a self, peers: &'a [PeerFrame]) -> impl Iterator<Item = (PeerId, u64)> + 'a {
        self.entries
            .iter()
            .zip(peers)
            .filter_map(|(token, (id, state))| token.present().then_some((*id, state.incarnation)))
    }
}

/// Information captured before encoding. A membership race cancels the
/// whole batch and retries live senders, unlike a partially successful flush.
#[derive(Debug)]
struct ReceiverCommit {
    membership_generation: u64,
    incarnation: u64,
    row: TrackingRow,
    previous_ratio: Option<f32>,
}

// Token identity is local to one sender in one immutable tick snapshot. The
// high byte names its quality and frame kind; the low byte is the interval.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
struct PacketToken(u16);

impl PacketToken {
    fn new(template: u8, interval: u8) -> Self {
        Self((u16::from(template + 1) << 8) | u16::from(interval))
    }
    fn present(self) -> bool {
        self.0 != 0
    }
    fn template(self) -> usize {
        ((self.0 >> 8) - 1) as usize
    }
    fn interval(self) -> u8 {
        self.0 as u8
    }
}

#[derive(Clone, Copy)]
struct PacketTemplate<'a> {
    channel: u8,
    bytes: &'a Bytes,
    offset: usize,
}

impl<'a> PacketTemplate<'a> {
    fn full(packet: &'a PreSerializedQuality, small: bool) -> Self {
        if small {
            Self {
                channel: packet.channel_small,
                bytes: &packet.bytes_small,
                offset: 1,
            }
        } else {
            Self {
                channel: packet.channel_large,
                bytes: &packet.bytes_large,
                offset: 2,
            }
        }
    }
    fn delta(packet: &'a PreSerializedDelta, small: bool) -> Self {
        if small {
            Self {
                channel: channels::DELTA_AVATAR,
                bytes: &packet.bytes_small,
                offset: 2,
            }
        } else {
            Self {
                channel: channels::DELTA_AVATAR,
                bytes: &packet.bytes_large,
                offset: 3,
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameMode {
    Current,
    Keyframe,
    Delta,
}

/// A missing current pose leaves tracking untouched. A missing keyframe after
/// a valid current pose still consumes this generation, as in the direct path.
#[derive(Clone, Copy)]
struct FrameChoice<T> {
    packet: Option<T>,
    valid_current: bool,
    baseline_after: Option<u64>,
    delta: bool,
}

impl<T> FrameChoice<T> {
    #[inline]
    fn map<U>(self, transform: impl FnOnce(T) -> U) -> FrameChoice<U> {
        FrameChoice {
            packet: self.packet.map(transform),
            valid_current: self.valid_current,
            baseline_after: self.baseline_after,
            delta: self.delta,
        }
    }
}

#[inline]
fn select_sender_frame<'a>(
    sender: &'a PlayerAvatarState,
    quality: BitQuality,
    mode: FrameMode,
    pool: &BytePool,
    profiler: &BsrProfiler,
    prefer_full: impl FnOnce(bool) -> bool,
) -> FrameChoice<(FrameMode, PacketTemplate<'a>)> {
    let current = sender.current_quality(quality, pool, profiler);
    let mut choice = FrameChoice {
        packet: None,
        valid_current: current.is_some(),
        baseline_after: None,
        delta: false,
    };
    let Some(current) = current else {
        return choice;
    };
    if mode == FrameMode::Delta && !prefer_full(!current.additional_data.is_empty()) {
        if let Some(delta) = sender.delta_quality(quality, pool, profiler) {
            choice.packet = Some((
                FrameMode::Delta,
                PacketTemplate::delta(delta, sender.small_id),
            ));
            choice.delta = true;
            return choice;
        }
    }

    let current_packet = PacketTemplate::full(current, sender.small_id);
    if mode == FrameMode::Current {
        choice.packet = Some((FrameMode::Current, current_packet));
    } else if !sender.current_is_keyframe() && sender.generation != sender.keyframe_generation {
        // Replaying an older keyframe would move additional data backwards.
        // Pause deltas until a real keyframe establishes a common baseline.
        choice.packet = Some((FrameMode::Current, current_packet));
        choice.baseline_after = Some(NO_RECEIVER_BASELINE);
    } else if let Some(keyframe) = sender.keyframe_quality(quality, pool, profiler) {
        let packet = PacketTemplate::full(keyframe, sender.small_id);
        // Share one token when current and keyframe point to the same bytes.
        let same_packet = std::ptr::eq(packet.bytes.as_ref(), current_packet.bytes.as_ref())
            && packet.channel == current_packet.channel
            && packet.offset == current_packet.offset;
        let kind = if same_packet {
            FrameMode::Current
        } else {
            FrameMode::Keyframe
        };
        choice.packet = Some((kind, packet));
        choice.baseline_after = Some(sender.keyframe_generation);
    }
    choice
}

enum SelectedPacket<'a> {
    Direct(PacketTemplate<'a>),
    Cohort(u8),
}

#[derive(Default)]
struct SenderTemplates<'a> {
    sender_id: PeerId,
    packets: [OnceLock<PacketTemplate<'a>>; 12],
    // Cache the complete choice, including absent packets, per quality/mode.
    choices: [[OnceLock<FrameChoice<u8>>; 3]; 4],
}

impl<'a> SenderTemplates<'a> {
    fn for_peers(peers: &[PeerFrame]) -> Vec<Self> {
        peers
            .iter()
            .map(|(id, _)| Self {
                sender_id: *id,
                ..Default::default()
            })
            .collect()
    }

    #[inline]
    fn select(
        &self,
        quality: BitQuality,
        mode: FrameMode,
        select: impl FnOnce() -> FrameChoice<(FrameMode, PacketTemplate<'a>)>,
    ) -> FrameChoice<u8> {
        let q = quality as usize;
        *self.choices[q][mode as usize].get_or_init(|| {
            select().map(|(kind, packet)| {
                let slot = q * 3 + kind as usize;
                self.packets[slot].get_or_init(|| packet);
                slot as u8
            })
        })
    }

    fn resolve(&self, token: PacketToken) -> BundleAvatarSend<'a> {
        let packet = self.packets[token.template()]
            .get()
            .expect("published sender template");
        BundleAvatarSend {
            sender_id: self.sender_id,
            original_channel: packet.channel,
            payload: packet.bytes,
            interval_offset: packet.offset,
            interval_byte: token.interval(),
        }
    }
}

#[derive(Debug, Clone)]
struct BundleAvatarSend<'a> {
    sender_id: PeerId,
    original_channel: u8,
    payload: &'a Bytes,
    interval_offset: usize,
    interval_byte: u8,
}

#[derive(Default)]
struct ReceiverBuildScratch<'a> {
    live_senders: Vec<bool>,
    sent_senders: Vec<(PeerId, u64)>,
    bundle: Vec<BundleAvatarSend<'a>>,
    cohort_common: Vec<BundleAvatarSend<'a>>,
    cohort_packets: Vec<OutboundAvatarSend<'a>>,
    cohort_active_indices: Vec<usize>,
    cohort_seen_sender: Vec<u32>,
    cohort_epoch: u32,
}

impl ReceiverBuildScratch<'_> {
    fn begin_cohort(&mut self, peer_count: usize) {
        if self.cohort_seen_sender.len() < peer_count {
            self.cohort_seen_sender.resize(peer_count, 0);
        }
        self.cohort_epoch = self.cohort_epoch.wrapping_add(1);
        if self.cohort_epoch == 0 {
            self.cohort_seen_sender.fill(0);
            self.cohort_epoch = 1;
        }
        self.cohort_active_indices.clear();
    }
}

struct LiveSenderSnapshot<'a> {
    peer_states: &'a [PeerFrame],
    live_senders: Vec<bool>,
    membership_generation: u64,
}

#[inline]
fn bundle_wire_budget(mtu: usize) -> usize {
    let available = mtu.saturating_sub(AVATAR_BUNDLE_MTU_HEADROOM_BYTES);
    if mtu > AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES {
        available
    } else {
        available.min(AVATAR_BUNDLE_WIRE_BUDGET_BYTES)
    }
}

#[derive(Clone, Copy)]
struct ReceiverTarget<'a> {
    id: PeerId,
    incarnation: u64,
    position: [f32; 3],
    wire_budget: usize,
    distance_row: Option<DistanceRow<'a>>,
}

/// Only frame bytes escape into the flush. The tick's lookup tables and
/// configuration can be borrowed for a shorter time than the frame snapshot.
struct ReceiverBuildCtx<'tick, 'frames> {
    system: &'tick AvatarSyncSystem,
    peers: &'frames [PeerFrame],
    sender_generations: Option<&'tick [u64]>,
    config: &'tick AvatarSyncConfig,
    policy: ReductionPolicy,
    now_ms: u64,
    receiver_cycle: usize,
    effective_tick_interval_ms: u64,
    offloaded_pairs: Option<&'tick DashMap<u64, ()>>,
    bypass_empty: bool,
    cache: &'tick AvatarBundleCache,
    live_snapshot: Option<&'tick LiveSenderSnapshot<'tick>>,
    templates: Option<&'tick [SenderTemplates<'frames>]>,
}

struct PairSend<'a> {
    packet: SelectedPacket<'a>,
    quality: u8,
    interval: u8,
    delta: bool,
}

impl<'frames> ReceiverBuildCtx<'_, 'frames> {
    fn finish_group_member(
        &self,
        (session, mut batch): ReceiverGroup<'frames>,
        fixed_limit: Option<usize>,
        out: &mut Vec<ReceiverGroup<'frames>>,
    ) {
        if let Some(plan) = batch.plan.take() {
            if !self.system.commit_or_rollback_receiver_batch(
                batch.receiver,
                &plan.commit,
                Some(plan.ratio),
                plan.senders(self.peers),
            ) {
                return;
            }
        }
        if let Some(max_payload) = fixed_limit {
            filter_fixed_mtu_oversized_sends(self.system, &mut batch, max_payload);
        }
        out.push((session, batch));
    }

    fn attach_row(&self, target: ReceiverTarget<'_>) -> Option<TrackingRow> {
        let live = self.system.live_players.read();
        if live.get(&target.id) != Some(&target.incarnation) {
            return None;
        }
        if let Some(existing) = self.system.tracking.get(&target.id) {
            Some(Arc::clone(existing.value()))
        } else {
            Some(Arc::clone(
                self.system.tracking.entry(target.id).or_default().value(),
            ))
        }
    }

    fn live_senders<'a>(
        &'a self,
        target: ReceiverTarget<'_>,
        scratch: &'a mut Vec<bool>,
    ) -> Option<(u64, &'a [bool])> {
        let live = self.system.live_players.read();
        if live.get(&target.id) != Some(&target.incarnation) {
            return None;
        }
        let generation = self.system.membership_generation.load(Ordering::Relaxed);
        if let Some(snapshot) = self.live_snapshot.filter(|snapshot| {
            snapshot.membership_generation == generation
                && std::ptr::eq(snapshot.peer_states, self.peers)
        }) {
            return Some((generation, &snapshot.live_senders));
        }
        scratch.clear();
        scratch.extend(
            self.peers
                .iter()
                .map(|(id, state)| live.get(id) == Some(&state.incarnation)),
        );
        Some((generation, scratch))
    }

    #[inline]
    fn choose_frame(
        &self,
        index: usize,
        quality: BitQuality,
        mode: FrameMode,
    ) -> FrameChoice<SelectedPacket<'frames>> {
        let select = || {
            select_sender_frame(
                &self.peers[index].1,
                quality,
                mode,
                &self.system.payload_pool,
                &self.system.profiler,
                |has_extras| {
                    *self.cache.prefer_full[quality as usize][usize::from(has_extras)].get_or_init(
                        || {
                            prefer_full_poses(
                                self.peers,
                                self.config,
                                self.now_ms,
                                quality,
                                has_extras,
                                &self.system.payload_pool,
                                &self.system.profiler,
                                &self.cache.codec,
                            )
                        },
                    )
                },
            )
        };
        if let Some(templates) = self.templates {
            templates[index]
                .select(quality, mode, select)
                .map(SelectedPacket::Cohort)
        } else {
            select().map(|(_, packet)| SelectedPacket::Direct(packet))
        }
    }

    #[inline]
    fn prepare_send(
        &self,
        target: ReceiverTarget<'_>,
        index: usize,
        senders: &mut SenderTracking,
        refresh: bool,
    ) -> Option<PairSend<'frames>> {
        let (id, sender) = &self.peers[index];
        if self
            .offloaded_pairs
            .is_some_and(|pairs| pairs.contains_key(&pack_pair(target.id, *id)))
        {
            return None;
        }
        let bypass = !self.bypass_empty && self.system.bypass_reduction_ids.contains_key(id);
        let mut entry =
            senders.prepare_sender(*id, self.peers.len(), sender.incarnation, refresh, || {
                target
                    .distance_row
                    .and_then(|row| row.get(index))
                    .unwrap_or_else(|| {
                        self.policy
                            .decide(distance_sq_position(target.position, sender.position))
                    })
            });
        let tracking = &*entry.tracking;
        let late_ms = tracking.due_lateness(
            sender.generation,
            self.now_ms,
            self.config.default_interval_ms.max(1),
            bypass,
        )?;
        let quality = if bypass {
            BitQuality::High as u8
        } else {
            tracking.cached_quality_index
        };
        let mode = if !self.config.enable_delta_compression || bypass {
            FrameMode::Current
        } else if !sender.current_is_keyframe()
            && tracking.baseline_keyframe_generation == sender.keyframe_generation
            && tracking.baseline_quality == quality
        {
            FrameMode::Delta
        } else {
            FrameMode::Keyframe
        };
        let choice = self.choose_frame(index, bit_quality_from_index(quality), mode);
        if choice.valid_current {
            entry.record_send(sender.generation, self.now_ms, late_ms);
        }
        let packet = choice.packet?;
        let tracking = entry.tracking;
        if let Some(baseline) = choice.baseline_after {
            tracking.baseline_keyframe_generation = baseline;
            tracking.baseline_quality = quality;
        }
        let interval = if bypass {
            0
        } else {
            advertised_interval_byte(
                tracking.cached_interval_byte,
                tracking.cached_interval_ms,
                self.receiver_cycle,
                self.effective_tick_interval_ms,
                self.config.default_interval_ms,
            )
        };
        Some(PairSend {
            packet,
            quality,
            interval,
            delta: choice.delta,
        })
    }

    fn build(
        &self,
        target: ReceiverTarget<'_>,
        scratch: &mut ReceiverBuildScratch<'frames>,
    ) -> Option<OutboundAvatarBatch<'frames>> {
        let row = self.attach_row(target)?;
        // Never wait on a receiver or encode while holding the admission lock.
        // Recheck membership after locking the row to detect concurrent ID reuse.
        let mut tracking = row.lock();
        let (membership_generation, live) = self.live_senders(target, &mut scratch.live_senders)?;
        let count = self.peers.len();
        let refresh = tracking.refresh_due(
            target.id,
            count,
            self.policy,
            target.distance_row.map(|row| row.epoch),
            self.now_ms,
        );
        let capacity = count.saturating_sub(1);
        let diagnostic_active = self
            .system
            .diagnostics
            .as_ref()
            .is_some_and(|diagnostics| diagnostics.observer_id.get() == Some(&target.id));
        let mut diagnostic_items = Vec::with_capacity(if diagnostic_active { capacity } else { 0 });
        let compress = self.config.enable_bundle_compression;
        let mut sends = Vec::with_capacity(if compress { 0 } else { capacity });
        let mut cohort_entries = self.templates.map(|_| vec![PacketToken::default(); count]);
        let bundle = &mut scratch.bundle;
        bundle.clear();
        if compress && bundle.capacity() < capacity {
            bundle.reserve_exact(capacity);
        }
        scratch.sent_senders.clear();
        let mut logical_sends = 0;
        let previous_ratio = if compress {
            self.system
                .bundle_ratios
                .get(&target.id)
                .map(|ratio| *ratio)
        } else {
            None
        };
        let mut ratio = previous_ratio.unwrap_or(AVATAR_BUNDLE_INITIAL_RATIO);
        let track_active = self.templates.is_some()
            && scratch.cohort_epoch != 0
            && scratch.cohort_seen_sender.len() >= count;

        for (index, (id, sender)) in self.peers.iter().enumerate() {
            // Consult the compact generation array before touching a sender's
            // full state. This is the common path between distance refreshes.
            if !refresh {
                let generation = self
                    .sender_generations
                    .map_or_else(|| sender.generation, |g| g[index]);
                if tracking.senders.fast_seen_up_to(*id, generation) {
                    continue;
                }
            }
            if *id == target.id || !live[index] {
                continue;
            }
            let Some(send) = self.prepare_send(target, index, &mut tracking.senders, refresh)
            else {
                continue;
            };
            logical_sends += 1;
            if diagnostic_active {
                diagnostic_items.push((*id, send.quality, send.delta));
            }
            match send.packet {
                SelectedPacket::Cohort(template) => {
                    let entries = cohort_entries.as_mut().expect("cohort template table");
                    entries[index] = PacketToken::new(template, send.interval);
                    if track_active && scratch.cohort_seen_sender[index] != scratch.cohort_epoch {
                        scratch.cohort_seen_sender[index] = scratch.cohort_epoch;
                        scratch.cohort_active_indices.push(index);
                    }
                }
                SelectedPacket::Direct(packet) => {
                    scratch.sent_senders.push((*id, sender.incarnation));
                    if compress {
                        // The immutable sender snapshot owns these bytes through flush.
                        bundle.push(BundleAvatarSend {
                            sender_id: *id,
                            original_channel: packet.channel,
                            payload: packet.bytes,
                            interval_offset: packet.offset,
                            interval_byte: send.interval,
                        });
                    } else {
                        sends.push(OutboundAvatarSend::Borrowed {
                            sender_id: Some(*id),
                            channel: packet.channel,
                            payload: packet.bytes,
                            patch: Some((packet.offset, send.interval)),
                        });
                    }
                }
            }
        }
        drop(tracking);
        let commit = ReceiverCommit {
            membership_generation,
            incarnation: target.incarnation,
            row,
            previous_ratio,
        };
        if let Some(entries) = cohort_entries {
            return (logical_sends > 0).then_some(OutboundAvatarBatch {
                receiver: target.id,
                sends,
                diagnostic_items,
                logical_sends,
                plan: Some(CohortPlan {
                    entries,
                    wire_budget: target.wire_budget,
                    ratio,
                    commit,
                }),
            });
        }
        if compress {
            emit_greedy_avatar_bundles(
                &mut sends,
                bundle,
                &mut ratio,
                &self.system.profiler,
                self.config,
                self.cache,
                target.wire_budget,
            );
        }
        bundle.clear();
        if !self.system.commit_or_rollback_receiver_batch(
            target.id,
            &commit,
            compress.then_some(ratio),
            scratch.sent_senders.iter().copied(),
        ) {
            return None;
        }
        (!sends.is_empty()).then_some(OutboundAvatarBatch {
            receiver: target.id,
            sends,
            diagnostic_items,
            logical_sends,
            plan: None,
        })
    }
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

const RECEIVER_COHORT_SIZE: usize = 16;

fn peers_are_colocated(peers: &[PeerFrame], high_distance_sq: f32) -> bool {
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

struct AvatarBundleCache {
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

#[derive(Debug, Clone, Default)]
pub struct AvatarSyncStats {
    pub send: SendWorkerStats,
    pub gpu_distance: GpuDistanceStats,
    pub inbound_updates: u64,
    /// Poses discarded on overflow before a tick drained them.
    pub pending_replacements: u64,
    pub pending_buffered: u64,
    pub outbound_messages: u64,
    pub outbound_logical_avatar_sends: u64,
    pub outbound_batches: u64,
    pub active_states: usize,
    pub pending_updates: usize,
    pub slice_count: usize,
    pub tick_count: u64,
    pub build_micros: u64,
    pub flush_micros: u64,
    pub max_tick_micros: u64,
    pub avg_tick_micros: u64,
    pub tick_period_ms: u64,
    pub smoothed_tick_micros: u64,
    pub receiver_cycle_micros: u64,
    pub tick_budget_micros: u64,
    pub receiver_cycle_budget_micros: u64,
}

impl AvatarSyncStats {
    pub fn avg_build_us(&self) -> u64 {
        self.build_micros.checked_div(self.tick_count).unwrap_or(0)
    }

    pub fn avg_flush_us(&self) -> u64 {
        self.flush_micros.checked_div(self.tick_count).unwrap_or(0)
    }
}

#[derive(Debug, Default)]
struct AvatarSyncCounters {
    sendmmsg_datagrams: AtomicU64,
    inbound_updates: AtomicU64,
    pending_replacements: AtomicU64,
    pending_buffered: AtomicU64,
    outbound_messages: AtomicU64,
    outbound_logical_avatar_sends: AtomicU64,
    outbound_batches: AtomicU64,
    tick_count: AtomicU64,
    build_micros: AtomicU64,
    flush_micros: AtomicU64,
    tick_micros: AtomicU64,
    max_tick_micros: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
struct AvatarDiagnosticPairCounts {
    built_full: u64,
    built_delta: u64,
    queue_ok_full: u64,
    queue_ok_delta: u64,
    quality: [u64; 4],
}

#[derive(Debug, Default)]
struct AvatarDiagnosticWindow {
    started_at: Option<Instant>,
    last_sample_elapsed_ms: u64,
    pair_counts: HashMap<PeerId, AvatarDiagnosticPairCounts>,
}

/// Disabled unless an observer ID, start marker and output path are all set.
/// When enabled, this writes one compact row per active sender at five-second
/// boundaries for a single receiver; it never logs individual packets.
#[derive(Debug)]
struct AvatarSyncDiagnostics {
    observer_id: OnceLock<PeerId>,
    observer_file: Option<PathBuf>,
    start_marker: PathBuf,
    output_path: PathBuf,
    global_output_path: PathBuf,
    window_duration: Duration,
    state: parking_lot::Mutex<AvatarDiagnosticWindow>,
}

impl AvatarSyncDiagnostics {
    fn from_env() -> Option<Self> {
        let observer_file = env::var_os("BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE").map(PathBuf::from);
        let observer_id = OnceLock::new();
        if observer_file.is_none() {
            observer_id
                .set(
                    env::var("BASIS_AVATAR_DIAGNOSTIC_OBSERVER_ID")
                        .ok()?
                        .parse()
                        .ok()?,
                )
                .ok()?;
        }
        let start_marker = PathBuf::from(env::var_os("BASIS_AVATAR_DIAGNOSTIC_START_FILE")?);
        let output_path = PathBuf::from(env::var_os("BASIS_AVATAR_DIAGNOSTIC_CSV")?);
        let window_secs = env::var("BASIS_AVATAR_DIAGNOSTIC_WINDOW_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(60)
            .max(1);
        Some(Self {
            observer_id,
            observer_file,
            start_marker,
            global_output_path: output_path.with_extension("global.csv"),
            output_path,
            window_duration: Duration::from_secs(window_secs),
            state: parking_lot::Mutex::new(AvatarDiagnosticWindow::default()),
        })
    }

    fn write_global_sample(&self, elapsed_ms: u64, counters: &AvatarSyncCounters) {
        let line = format!(
            "{elapsed_ms},{},{},{},{},{},{},{},{},{},{}\n",
            counters.inbound_updates.load(Ordering::Relaxed),
            counters
                .outbound_logical_avatar_sends
                .load(Ordering::Relaxed),
            counters.tick_count.load(Ordering::Relaxed),
            counters.tick_micros.load(Ordering::Relaxed),
            counters.build_micros.load(Ordering::Relaxed),
            counters.flush_micros.load(Ordering::Relaxed),
            counters.outbound_messages.load(Ordering::Relaxed),
            counters.pending_replacements.load(Ordering::Relaxed),
            counters.sendmmsg_datagrams.load(Ordering::Relaxed),
            counters.pending_buffered.load(Ordering::Relaxed),
        );
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.global_output_path)
        {
            use std::io::Write;
            let _ = file.write_all(line.as_bytes());
        }
    }

    fn record_batch(&self, receiver_id: PeerId, items: &[(PeerId, u8, bool)], queue_ok: bool) {
        if self.observer_id.get() != Some(&receiver_id) || items.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        for (sender_id, quality, is_delta) in items {
            let counts = state.pair_counts.entry(*sender_id).or_default();
            if *is_delta {
                if queue_ok {
                    counts.queue_ok_delta = counts.queue_ok_delta.saturating_add(1);
                } else {
                    counts.built_delta = counts.built_delta.saturating_add(1);
                }
            } else {
                if queue_ok {
                    counts.queue_ok_full = counts.queue_ok_full.saturating_add(1);
                } else {
                    counts.built_full = counts.built_full.saturating_add(1);
                }
            }
            if !queue_ok {
                if let Some(quality_count) = counts.quality.get_mut(*quality as usize) {
                    *quality_count = quality_count.saturating_add(1);
                }
            }
        }
    }

    fn maybe_emit(
        &self,
        counters: &AvatarSyncCounters,
        states: &DashMap<PeerId, Arc<PlayerAvatarState>>,
        tracking: &DashMap<PeerId, TrackingRow>,
    ) {
        let now = Instant::now();
        let mut window = self.state.lock();
        if window.started_at.is_none() {
            if !self.start_marker.exists() {
                return;
            }
            if let Some(parent) = self.output_path.parent() {
                if std::fs::create_dir_all(parent).is_err() {
                    return;
                }
            }
            if std::fs::write(
                &self.output_path,
                "elapsed_ms,observer_id,sender_id,generation,inbound_sequence,outbound_sequence,keyframe_generation,current_is_keyframe,pair_last_seen_generation,pair_last_sent_ms,pair_baseline_quality,built_full,built_delta,queue_ok_full,queue_ok_delta,built_quality_very_low,built_quality_low,built_quality_medium,built_quality_high\n",
            )
            .is_err()
            {
                return;
            }
            if std::fs::write(
                &self.global_output_path,
                "elapsed_ms,inbound_updates,outbound_logical_avatar_sends,tick_count,tick_micros,build_micros,flush_micros,outbound_messages,pending_replacements,sendmmsg_datagrams,pending_buffered\n",
            )
            .is_err()
            {
                return;
            }
            window.pair_counts.clear();
            window.last_sample_elapsed_ms = 0;
            window.started_at = Some(now);
            self.write_global_sample(0, counters);
        }
        let started_at = window.started_at.expect("checked above");
        let elapsed = now.saturating_duration_since(started_at);
        let nominal_window_ms = self.window_duration.as_millis().min(u64::MAX as u128) as u64;
        if elapsed > self.window_duration && window.last_sample_elapsed_ms >= nominal_window_ms {
            return;
        }
        // The marker fixes the global window even if election is late. Begin
        // per-receiver counts as soon as the client publishes its identity.
        if self.observer_id.get().is_none() && elapsed < self.window_duration {
            if let Some(id) = self
                .observer_file
                .as_ref()
                .and_then(|path| std::fs::read_to_string(path).ok())
                .and_then(|s| s.trim().parse().ok())
            {
                let _ = self.observer_id.set(id);
            }
        }
        let elapsed_ms = elapsed.as_millis().min(u64::MAX as u128) as u64;
        if elapsed < self.window_duration
            && elapsed_ms.saturating_sub(window.last_sample_elapsed_ms) < 5_000
        {
            return;
        }
        window.last_sample_elapsed_ms = elapsed_ms;
        self.write_global_sample(elapsed_ms, counters);
        let counts = std::mem::take(&mut window.pair_counts);
        let Some(observer_id) = self.observer_id.get() else {
            return;
        };
        let receiver_tracking = tracking.get(observer_id).map(|row| Arc::clone(row.value()));
        let receiver_tracking = receiver_tracking.as_ref().map(|row| row.lock());
        let mut rows = String::with_capacity(states.len().saturating_mul(160));
        for entry in states.iter() {
            let sender_id = *entry.key();
            let sender = entry.value();
            let pair = receiver_tracking
                .as_ref()
                .and_then(|state| state.senders.get(&sender_id));
            let count = counts.get(&sender_id).copied().unwrap_or_default();
            let (last_seen, last_sent, baseline_quality) = pair
                .map(|value| {
                    (
                        value.last_seen_generation,
                        value.last_sent_ms,
                        value.baseline_quality,
                    )
                })
                .unwrap_or((0, 0, u8::MAX));
            rows.push_str(&format!(
                "{elapsed_ms},{},{},{},{},{},{},{},{last_seen},{last_sent},{baseline_quality},{},{},{},{},{},{},{},{}\n",
                observer_id,
                sender_id,
                sender.generation,
                sender.last_inbound_sequence,
                sender.current.outbound_sequence,
                sender.keyframe_generation,
                sender.current_is_keyframe(),
                count.built_full,
                count.built_delta,
                count.queue_ok_full,
                count.queue_ok_delta,
                count.quality[0],
                count.quality[1],
                count.quality[2],
                count.quality[3],
            ));
        }
        if !rows.is_empty() {
            if let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.output_path)
            {
                use std::io::Write;
                let _ = file.write_all(rows.as_bytes());
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct BsrProfilerSnapshot {
    pub captured_at: SystemTime,
    pub ticks: u64,
    pub messages: u64,
    pub sends: u64,
    pub pre_serializations: u64,
    pub pre_serializations_skipped: u64,
    pub drain_micros: u64,
    pub process_micros: u64,
    pub distance_micros: u64,
    pub update_micros: u64,
    pub trigger_micros: u64,
    pub bundles_emitted: u64,
    pub bundle_messages: u64,
    pub bundle_tail_uncompressed: u64,
    pub bundle_fallbacks: u64,
    pub bundle_retries: u64,
    pub bundle_raw_bytes: u64,
    pub bundle_compressed_bytes: u64,
    pub bundle_deflate_micros: u64,
    pub bundle_zstd_emitted: u64,
    pub bundle_zstd_raw_bytes: u64,
    pub bundle_zstd_compressed_bytes: u64,
    pub bundle_zstd_micros: u64,
}

#[derive(Debug, Default)]
struct BsrProfiler {
    enabled: AtomicBool,
    last_capture_micros: AtomicU64,
    drain_micros: AtomicU64,
    process_micros: AtomicU64,
    distance_micros: AtomicU64,
    update_micros: AtomicU64,
    trigger_micros: AtomicU64,
    tick_count: AtomicU64,
    messages_processed: AtomicU64,
    send_count: AtomicU64,
    pre_serializations: AtomicU64,
    pre_serializations_skipped: AtomicU64,
    bundles_emitted: AtomicU64,
    bundle_messages: AtomicU64,
    bundle_raw_bytes: AtomicU64,
    bundle_compressed_bytes: AtomicU64,
    bundle_deflate_micros: AtomicU64,
    bundle_zstd_emitted: AtomicU64,
    bundle_zstd_raw_bytes: AtomicU64,
    bundle_zstd_compressed_bytes: AtomicU64,
    bundle_zstd_micros: AtomicU64,
    bundle_retries: AtomicU64,
    bundle_fallbacks: AtomicU64,
    bundle_tail_uncompressed: AtomicU64,
    latest: parking_lot::RwLock<Option<BsrProfilerSnapshot>>,
}

impl BsrProfiler {
    const CAPTURE_INTERVAL_MICROS: u64 = 5_000_000;

    fn new(enabled: bool) -> Self {
        let profiler = Self::default();
        profiler.enabled.store(enabled, Ordering::Relaxed);
        profiler
            .last_capture_micros
            .store(now_micros(), Ordering::Relaxed);
        profiler
    }

    fn set_enabled(&self, enabled: bool) {
        let was_enabled = self.enabled.load(Ordering::Relaxed);
        if enabled && !was_enabled {
            self.reset_window();
            *self.latest.write() = None;
            self.last_capture_micros
                .store(now_micros(), Ordering::Relaxed);
        }
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    fn reset_window(&self) {
        self.drain_micros.store(0, Ordering::Relaxed);
        self.process_micros.store(0, Ordering::Relaxed);
        self.distance_micros.store(0, Ordering::Relaxed);
        self.update_micros.store(0, Ordering::Relaxed);
        self.trigger_micros.store(0, Ordering::Relaxed);
        self.tick_count.store(0, Ordering::Relaxed);
        self.messages_processed.store(0, Ordering::Relaxed);
        self.send_count.store(0, Ordering::Relaxed);
        self.pre_serializations.store(0, Ordering::Relaxed);
        self.pre_serializations_skipped.store(0, Ordering::Relaxed);
        self.bundles_emitted.store(0, Ordering::Relaxed);
        self.bundle_messages.store(0, Ordering::Relaxed);
        self.bundle_raw_bytes.store(0, Ordering::Relaxed);
        self.bundle_compressed_bytes.store(0, Ordering::Relaxed);
        self.bundle_deflate_micros.store(0, Ordering::Relaxed);
        self.bundle_zstd_emitted.store(0, Ordering::Relaxed);
        self.bundle_zstd_raw_bytes.store(0, Ordering::Relaxed);
        self.bundle_zstd_compressed_bytes
            .store(0, Ordering::Relaxed);
        self.bundle_zstd_micros.store(0, Ordering::Relaxed);
        self.bundle_retries.store(0, Ordering::Relaxed);
        self.bundle_fallbacks.store(0, Ordering::Relaxed);
        self.bundle_tail_uncompressed.store(0, Ordering::Relaxed);
    }

    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    fn add_phase_micros(&self, phase: BsrPhase, micros: u64) {
        if !self.enabled() {
            return;
        }
        phase.counter(self).fetch_add(micros, Ordering::Relaxed);
    }

    fn add_tick(&self, messages: u64) {
        if !self.enabled() {
            return;
        }
        self.tick_count.fetch_add(1, Ordering::Relaxed);
        self.messages_processed
            .fetch_add(messages, Ordering::Relaxed);
    }

    fn add_sends(&self, sends: u64) {
        if self.enabled() {
            self.send_count.fetch_add(sends, Ordering::Relaxed);
        }
    }

    fn add_pre_serializations(&self, count: u64) {
        if self.enabled() {
            self.pre_serializations.fetch_add(count, Ordering::Relaxed);
        }
    }

    fn add_bundle_emitted(
        &self,
        messages: u64,
        raw_bytes: u64,
        compressed_bytes: u64,
        deflate_micros: u64,
        is_zstd: bool,
    ) {
        if !self.enabled() {
            return;
        }
        self.bundles_emitted.fetch_add(1, Ordering::Relaxed);
        self.bundle_messages.fetch_add(messages, Ordering::Relaxed);
        self.bundle_raw_bytes
            .fetch_add(raw_bytes, Ordering::Relaxed);
        self.bundle_compressed_bytes
            .fetch_add(compressed_bytes, Ordering::Relaxed);
        self.bundle_deflate_micros
            .fetch_add(deflate_micros, Ordering::Relaxed);
        if is_zstd {
            self.bundle_zstd_emitted.fetch_add(1, Ordering::Relaxed);
            self.bundle_zstd_raw_bytes
                .fetch_add(raw_bytes, Ordering::Relaxed);
            self.bundle_zstd_compressed_bytes
                .fetch_add(compressed_bytes, Ordering::Relaxed);
            self.bundle_zstd_micros
                .fetch_add(deflate_micros, Ordering::Relaxed);
        }
    }

    fn add_bundle_tail_uncompressed(&self, messages: u64) {
        if self.enabled() {
            self.bundle_tail_uncompressed
                .fetch_add(messages, Ordering::Relaxed);
        }
    }

    fn add_bundle_retry(&self) {
        if self.enabled() {
            self.bundle_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn add_bundle_fallback(&self) {
        if self.enabled() {
            self.bundle_fallbacks.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn latest(&self) -> Option<BsrProfilerSnapshot> {
        self.latest.read().clone()
    }

    fn try_capture_window(&self) {
        if !self.enabled() {
            return;
        }
        let now = now_micros();
        let last = self.last_capture_micros.load(Ordering::Relaxed);
        if now.saturating_sub(last) < Self::CAPTURE_INTERVAL_MICROS {
            return;
        }
        if self
            .last_capture_micros
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        let ticks = self.tick_count.swap(0, Ordering::Relaxed);
        if ticks == 0 {
            return;
        }
        let msgs = self.messages_processed.swap(0, Ordering::Relaxed);
        let sends = self.send_count.swap(0, Ordering::Relaxed);
        let pre_ser = self.pre_serializations.swap(0, Ordering::Relaxed);
        let pre_skip = self.pre_serializations_skipped.swap(0, Ordering::Relaxed);

        let drain_micros = self.drain_micros.swap(0, Ordering::Relaxed);
        let process_micros = self.process_micros.swap(0, Ordering::Relaxed);
        let distance_micros = self.distance_micros.swap(0, Ordering::Relaxed);
        let update_micros = self.update_micros.swap(0, Ordering::Relaxed);
        let trigger_micros = self.trigger_micros.swap(0, Ordering::Relaxed);
        let b_emit = self.bundles_emitted.swap(0, Ordering::Relaxed);
        let b_msg = self.bundle_messages.swap(0, Ordering::Relaxed);
        let b_raw = self.bundle_raw_bytes.swap(0, Ordering::Relaxed);
        let b_comp = self.bundle_compressed_bytes.swap(0, Ordering::Relaxed);
        let b_deflate_micros = self.bundle_deflate_micros.swap(0, Ordering::Relaxed);
        let b_zstd_emit = self.bundle_zstd_emitted.swap(0, Ordering::Relaxed);
        let b_zstd_raw = self.bundle_zstd_raw_bytes.swap(0, Ordering::Relaxed);
        let b_zstd_comp = self.bundle_zstd_compressed_bytes.swap(0, Ordering::Relaxed);
        let b_zstd_micros = self.bundle_zstd_micros.swap(0, Ordering::Relaxed);
        let b_retry = self.bundle_retries.swap(0, Ordering::Relaxed);
        let b_fallback = self.bundle_fallbacks.swap(0, Ordering::Relaxed);
        let b_tail = self.bundle_tail_uncompressed.swap(0, Ordering::Relaxed);

        *self.latest.write() = Some(BsrProfilerSnapshot {
            captured_at: SystemTime::now(),
            ticks,
            messages: msgs,
            sends,
            pre_serializations: pre_ser,
            pre_serializations_skipped: pre_skip,
            drain_micros,
            process_micros,
            distance_micros,
            update_micros,
            trigger_micros,
            bundles_emitted: b_emit,
            bundle_messages: b_msg,
            bundle_tail_uncompressed: b_tail,
            bundle_fallbacks: b_fallback,
            bundle_retries: b_retry,
            bundle_raw_bytes: b_raw,
            bundle_compressed_bytes: b_comp,
            bundle_deflate_micros: b_deflate_micros,
            bundle_zstd_emitted: b_zstd_emit,
            bundle_zstd_raw_bytes: b_zstd_raw,
            bundle_zstd_compressed_bytes: b_zstd_comp,
            bundle_zstd_micros: b_zstd_micros,
        });
    }
}

#[derive(Debug, Clone, Copy)]
enum BsrPhase {
    Drain,
    Process,
    Distance,
    Update,
    Trigger,
}

impl BsrPhase {
    fn counter(self, profiler: &BsrProfiler) -> &AtomicU64 {
        match self {
            Self::Drain => &profiler.drain_micros,
            Self::Process => &profiler.process_micros,
            Self::Distance => &profiler.distance_micros,
            Self::Update => &profiler.update_micros,
            Self::Trigger => &profiler.trigger_micros,
        }
    }
}

#[derive(Debug, Default)]
struct BytePool {
    shards: Vec<parking_lot::Mutex<Vec<Vec<u8>>>>,
    next_shard: AtomicU64,
}

impl BytePool {
    const SHARD_COUNT: usize = 32;
    const MAX_RETAINED_BUFFERS: usize = 4096;
    const MAX_RETAINED_CAPACITY: usize = 64 * 1024;

    fn new() -> Self {
        Self {
            shards: (0..Self::SHARD_COUNT)
                .map(|_| parking_lot::Mutex::new(Vec::new()))
                .collect(),
            next_shard: AtomicU64::new(0),
        }
    }

    fn take(&self, size: usize) -> Vec<u8> {
        let start = self.next_index();
        for offset in 0..Self::SHARD_COUNT {
            let index = (start + offset) % Self::SHARD_COUNT;
            let mut buffers = self.shards[index].lock();
            if let Some(buffer_index) = buffers.iter().position(|buffer| buffer.capacity() >= size)
            {
                let mut buffer = buffers.swap_remove(buffer_index);
                buffer.clear();
                buffer.resize(size, 0);
                return buffer;
            }
        }
        vec![0; size]
    }

    fn put(&self, mut buffer: Vec<u8>) {
        if buffer.capacity() > Self::MAX_RETAINED_CAPACITY {
            return;
        }
        buffer.clear();
        let mut buffers = self.shards[self.next_index()].lock();
        if buffers.len() < Self::MAX_RETAINED_BUFFERS / Self::SHARD_COUNT {
            buffers.push(buffer);
        }
    }

    fn next_index(&self) -> usize {
        self.next_shard.fetch_add(1, Ordering::Relaxed) as usize % Self::SHARD_COUNT
    }
}

#[derive(Debug, Clone)]
pub struct AvatarSyncSystem {
    inner: Arc<AvatarSyncInner>,
}

#[derive(Debug)]
pub struct AvatarSyncInner {
    memory_reclaim: parking_lot::RwLock<Option<crate::memory_reclaim::MemoryReclaimEpoch>>,
    distance_offload: parking_lot::Mutex<DistanceOffload>,
    config: parking_lot::RwLock<Arc<AvatarRuntimeConfig>>,
    // Read guards cover admission/state commits and tracking row attachment.
    // Receiver locks serialize sender teardown without holding this gate.
    // Tokens reject work drained or snapshotted before a peer ID is reused.
    live_players: parking_lot::RwLock<PeerIdMap<u64>>,
    membership_generation: AtomicU64,
    states: DashMap<PeerId, Arc<PlayerAvatarState>>,
    pending: DashMap<PeerId, PendingPoses>,
    tracking: DashMap<PeerId, TrackingRow>,
    bundle_ratios: DashMap<PeerId, f32>,
    generation: AtomicU64,
    monotonic_origin: Instant,
    slice_state: parking_lot::Mutex<SliceState>,
    payload_pool: BytePool,
    counters: AvatarSyncCounters,
    profiler: BsrProfiler,
    collect_extended_metrics: AtomicBool,
    bypass_reduction_ids: DashMap<PeerId, ()>,
    diagnostics: Option<AvatarSyncDiagnostics>,
}

impl std::ops::Deref for AvatarSyncSystem {
    type Target = AvatarSyncInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl AvatarSyncSystem {
    pub fn new(config: AvatarSyncConfig) -> Self {
        let profiler_enabled = config.enable_bsr_profiling;
        let collect_extended_metrics = config.collect_extended_metrics;
        Self {
            inner: Arc::new(AvatarSyncInner {
                memory_reclaim: parking_lot::RwLock::new(None),
                distance_offload: parking_lot::Mutex::new(DistanceOffload::default()),
                config: parking_lot::RwLock::new(Arc::new(AvatarRuntimeConfig::new(config))),
                live_players: parking_lot::RwLock::new(PeerIdMap::default()),
                membership_generation: AtomicU64::new(0),
                states: DashMap::new(),
                pending: DashMap::new(),
                tracking: DashMap::new(),
                bundle_ratios: DashMap::new(),
                generation: AtomicU64::new(1),
                monotonic_origin: Instant::now(),
                slice_state: parking_lot::Mutex::new(SliceState {
                    slice_count: 1,
                    cycle: None,
                    tick_period_ms: AVATAR_TICK_INTERVAL_MS,
                    smoothed_tick_micros: 0,
                    last_completed_cycle_micros: 0,
                }),
                payload_pool: BytePool::new(),
                counters: AvatarSyncCounters::default(),
                profiler: BsrProfiler::new(profiler_enabled),
                collect_extended_metrics: AtomicBool::new(collect_extended_metrics),
                bypass_reduction_ids: DashMap::new(),
                diagnostics: AvatarSyncDiagnostics::from_env(),
            }),
        }
    }

    pub fn set_memory_reclaim_epoch(&self, epoch: crate::memory_reclaim::MemoryReclaimEpoch) {
        *self.memory_reclaim.write() = Some(epoch);
    }

    pub(crate) fn poll_memory_reclaim(&self) {
        if let Some(epoch) = self.memory_reclaim.read().as_ref() {
            epoch.poll_current_thread();
        }
    }

    pub fn set_offloaded_pairs(&mut self, offloaded_pairs: Arc<DashMap<u64, ()>>) {
        Arc::make_mut(&mut *self.config.write()).offloaded_pairs = offloaded_pairs;
    }

    pub async fn stop_compute_offload(&self) {
        let threads = self.distance_offload.lock().stop();
        if !threads.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for thread in threads {
                    let _ = thread.join();
                }
            })
            .await;
        }
    }

    pub fn update_config(&self, config: AvatarSyncConfig) {
        {
            let mut state = self.slice_state.lock();
            state.slice_count = state
                .slice_count
                .clamp(config.min_receiver_slices, config.max_receiver_slices);
        }
        self.profiler.set_enabled(config.enable_bsr_profiling);
        self.collect_extended_metrics
            .store(config.collect_extended_metrics, Ordering::Relaxed);
        Arc::make_mut(&mut *self.config.write()).replace(config);
    }

    fn extended_metrics_enabled(&self) -> bool {
        self.collect_extended_metrics.load(Ordering::Relaxed) || self.diagnostics.is_some()
    }

    /// Called once admission succeeds, before accepting avatar updates.
    pub fn register_player(&self, peer_id: PeerId) {
        let mut live = self.live_players.write();
        if live.contains_key(&peer_id) {
            return;
        }
        let incarnation = self.generation.fetch_add(1, Ordering::Relaxed);
        live.insert(peer_id, incarnation);
        self.membership_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn is_player_registered(&self, peer_id: PeerId) -> bool {
        self.live_players.read().contains_key(&peer_id)
    }

    pub fn upsert_from_channel_payload(
        &self,
        peer_id: PeerId,
        channel: u8,
        payload: &[u8],
    ) -> Result<()> {
        let live = self.live_players.read();
        let Some(&incarnation) = live.get(&peer_id) else {
            return Ok(());
        };
        if payload.is_empty() {
            return Ok(());
        }
        if self.extended_metrics_enabled() {
            self.counters
                .inbound_updates
                .fetch_add(1, Ordering::Relaxed);
        }
        let quality = basis_protocol::channels::quality_from_channel(channel);
        let quality = match quality {
            0 => BitQuality::VeryLow,
            1 => BitQuality::Low,
            2 => BitQuality::Medium,
            _ => BitQuality::High,
        };
        let expected = quality.payload_len();
        if payload.len() < 1 + expected {
            anyhow::bail!(
                "avatar payload too small for {:?}: got {}, need {}",
                quality,
                payload.len(),
                1 + expected
            );
        }
        let fixed_end = 1 + expected;
        let retained_len = if basis_protocol::channels::channel_has_additional_data(channel) {
            validate_additional_avatar_data(&payload[fixed_end..])?;
            payload.len()
        } else {
            fixed_end
        };
        let mut pooled = self.payload_pool.take(retained_len);
        pooled.copy_from_slice(&payload[..retained_len]);
        let update = PendingAvatarUpdate {
            incarnation,
            channel,
            payload: pooled,
        };
        use dashmap::mapref::entry::Entry;
        match self.pending.entry(peer_id) {
            Entry::Vacant(slot) => {
                // A stale first arrival must not become the sequence reference for
                // this burst. Wrapping sequence comparisons are not transitive.
                if self.states.get(&peer_id).is_some_and(|state| {
                    !newer_sequence(update.payload[0], state.last_inbound_sequence)
                }) {
                    drop(slot);
                    self.payload_pool.put(update.payload);
                    return Ok(());
                }
                slot.insert(PendingPoses {
                    latest: update,
                    earlier: Vec::new(),
                });
            }
            Entry::Occupied(mut slot) => {
                // The live-player read guard prevents ID reuse until we leave.
                let queue = slot.get_mut();
                debug_assert_eq!(queue.latest.incarnation, incarnation);
                if !newer_sequence(update.payload[0], queue.latest.payload[0]) {
                    drop(slot);
                    self.payload_pool.put(update.payload);
                    return Ok(());
                }
                let dropped =
                    (queue.earlier.len() == MAX_PENDING_POSES - 1).then(|| queue.earlier.remove(0));
                queue
                    .earlier
                    .push(std::mem::replace(&mut queue.latest, update));
                drop(slot);
                if self.extended_metrics_enabled() {
                    if dropped.is_some() {
                        self.counters
                            .pending_replacements
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.counters
                            .pending_buffered
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                if let Some(old) = dropped {
                    self.payload_pool.put(old.payload);
                }
            }
        }
        Ok(())
    }

    #[inline]
    fn monotonic_millis(&self) -> u64 {
        self.monotonic_origin.elapsed().as_millis() as u64
    }

    fn tracking_rows(&self) -> Vec<TrackingRow> {
        self.tracking
            .iter()
            .map(|row| Arc::clone(row.value()))
            .collect()
    }

    pub fn set_bypass_reduction(&self, sender_id: PeerId, enabled: bool) {
        let incarnation = {
            let live = self.live_players.read();
            let Some(&incarnation) = live.get(&sender_id) else {
                return;
            };
            if enabled {
                self.bypass_reduction_ids.insert(sender_id, ());
            } else {
                self.bypass_reduction_ids.remove(&sender_id);
            }
            incarnation
        };
        for receiver in self.tracking_rows() {
            receiver
                .lock()
                .senders
                .reset_sender_baseline(sender_id, incarnation);
        }
    }

    pub fn request_keyframe(&self, sender_id: PeerId, receiver_id: PeerId) {
        let (incarnation, receiver) = {
            let live = self.live_players.read();
            let Some(&incarnation) = live.get(&sender_id) else {
                return;
            };
            if !live.contains_key(&receiver_id) {
                return;
            }
            let Some(receiver) = self
                .tracking
                .get(&receiver_id)
                .map(|row| Arc::clone(row.value()))
            else {
                return;
            };
            (incarnation, receiver)
        };
        receiver
            .lock()
            .senders
            .reset_sender_baseline(sender_id, incarnation);
    }

    pub fn remove_player(&self, peer_id: PeerId) {
        let incarnation = {
            let mut live = self.live_players.write();
            let incarnation = live.remove(&peer_id);
            if incarnation.is_some() {
                self.membership_generation.fetch_add(1, Ordering::Relaxed);
            }
            self.states.remove(&peer_id);
            if let Some((_, pending)) = self.pending.remove(&peer_id) {
                for update in pending.into_updates() {
                    self.payload_pool.put(update.payload);
                }
            }
            // Rows have independent ownership: removal never waits for encoding
            // while holding the admission lock. In-flight rows cannot reattach.
            self.tracking.remove(&peer_id);
            self.bundle_ratios.remove(&peer_id);
            self.bypass_reduction_ids.remove(&peer_id);
            incarnation
        };
        if let Some(incarnation) = incarnation {
            for row in self.tracking_rows() {
                let mut row = row.lock();
                if row
                    .senders
                    .get(&peer_id)
                    .is_some_and(|sender| sender.incarnation == incarnation)
                {
                    row.senders.remove(&peer_id);
                }
            }
        }
    }

    /// Release capacities accumulated during a large session after population settles.
    /// Active avatar frames and receiver baselines remain intact.
    pub fn reclaim_idle_capacity(&self) {
        {
            let mut live = self.live_players.write();
            live.shrink_to_fit();
            self.states.shrink_to_fit();
            self.pending.shrink_to_fit();
            self.tracking.shrink_to_fit();
            self.bundle_ratios.shrink_to_fit();
            self.bypass_reduction_ids.shrink_to_fit();
            self.slice_state.lock().cycle = None;
            for shard in &self.payload_pool.shards {
                let mut buffers = shard.lock();
                buffers.clear();
                buffers.shrink_to_fit();
            }
        }
        for row in self.tracking_rows() {
            row.lock().senders.shrink_to_fit();
        }
    }

    pub fn player_position(&self, peer_id: PeerId) -> Option<[f32; 3]> {
        self.states.get(&peer_id).map(|state| state.position)
    }

    pub fn bsr_profile_snapshot(&self) -> Option<BsrProfilerSnapshot> {
        self.profiler.latest()
    }

    pub fn stats(&self) -> AvatarSyncStats {
        let state = self.slice_state.lock();
        let runtime = self.config.read();
        let config = &runtime.settings;
        let tick_count = self.counters.tick_count.load(Ordering::Relaxed);
        let avg_tick_micros = self
            .counters
            .tick_micros
            .load(Ordering::Relaxed)
            .checked_div(tick_count)
            .unwrap_or(0);
        let send = runtime.workers.lock().stats();
        AvatarSyncStats {
            send,
            gpu_distance: self.distance_offload.lock().stats(),
            inbound_updates: self.counters.inbound_updates.load(Ordering::Relaxed),
            pending_replacements: self.counters.pending_replacements.load(Ordering::Relaxed),
            pending_buffered: self.counters.pending_buffered.load(Ordering::Relaxed),
            outbound_messages: self.counters.outbound_messages.load(Ordering::Relaxed),
            outbound_logical_avatar_sends: self
                .counters
                .outbound_logical_avatar_sends
                .load(Ordering::Relaxed),
            outbound_batches: self.counters.outbound_batches.load(Ordering::Relaxed),
            active_states: self.states.len(),
            pending_updates: self.pending.iter().map(|e| 1 + e.earlier.len()).sum(),
            slice_count: state
                .cycle
                .as_ref()
                .map_or(state.slice_count, |cycle| cycle.slice_count),
            tick_count,
            build_micros: self.counters.build_micros.load(Ordering::Relaxed),
            flush_micros: self.counters.flush_micros.load(Ordering::Relaxed),
            max_tick_micros: self.counters.max_tick_micros.load(Ordering::Relaxed),
            avg_tick_micros,
            tick_period_ms: state.tick_period_ms,
            smoothed_tick_micros: state.smoothed_tick_micros,
            receiver_cycle_micros: state.last_completed_cycle_micros,
            tick_budget_micros: (config.tick_budget_ms.max(1.0) * 1000.0) as u64,
            receiver_cycle_budget_micros: (config.receiver_cycle_budget_ms.max(1.0) * 1000.0)
                as u64,
        }
    }

    pub fn spawn_tick_loop<F>(
        &self,
        transport: TransportHandle,
        shutdown: Arc<AtomicBool>,
        peer_snapshot: F,
    ) -> std::io::Result<thread::JoinHandle<()>>
    where
        F: Fn() -> Vec<PeerId> + Send + Sync + 'static,
    {
        let transport = transport.dedicated_unreliable_sender()?;
        let system = self.clone();
        thread::Builder::new()
            .name("BSR-TickLoop".to_string())
            .spawn(move || {
                set_avatar_thread_priority();
                let spin_reserve = Duration::from_micros(TICK_SPIN_RESERVE_MICROS);
                while !shutdown.load(Ordering::Relaxed) {
                    system.poll_memory_reclaim();
                    let started = Instant::now();
                    if let Err(err) = system.flush_tick(&transport, &peer_snapshot) {
                        warn!("avatar sync tick failed: {err:#}");
                    }
                    let tick = Duration::from_millis(system.slice_state.lock().tick_period_ms);
                    let elapsed = started.elapsed();
                    if elapsed + spin_reserve < tick {
                        thread::sleep(tick - elapsed - spin_reserve);
                    }
                    while started.elapsed() < tick {
                        if shutdown.load(Ordering::Relaxed) {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                }
            })
    }

    fn flush_tick<F>(&self, transport: &TransportHandle, peer_snapshot: &F) -> Result<()>
    where
        F: Fn() -> Vec<PeerId>,
    {
        if let Some(diagnostics) = self.diagnostics.as_ref() {
            diagnostics.maybe_emit(&self.counters, &self.states, &self.tracking);
        }
        let runtime_config = Arc::clone(&self.config.read());
        let config = &runtime_config.settings;
        let collect_extended_metrics = self.extended_metrics_enabled();
        let tick_start = Instant::now();
        let now_ms = self.monotonic_millis();
        let messages_processed = self.process_pending_updates(config);
        let peers = peer_snapshot();
        let mut peer_states = Vec::with_capacity(peers.len());
        for peer in &peers {
            if let Some(state) = self.states.get(peer) {
                peer_states.push((*peer, Arc::clone(state.value())));
            }
        }
        // Match the direct-index sender tracking rows and keep peers using the
        // same wire ID width together in compressed groups.
        peer_states.sort_unstable_by_key(|(id, _)| *id);
        let receiver_plan = self.advance_slice_state(&peer_states, config);
        let workers = runtime_config.workers.lock().begin(
            tick_start,
            peer_states.len(),
            receiver_plan.receiver_cycle,
            receiver_plan.tick_period_ms,
        );
        let large_room = config.enable_bundle_compression
            && !self.profiler.enabled()
            && (128..=4096).contains(&peer_states.len());
        // Colocated rooms share identical quality/interval tokens across receivers, so
        // 16-receiver cohorts compress once per cohort. Spread-out rooms have per-pair
        // distance intervals that fragment cohort trees and miss per-bundle caches, so
        // direct full-MTU per-receiver bundling avoids tree/DashMap overhead and packs
        // tighter datagrams.
        let use_cohorts = large_room && peers_are_colocated(&peer_states, config.high_distance_sq);
        let distance_start = Instant::now();
        let distance_peers = if cfg!(feature = "gpu") && config.enable_compute_offload {
            peer_states
                .iter()
                .map(|(id, state)| DistancePeer {
                    id: *id,
                    incarnation: state.incarnation,
                    position: [state.position[0], state.position[1], state.position[2], 0.0],
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let distance_bucket = self.distance_offload.lock().advance(
            OffloadSettings {
                enabled: config.enable_compute_offload,
                device: config.compute_device.clone(),
                interval_ticks: config.compute_distance_update_interval_ticks,
                policy: reduction_policy(config),
            },
            &distance_peers,
        );
        let gpu_sender_indices = distance_bucket
            .as_ref()
            .map(|bucket| bucket.sender_indices(&distance_peers))
            .unwrap_or_default();
        self.profiler.add_phase_micros(
            BsrPhase::Distance,
            distance_start.elapsed().as_micros() as u64,
        );
        if receiver_plan.receivers.is_empty() {
            let tick_micros = tick_start.elapsed().as_micros() as u64;
            if collect_extended_metrics {
                self.counters
                    .tick_micros
                    .fetch_add(tick_micros, Ordering::Relaxed);
                self.counters.tick_count.fetch_add(1, Ordering::Relaxed);
                update_max_atomic(&self.counters.max_tick_micros, tick_micros);
            }
            self.adapt_slice_count(tick_micros, config, Instant::now());
            return Ok(());
        }
        let build_start = Instant::now();
        // Share the census only within this immutable tick roster. Receiver builds
        // validate its epoch under the admission gate and refresh after a join/leave.
        let live_sender_snapshot = self.live_sender_snapshot(&peer_states);
        // A tick owns one immutable sender snapshot, so identical bundle chunks can
        // share their encoded bytes across all receiver builds in this tick.
        let bundle_cache = AvatarBundleCache {
            codec: runtime_config.codec_for_tick(large_room),
            large_room,
            ..AvatarBundleCache::default()
        };
        let templates = use_cohorts.then(|| SenderTemplates::for_peers(&peer_states));
        let sender_generations: Vec<u64> = peer_states
            .iter()
            .map(|(_, state)| state.generation)
            .collect();
        let ctx = ReceiverBuildCtx {
            system: self,
            peers: &peer_states,
            sender_generations: Some(&sender_generations),
            config,
            policy: reduction_policy(config),
            now_ms,
            receiver_cycle: receiver_plan.receiver_cycle,
            effective_tick_interval_ms: receiver_plan.effective_tick_interval_ms,
            offloaded_pairs: (!runtime_config.offloaded_pairs.is_empty())
                .then_some(runtime_config.offloaded_pairs.as_ref()),
            bypass_empty: receiver_plan.bypass_empty,
            cache: &bundle_cache,
            live_snapshot: Some(&live_sender_snapshot),
            templates: templates.as_deref(),
        };
        let group_size = if use_cohorts {
            RECEIVER_COHORT_SIZE
        } else {
            RECEIVER_BUILD_MIN_BATCH
        };
        let jobs = workers.min(receiver_plan.receivers.len().div_ceil(group_size));
        let fixed_unreliable_limit = transport.fixed_unreliable_payload_limit();
        let receiver_groups = build_receiver_groups(
            &receiver_plan.receivers,
            group_size,
            jobs,
            |scratch: &mut ReceiverBuildScratch<'_>, receivers, out| {
                if use_cohorts {
                    scratch.begin_cohort(peer_states.len());
                }
                // Direct and cohort builds use the same session, MTU and GPU
                // snapshot. Only cohorts defer packetization and validation.
                let build = |(id, state): &PeerFrame| {
                    let session = transport.peer_session(*id)?;
                    let target = ReceiverTarget {
                        id: *id,
                        incarnation: state.incarnation,
                        position: state.position,
                        wire_budget: bundle_wire_budget(session.mtu()),
                        distance_row: distance_bucket.as_ref().and_then(|bucket| {
                            bucket.row(
                                &DistancePeer {
                                    id: *id,
                                    incarnation: state.incarnation,
                                    position: [0.0; 4],
                                },
                                &gpu_sender_indices,
                            )
                        }),
                    };
                    let batch = ctx.build(target, scratch)?;
                    Some((session, batch))
                };
                let finish = |group| ctx.finish_group_member(group, fixed_unreliable_limit, out);
                let batches = receivers.iter().filter_map(build);
                let Some(templates) = ctx.templates else {
                    batches.for_each(finish);
                    return;
                };
                let (sessions, mut rows): (Vec<_>, Vec<_>) = batches.unzip();
                if !rows.is_empty() {
                    scratch.cohort_active_indices.sort_unstable();
                    packetize_cohort(
                        &mut rows,
                        &scratch.cohort_active_indices,
                        &self.profiler,
                        config,
                        &bundle_cache,
                        templates,
                        &mut scratch.cohort_common,
                        &mut scratch.cohort_packets,
                    );
                }
                sessions.into_iter().zip(rows).for_each(finish);
            },
        );
        let build_elapsed = build_start.elapsed();
        let build_micros = build_elapsed.as_micros() as u64;
        if collect_extended_metrics || self.profiler.enabled() {
            // Count the final, MTU-filtered batches once, off the parallel build path.
            let mut logical = 0u64;
            let mut messages = 0u64;
            for (_, batch) in &receiver_groups {
                logical += batch.logical_sends as u64;
                messages += batch.sends.len() as u64;
            }
            self.profiler.add_sends(logical);
            if collect_extended_metrics {
                self.counters
                    .build_micros
                    .fetch_add(build_micros, Ordering::Relaxed);
                self.counters
                    .outbound_logical_avatar_sends
                    .fetch_add(logical, Ordering::Relaxed);
                self.counters
                    .outbound_messages
                    .fetch_add(messages, Ordering::Relaxed);
                self.counters
                    .outbound_batches
                    .fetch_add(receiver_groups.len() as u64, Ordering::Relaxed);
            }
        }
        self.profiler
            .add_phase_micros(BsrPhase::Update, build_micros);
        let flush_start = Instant::now();
        let flush_jobs = config.flush_jobs(jobs);
        let flush_result = flush_receiver_groups_parallel(
            transport.clone(),
            receiver_groups,
            self,
            flush_jobs,
            #[cfg(target_os = "linux")]
            config.sendmmsg,
        );
        let flush_elapsed = flush_start.elapsed();
        runtime_config.workers.lock().record_phases(
            peer_states.len() as u64 * receiver_plan.receivers.len() as u64,
            jobs,
            flush_jobs,
            receiver_plan.tick_period_ms,
            build_elapsed,
            flush_elapsed,
        );
        let flush_micros = flush_elapsed.as_micros() as u64;
        if collect_extended_metrics {
            self.counters
                .flush_micros
                .fetch_add(flush_micros, Ordering::Relaxed);
        }
        self.profiler
            .add_phase_micros(BsrPhase::Update, flush_micros);
        self.profiler.add_phase_micros(BsrPhase::Trigger, 0);
        let tick_elapsed = tick_start.elapsed();
        let tick_micros = tick_elapsed.as_micros() as u64;
        if collect_extended_metrics {
            self.counters
                .tick_micros
                .fetch_add(tick_micros, Ordering::Relaxed);
            self.counters.tick_count.fetch_add(1, Ordering::Relaxed);
            update_max_atomic(&self.counters.max_tick_micros, tick_micros);
        }
        self.profiler.add_tick(messages_processed as u64);
        self.adapt_slice_count(tick_micros, config, Instant::now());
        self.profiler.try_capture_window();
        flush_result
    }

    fn process_pending_updates(&self, config: &AvatarSyncConfig) -> usize {
        let drain_start = Instant::now();
        let keys = self
            .pending
            .iter()
            .map(|entry| *entry.key())
            .collect::<Vec<_>>();
        let updates = keys
            .into_iter()
            .filter_map(|peer_id| {
                self.pending
                    .remove(&peer_id)
                    .map(|(_, update)| (peer_id, update))
            })
            .collect::<Vec<_>>();
        self.profiler
            .add_phase_micros(BsrPhase::Drain, drain_start.elapsed().as_micros() as u64);
        if updates.is_empty() {
            return 0;
        }

        let process_start = Instant::now();
        // Each sender belongs to one worker. Preserve order within a burst.
        let process = |(peer_id, pending): (PeerId, PendingPoses)| {
            let count = 1 + pending.earlier.len();
            for update in pending.into_updates() {
                self.commit_processed_update(process_pending_update(peer_id, update), config);
            }
            count
        };
        // Small bursts finish faster inline than waking the Rayon pool.
        let update_count = if updates.len() < 256 {
            updates.into_iter().map(process).sum()
        } else {
            updates.into_par_iter().with_min_len(64).map(process).sum()
        };
        self.profiler.add_phase_micros(
            BsrPhase::Process,
            process_start.elapsed().as_micros() as u64,
        );
        update_count
    }

    fn commit_processed_update(&self, update: ProcessedAvatarUpdate, config: &AvatarSyncConfig) {
        let live = self.live_players.read();
        if live.get(&update.peer_id) != Some(&update.incarnation) {
            self.payload_pool.put(update.payload);
            return;
        }
        let generation = self.generation.fetch_add(1, Ordering::Relaxed);
        let frame = |sequence| {
            LazyQualityFrame::new(
                &self.profiler,
                update.peer_id,
                sequence,
                update.quality,
                &update.payload[1..1 + update.payload_len],
                &update.payload[1 + update.payload_len..],
                config.strip_additional_data_at_low_quality,
            )
        };
        if let Some(mut existing) = self.states.get_mut(&update.peer_id) {
            if newer_sequence(update.inbound_sequence, existing.last_inbound_sequence) {
                if let Ok(frame) = frame(existing.current.outbound_sequence.wrapping_add(1)) {
                    let state = Arc::make_mut(&mut existing);
                    state.advance_frame(
                        frame,
                        generation,
                        config,
                        Instant::now(),
                        &self.payload_pool,
                    );
                    state.last_inbound_sequence = update.inbound_sequence;
                    state.position = update.position;
                }
            }
            drop(existing);
            self.payload_pool.put(update.payload);
            return;
        }
        if let Ok(frame) = frame(0) {
            self.states.insert(
                update.peer_id,
                Arc::new(PlayerAvatarState::new(
                    update.incarnation,
                    update.position,
                    generation,
                    update.inbound_sequence,
                    frame,
                    Instant::now(),
                )),
            );
        }
        self.payload_pool.put(update.payload);
    }

    fn live_sender_snapshot<'a>(&self, peer_states: &'a [PeerFrame]) -> LiveSenderSnapshot<'a> {
        let live = self.live_players.read();
        LiveSenderSnapshot {
            peer_states,
            live_senders: peer_states
                .iter()
                .map(|(id, state)| live.get(id) == Some(&state.incarnation))
                .collect(),
            membership_generation: self.membership_generation.load(Ordering::Relaxed),
        }
    }

    fn commit_or_rollback_receiver_batch(
        &self,
        receiver: PeerId,
        commit: &ReceiverCommit,
        ratio: Option<f32>,
        mut sent: impl Iterator<Item = (PeerId, u64)>,
    ) -> bool {
        let live = self.live_players.read();
        if live.get(&receiver) != Some(&commit.incarnation) {
            return false;
        }
        // Both generation reads are under the admission lock. Only a changed
        // generation requires revalidating the senders actually in this batch.
        if self.membership_generation.load(Ordering::Relaxed) != commit.membership_generation
            && sent.any(|(id, incarnation)| live.get(&id) != Some(&incarnation))
        {
            drop(live);
            // Never wait on a receiver while holding the admission gate.
            commit.row.lock().senders.reset_all_baselines();
            return false;
        }
        if let Some(ratio) = ratio.filter(|ratio| {
            commit
                .previous_ratio
                .is_none_or(|old| (ratio - old).abs() > 0.005)
        }) {
            self.bundle_ratios.insert(receiver, ratio);
        }
        true
    }

    fn advance_slice_state(
        &self,
        peer_states: &[PeerFrame],
        config: &AvatarSyncConfig,
    ) -> ReceiverSlicePlan {
        let bypass_empty = self.bypass_reduction_ids.is_empty();
        let mut state = self.slice_state.lock();

        let mut fresh_cycle = false;
        if peer_states.len() <= 1 {
            // There is no recipient work with zero or one authenticated active avatar.
            // Terminate the old roster instead of letting departed peers linger in it.
            state.cycle = None;
        } else if state
            .cycle
            .as_ref()
            .is_none_or(|cycle| cycle.cursor >= cycle.roster.len())
        {
            // Membership is frozen for one bounded cycle. New arrivals join at the next
            // boundary; departures are skipped as their IDs are resolved below.
            let roster = peer_states
                .iter()
                .map(|(peer_id, avatar)| (*peer_id, avatar.incarnation))
                .collect::<Vec<_>>();
            let minimum = config.min_receiver_slices.max(1);
            let maximum = config.max_receiver_slices.max(minimum).min(MAX_SLICE_COUNT);
            state.slice_count = state.slice_count.clamp(minimum, maximum);
            let started_at = Instant::now();
            if let Some(previous) = &state.cycle {
                // Start to start includes the final paced wait and scheduling jitter.
                state.last_completed_cycle_micros =
                    started_at.duration_since(previous.started_at).as_micros() as u64;
            }
            state.cycle = Some(ReceiverCycle {
                roster,
                cursor: 0,
                slice_count: state.slice_count,
                started_at,
            });
            fresh_cycle = true;
        }

        let mut selected = Vec::new();
        let receiver_cycle = if let Some(cycle) = state.cycle.as_mut() {
            if fresh_cycle && cycle.slice_count == 1 {
                cycle.cursor = cycle.roster.len();
                selected = peer_states.to_vec();
            } else {
                let mut current =
                    PeerIdMap::with_capacity_and_hasher(peer_states.len(), Default::default());
                for (index, (peer_id, avatar)) in peer_states.iter().enumerate() {
                    current.insert(*peer_id, (index, avatar.incarnation));
                }
                let selected_indices = select_receiver_cycle_indices(cycle, &current);
                selected.reserve(selected_indices.len());
                for index in selected_indices {
                    selected.push((peer_states[index].0, Arc::clone(&peer_states[index].1)));
                }
            }
            receiver_cycle_length(cycle.roster.len(), cycle.slice_count)
        } else {
            0
        };

        state.tick_period_ms = next_tick_period_ms(
            state.tick_period_ms,
            state.smoothed_tick_micros,
            receiver_cycle,
            bypass_empty,
            config,
        );
        let effective_tick_interval_ms = state
            .tick_period_ms
            .max(state.smoothed_tick_micros.div_ceil(1_000));
        ReceiverSlicePlan {
            receiver_cycle,
            tick_period_ms: state.tick_period_ms,
            receivers: selected,
            effective_tick_interval_ms,
            bypass_empty,
        }
    }

    fn adapt_slice_count(
        &self,
        elapsed_micros: u64,
        config: &AvatarSyncConfig,
        finished_at: Instant,
    ) {
        let mut state = self.slice_state.lock();
        state.smoothed_tick_micros = if state.smoothed_tick_micros == 0 {
            elapsed_micros
        } else {
            ((state.smoothed_tick_micros as f64 * 0.85) + (elapsed_micros as f64 * 0.15)) as u64
        };

        let Some(cycle) = state.cycle.as_ref() else {
            return;
        };
        if cycle.cursor < cycle.roster.len() {
            return;
        }

        // Choose the next geometry only once per completed cycle. This keeps the
        // in-flight roster and its slice width stable while adapting from effective
        // receiver-cycle lengths rather than requested slice counts.
        let active_slices = cycle.slice_count;
        let min_slices = config.min_receiver_slices.max(1);
        let max_slices = config
            .max_receiver_slices
            .max(min_slices)
            .min(MAX_SLICE_COUNT);
        let current_target = state.slice_count.clamp(min_slices, max_slices);
        let tick_budget_micros = (config.tick_budget_ms.max(1.0) * 1000.0) as u64;
        let cycle_budget_micros = (config.receiver_cycle_budget_ms.max(1.0) * 1000.0) as u64;
        // The final wait is still ahead of us. Project it for this decision.
        let period_us = state.tick_period_ms * 1_000;
        let cycle_elapsed_micros = (finished_at.duration_since(cycle.started_at).as_micros()
            as u64)
            .saturating_add(period_us.saturating_sub(elapsed_micros));
        // While pacing, let the longer period absorb work before adding slices.
        // Otherwise a full pass over budget and two short halves fight each other.
        let tick_budget_micros = if state.tick_period_ms > AVATAR_TICK_INTERVAL_MS {
            tick_budget_micros.max(period_us)
        } else {
            tick_budget_micros
        };
        // Keep a 10% overshoot margin before reacting and require 20% headroom
        // before relaxing. The measured wall time includes scheduler and send
        // costs that the old smoothed-tick projection missed.
        let next_slice_count = next_slice_target(
            active_slices,
            current_target,
            min_slices,
            max_slices,
            cycle_elapsed_micros,
            cycle_budget_micros,
            elapsed_micros,
            tick_budget_micros,
        );
        state.slice_count = next_slice_count;
    }
}

fn filter_fixed_mtu_oversized_sends(
    system: &AvatarSyncSystem,
    batch: &mut OutboundAvatarBatch<'_>,
    max_payload: usize,
) {
    let mut dropped = Vec::new();
    batch.sends.retain(|send| {
        if send.payload().len() <= max_payload {
            return true;
        }
        // Encoded bundles already fit the packetization budget. Direct frames
        // identify the individual sender whose baseline needs to be retried.
        let (OutboundAvatarSend::Borrowed { sender_id, .. }
        | OutboundAvatarSend::Owned { sender_id, .. }) = send;
        debug_assert!(sender_id.is_some());
        if let Some(id) = sender_id {
            dropped.push(*id);
        }
        false
    });
    if dropped.is_empty() {
        return;
    }
    dropped.sort_unstable();
    dropped.dedup();
    for sender_id in &dropped {
        system.request_keyframe(*sender_id, batch.receiver);
    }
    batch.logical_sends = batch.logical_sends.saturating_sub(dropped.len());
    batch
        .diagnostic_items
        .retain(|(id, _, _)| dropped.binary_search(id).is_err());
}

#[allow(clippy::too_many_arguments)]
fn next_slice_target(
    active_slices: usize,
    current_target: usize,
    min_slices: usize,
    max_slices: usize,
    cycle_elapsed_micros: u64,
    cycle_budget_micros: u64,
    elapsed_micros: u64,
    tick_budget_micros: u64,
) -> usize {
    if cycle_elapsed_micros > cycle_budget_micros.saturating_mul(110) / 100 {
        let proportional_target = ((active_slices as u128)
            .saturating_mul(cycle_budget_micros as u128)
            .div_ceil(cycle_elapsed_micros.max(1) as u128))
        .min(usize::MAX as u128) as usize;
        current_target
            .min(
                proportional_target
                    .max(min_slices)
                    .min(active_slices.saturating_sub(1).max(min_slices)),
            )
            .clamp(min_slices, max_slices)
    } else if cycle_elapsed_micros < cycle_budget_micros.saturating_mul(80) / 100
        && current_target > min_slices
    {
        current_target - 1
    } else if elapsed_micros > tick_budget_micros && current_target < max_slices {
        current_target + 1
    } else {
        current_target
    }
}

// A receiver pass scans every sender even when very few poses are due. Under
// sustained pressure, batch more updates per pass before spending CPU on another
// scan and UDP flush. Keep at least two opportunities per base send interval
// where the 4 ms floor permits it, counting all slices in one receiver visit.
fn next_tick_period_ms(
    current_ms: u64,
    smoothed_work_us: u64,
    receiver_cycle: usize,
    bypass_empty: bool,
    config: &AvatarSyncConfig,
) -> u64 {
    if receiver_cycle == 0 || !bypass_empty {
        return AVATAR_TICK_INTERVAL_MS;
    }
    let cycle_limit_ms =
        (config.default_interval_ms / 2).min(config.receiver_cycle_budget_ms.max(1.0) as u64);
    let limit_ms = (cycle_limit_ms / receiver_cycle as u64)
        .clamp(AVATAR_TICK_INTERVAL_MS, MAX_AVATAR_TICK_INTERVAL_MS);
    let budget_us = (config.tick_budget_ms.max(1.0) * 1_000.0) as u64;
    let next = if smoothed_work_us > budget_us {
        current_ms + 2
    } else if smoothed_work_us < budget_us.saturating_mul(3) / 4 {
        current_ms.saturating_sub(1)
    } else {
        current_ms
    };
    next.clamp(AVATAR_TICK_INTERVAL_MS, limit_ms)
}

fn receiver_cycle_bounds(
    receiver_count: usize,
    slice_count: usize,
    cursor: usize,
) -> (usize, usize) {
    let start = cursor.min(receiver_count);
    let width = receiver_count.div_ceil(slice_count.max(1));
    (start, start.saturating_add(width).min(receiver_count))
}

fn receiver_cycle_length(receiver_count: usize, slice_count: usize) -> usize {
    if receiver_count == 0 {
        0
    } else {
        receiver_count.div_ceil(receiver_count.div_ceil(slice_count.max(1)))
    }
}

fn select_receiver_cycle_indices(
    cycle: &mut ReceiverCycle,
    current: &PeerIdMap<(usize, u64)>,
) -> Vec<usize> {
    let (start, end) = receiver_cycle_bounds(cycle.roster.len(), cycle.slice_count, cycle.cursor);
    cycle.cursor = end;
    cycle.roster[start..end]
        .iter()
        .filter_map(|(peer_id, incarnation)| {
            current
                .get(peer_id)
                .and_then(|(index, current_incarnation)| {
                    (current_incarnation == incarnation).then_some(*index)
                })
        })
        .collect()
}

// The sender indices partition into entries common to every receiver at this
// node and residual entries. Passing only the residual down ensures that each
// eligible sender is emitted once per receiver. Raw fallback frames are shared
// just like compressed packets, preserving their own interval patches.
#[allow(clippy::too_many_arguments)]
fn packetize_cohort<'a>(
    rows: &mut [OutboundAvatarBatch<'a>],
    indices: &[usize],
    profiler: &BsrProfiler,
    config: &AvatarSyncConfig,
    cache: &AvatarBundleCache,
    templates: &[SenderTemplates<'a>],
    common: &mut Vec<BundleAvatarSend<'a>>,
    packets: &mut Vec<OutboundAvatarSend<'a>>,
) {
    if rows.is_empty() || indices.is_empty() {
        return;
    }
    let first = rows[0].plan.as_ref().unwrap();
    let budget = first.wire_budget;
    let mut ratio = first.ratio;
    let split = rows.len() / 2;
    let equal_mtu = rows
        .iter()
        .all(|r| r.plan.as_ref().unwrap().wire_budget == budget);
    if !equal_mtu {
        let (left, right) = rows.split_at_mut(split);
        packetize_cohort(
            left, indices, profiler, config, cache, templates, common, packets,
        );
        packetize_cohort(
            right, indices, profiler, config, cache, templates, common, packets,
        );
        return;
    }

    common.clear();
    if rows.len() == 1 {
        for &index in indices {
            let token = first.entries[index];
            if token.present() {
                common.push(templates[index].resolve(token));
            }
        }
        if !common.is_empty() {
            emit_greedy_avatar_bundles(
                &mut rows[0].sends,
                common,
                &mut ratio,
                profiler,
                config,
                cache,
                budget,
            );
            rows[0].plan.as_mut().unwrap().ratio = ratio;
        }
        return;
    }

    let mut residual = Vec::new();
    for &index in indices {
        let token = first.entries[index];
        if token.present() {
            if rows[1..]
                .iter()
                .all(|r| r.plan.as_ref().unwrap().entries[index] == token)
            {
                common.push(templates[index].resolve(token));
                continue;
            }
            residual.push(index);
        } else if rows[1..]
            .iter()
            .any(|r| r.plan.as_ref().unwrap().entries[index].present())
        {
            residual.push(index);
        }
    }
    if !common.is_empty() {
        packets.clear();
        emit_greedy_avatar_bundles(packets, common, &mut ratio, profiler, config, cache, budget);
        for row in rows.iter_mut() {
            row.sends.extend_from_slice(packets);
            row.plan.as_mut().unwrap().ratio = ratio;
        }
    }
    if split > 0 && !residual.is_empty() {
        let (left, right) = rows.split_at_mut(split);
        packetize_cohort(
            left, &residual, profiler, config, cache, templates, common, packets,
        );
        packetize_cohort(
            right, &residual, profiler, config, cache, templates, common, packets,
        );
    }
}

// Partition whole groups, never individual receivers within a compression
// cohort. One job runs inline without waking the pool. Each job owns scratch.
fn build_receiver_groups<T: Sync, S: Default, R: Send>(
    receivers: &[T],
    group_size: usize,
    jobs: usize,
    build: impl Fn(&mut S, &[T], &mut Vec<R>) + Sync,
) -> Vec<R> {
    let groups = receivers.len().div_ceil(group_size);
    let run = |job: usize| {
        let start = (job * groups / jobs) * group_size;
        let end = (((job + 1) * groups / jobs) * group_size).min(receivers.len());
        let mut scratch = S::default();
        let mut results = Vec::with_capacity(end - start);
        for group in receivers[start..end].chunks(group_size) {
            build(&mut scratch, group, &mut results);
        }
        results
    };
    if jobs == 1 {
        return run(0);
    }
    (0..jobs).into_par_iter().flat_map_iter(run).collect()
}

fn flush_receiver_groups_parallel<'a>(
    transport: TransportHandle,
    receiver_groups: Vec<ReceiverGroup<'a>>,
    system: &AvatarSyncSystem,
    flush_lanes: usize,
    #[cfg(target_os = "linux")] sendmmsg: bool,
) -> Result<()> {
    let diagnostics = system.diagnostics.as_ref();
    let invalidate = |session: &basis_transport::PeerSession| {
        let Some(row) = system
            .tracking
            .get(&session.peer_id())
            .map(|row| Arc::clone(row.value()))
        else {
            return;
        };
        if transport.is_current_session(session) {
            row.lock().senders.invalidate_delta_baselines();
        }
    };
    #[cfg(target_os = "linux")]
    if sendmmsg && receiver_groups.len() > 1 {
        let width = if flush_lanes == 0 {
            16
        } else {
            receiver_groups.len().div_ceil(flush_lanes)
        };
        let send_chunk = |chunk: &[ReceiverGroup<'a>]| {
            let mut observer = diagnostics.and_then(|d| {
                let id = *d.observer_id.get()?;
                chunk.iter().find(|(_, batch)| batch.receiver == id)
            });
            if let (Some(d), Some((_, batch))) = (diagnostics, observer) {
                d.record_batch(batch.receiver, &batch.diagnostic_items, false);
            }
            let (batched, result) = transport.try_send_unreliable_groups_with_failures(
                chunk
                    .iter()
                    .map(|(session, batch)| (session, batch.sends.as_slice())),
                |failed| {
                    if observer.is_some_and(|(session, _)| session.same_connection(failed)) {
                        observer = None;
                    }
                    invalidate(failed);
                },
            );
            if let Some(diagnostics) = diagnostics {
                system
                    .counters
                    .sendmmsg_datagrams
                    .fetch_add(batched as u64, Ordering::Relaxed);
                if let Some((session, batch)) = observer {
                    if transport.is_current_session(session) {
                        diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, true);
                    }
                }
            }
            result.map_err(anyhow::Error::from)
        };
        if flush_lanes == 1 {
            return send_chunk(&receiver_groups);
        }
        return receiver_groups
            .par_chunks(width)
            .map(send_chunk)
            .reduce(|| Ok(()), Result::and);
    }
    let flush_batch = |(session, batch): &ReceiverGroup<'a>| -> Result<()> {
        if let Some(diagnostics) = diagnostics {
            diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, false);
        }
        transport
            .try_send_session_many_unreliable_packets(session, &batch.sends)
            .inspect_err(|_| invalidate(session))?;
        if let Some(diagnostics) = diagnostics {
            diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, true);
        }
        Ok(())
    };
    try_for_each_receiver_flush(&receiver_groups, flush_lanes, flush_batch)
}

fn try_for_each_receiver_flush<T: Sync>(
    receivers: &[T],
    flush_lanes: usize,
    flush_batch: impl Fn(&T) -> Result<()> + Sync + Send,
) -> Result<()> {
    // Tracking has already advanced for every receiver. Attempt all sends even
    // on error, then propagate the first failure in receiver order.
    let flush_chunk = |chunk: &[T]| {
        chunk
            .iter()
            .map(&flush_batch)
            .reduce(Result::and)
            .unwrap_or(Ok(()))
    };
    if flush_lanes == 1 {
        return flush_chunk(receivers);
    }
    if flush_lanes > 0 {
        // Partition into at most N jobs, rather than changing the global build
        // pool or creating more threads. Each job emits its receivers serially.
        // Windows loopback profiles show contention inside the send path.
        let chunk_len = receivers.len().div_ceil(flush_lanes).max(1);
        return receivers
            .par_chunks(chunk_len)
            .map(flush_chunk)
            .reduce(|| Ok(()), Result::and);
    }
    receivers
        .par_iter()
        .with_min_len(RECEIVER_FLUSH_MIN_BATCH)
        .map(flush_batch)
        .reduce(|| Ok(()), Result::and)
}

// Full and delta bundles have different wire layouts. In a dense room, transposing
// variable-length script data can make deltas more expensive even when each
// uncompressed delta is shorter. Estimate both encodings on the same sender frames.
#[allow(clippy::too_many_arguments)]
fn prefer_full_poses(
    peers: &[PeerFrame],
    config: &AvatarSyncConfig,
    now_ms: u64,
    quality: BitQuality,
    has_extras: bool,
    pool: &BytePool,
    profiler: &BsrProfiler,
    codec: &TickBundleCodec,
) -> bool {
    if peers.len() < 64 || !config.enable_delta_compression || !config.enable_bundle_compression {
        return false;
    }
    let mut full = Vec::with_capacity(16);
    let mut delta = Vec::with_capacity(16);
    let start = now_ms as usize % peers.len();
    for step in 0..64 {
        let (_, state) = &peers[(start + step * peers.len() / 64) % peers.len()];
        let Some(deltas) = state.deltas.as_ref() else {
            continue;
        };
        let Some(frame) = deltas
            .current
            .quality(pool, profiler, quality)
            .ok()
            .flatten()
        else {
            continue;
        };
        if frame.additional_data.is_empty() == has_extras {
            continue;
        }
        let Some(change) = deltas.quality(pool, profiler, quality).ok().flatten() else {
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
        || delta.iter().map(|item| item.payload.len()).sum::<usize>() < config.bundle_min_bytes
    {
        return false;
    }
    prefer_encoded_full_bundle(
        &full,
        &delta,
        codec.selected_codec(config, false),
        codec.selected_codec(config, true),
    )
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

fn emit_greedy_avatar_bundles<'a>(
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

fn update_max_atomic(value: &AtomicU64, candidate: u64) {
    let mut current = value.load(Ordering::Relaxed);
    while candidate > current {
        match value.compare_exchange_weak(current, candidate, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

fn validate_additional_avatar_data(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() {
        anyhow::bail!("avatar channel marks additional data but the section is missing");
    }
    let count = bytes[0] as usize;
    if count == 0 {
        anyhow::ensure!(
            bytes.len() == 1,
            "trailing bytes after empty additional avatar data section"
        );
        return Ok(());
    }
    anyhow::ensure!(bytes.len() >= 2, "missing linked avatar index");
    let mut offset = 2usize;
    for _ in 0..count {
        anyhow::ensure!(offset < bytes.len(), "missing additional avatar data size");
        let len = bytes[offset] as usize;
        offset += 1;
        if len == 0 {
            continue;
        }
        anyhow::ensure!(
            offset < bytes.len(),
            "missing additional avatar data message index"
        );
        offset += 1;
        anyhow::ensure!(
            offset + len <= bytes.len(),
            "truncated additional avatar data payload"
        );
        offset += len;
    }
    anyhow::ensure!(
        offset == bytes.len(),
        "trailing bytes after additional avatar data section"
    );
    Ok(())
}

fn newer_sequence(incoming: u8, previous: u8) -> bool {
    matches!(incoming.wrapping_sub(previous), 1..=127)
}

fn process_pending_update(peer_id: PeerId, update: PendingAvatarUpdate) -> ProcessedAvatarUpdate {
    let inbound_sequence = update.payload[0];
    let quality = basis_protocol::channels::quality_from_channel(update.channel);
    let quality = match quality {
        0 => BitQuality::VeryLow,
        1 => BitQuality::Low,
        2 => BitQuality::Medium,
        _ => BitQuality::High,
    };
    let expected = quality.payload_len();
    debug_assert!(update.payload.len() > expected);
    let payload_len = expected.min(update.payload.len().saturating_sub(1));
    let avatar_payload = &update.payload[1..1 + payload_len];
    let position = read_position(avatar_payload).unwrap_or([0.0, 0.0, 0.0]);
    ProcessedAvatarUpdate {
        incarnation: update.incarnation,
        peer_id,
        inbound_sequence,
        position,
        quality,
        payload: update.payload,
        payload_len,
    }
}

fn bit_quality_from_index(index: u8) -> BitQuality {
    match index {
        0 => BitQuality::VeryLow,
        1 => BitQuality::Low,
        2 => BitQuality::Medium,
        _ => BitQuality::High,
    }
}

fn effective_keyframe_interval_ms(config: &AvatarSyncConfig, stretch_shift: u8) -> u64 {
    let base_ms = config.delta_keyframe_interval_ms.max(1);
    let max_ms = config.delta_keyframe_max_interval_ms;
    if max_ms <= base_ms || stretch_shift == 0 {
        return base_ms;
    }
    let shift = stretch_shift.min(8) as u32;
    base_ms.checked_shl(shift).unwrap_or(u64::MAX).min(max_ms)
}

fn update_keyframe_stretch(
    state: &mut PlayerAvatarState,
    config: &AvatarSyncConfig,
    high_delta_len: usize,
) {
    if high_delta_len > SMALL_HIGH_DELTA_BYTES {
        state.keyframe_stretch_shift = 0;
        state.small_delta_streak = 0;
        return;
    }
    if effective_keyframe_interval_ms(config, state.keyframe_stretch_shift.saturating_add(1))
        == effective_keyframe_interval_ms(config, state.keyframe_stretch_shift)
    {
        return;
    }
    state.small_delta_streak = state.small_delta_streak.saturating_add(1);
    if state.small_delta_streak >= SMALL_DELTA_STREAK_TO_STRETCH {
        state.small_delta_streak = 0;
        state.keyframe_stretch_shift = state.keyframe_stretch_shift.saturating_add(1);
    }
}

fn pre_serialize_delta(
    peer_id: PeerId,
    outbound_sequence: u8,
    base_sequence: u8,
    quality: BitQuality,
    body: &[u8],
    additional_data: &[u8],
) -> PreSerializedDelta {
    let has_additional = !additional_data.is_empty();
    let header = quality as u8
        | if has_additional {
            channels::DELTA_HEADER_ADDITIONAL_DATA
        } else {
            0
        };
    let mut small = Vec::with_capacity(5 + body.len() + additional_data.len());
    small.push(header);
    small.push(peer_id as u8);
    small.push(0); // interval placeholder
    small.push(outbound_sequence);
    small.push(base_sequence);
    small.extend_from_slice(body);
    small.extend_from_slice(additional_data);

    let mut large = Vec::with_capacity(6 + body.len() + additional_data.len());
    large.push(header | channels::DELTA_HEADER_LARGE_ID);
    large.extend_from_slice(&peer_id.to_le_bytes());
    large.push(0); // interval placeholder
    large.push(outbound_sequence);
    large.push(base_sequence);
    large.extend_from_slice(body);
    large.extend_from_slice(additional_data);

    PreSerializedDelta {
        bytes_small: Bytes::from(small),
        bytes_large: Bytes::from(large),
    }
}

fn pre_serialize(
    peer_id: PeerId,
    outbound_sequence: u8,
    quality: BitQuality,
    payload: &[u8],
    additional_data: &[u8],
) -> PreSerializedQuality {
    let has_additional = !additional_data.is_empty();
    let channel_small =
        basis_protocol::channels::player_avatar_channel_for_quality(quality as u8, has_additional);
    let channel_large = basis_protocol::channels::player_avatar_large_channel_for_quality(
        quality as u8,
        has_additional,
    );
    let mut bytes_small = Vec::with_capacity(3 + payload.len() + additional_data.len());
    bytes_small.push(peer_id as u8);
    bytes_small.push(0);
    bytes_small.push(outbound_sequence);
    bytes_small.extend_from_slice(payload);
    bytes_small.extend_from_slice(additional_data);

    let mut bytes_large = Vec::with_capacity(4 + payload.len() + additional_data.len());
    bytes_large.extend_from_slice(&peer_id.to_le_bytes());
    bytes_large.push(0);
    bytes_large.push(outbound_sequence);
    bytes_large.extend_from_slice(payload);
    bytes_large.extend_from_slice(additional_data);

    PreSerializedQuality {
        channel_small,
        channel_large,
        bytes_small: Bytes::from(bytes_small),
        bytes_large: Bytes::from(bytes_large),
        additional_data: Bytes::copy_from_slice(additional_data),
    }
}

#[cfg(windows)]
fn set_avatar_thread_priority() {
    use windows_sys::Win32::System::Threading::{
        GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_ABOVE_NORMAL,
    };
    unsafe {
        SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_ABOVE_NORMAL);
    }
}

#[cfg(not(windows))]
fn set_avatar_thread_priority() {}

fn reduction_policy(config: &AvatarSyncConfig) -> ReductionPolicy {
    ReductionPolicy {
        base_interval_ms: config.default_interval_ms.max(1) as i32,
        base_multiplier: config.base_multiplier,
        increase_rate: config.increase_rate,
        high_distance_sq: config.high_distance_sq,
        medium_distance_sq: config.medium_distance_sq,
        low_distance_sq: config.low_distance_sq,
    }
}

fn advertised_interval_byte(
    cached_interval_byte: u8,
    cached_interval_ms: u64,
    receiver_cycle: usize,
    effective_tick_interval_ms: u64,
    base_interval_ms: u64,
) -> u8 {
    let deliverable_interval_ms = effective_tick_interval_ms
        .max(AVATAR_TICK_INTERVAL_MS)
        .saturating_mul(receiver_cycle.max(1) as u64);
    if deliverable_interval_ms <= cached_interval_ms {
        return cached_interval_byte;
    }

    channels::encode_avatar_interval_byte(
        deliverable_interval_ms.min(i32::MAX as u64) as i32,
        base_interval_ms.max(1).min(i32::MAX as u64) as i32,
    )
}

#[cfg(test)]
mod tests;
