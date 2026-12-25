mod bundle_codec;
mod send_workers;

use self::bundle_codec::{AvatarRuntimeConfig, TickBundleCodec};
pub use self::send_workers::SendWorkerStats;
use anyhow::Result;
#[cfg(test)]
use basis_protocol::avatar_delta::build_delta;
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
    DistanceOffload, DistancePeer, DistanceRow, GpuDistanceStats, OffloadSettings,
};
use crate::gpu_policy::{ReductionDecision, ReductionPolicy};
use crate::p2p::pack_pair;

const DISTANCE_UPDATE_INTERVAL_MS: u64 = 500;
const AVATAR_TICK_INTERVAL_MS: u64 = 4;
const MAX_AVATAR_TICK_INTERVAL_MS: u64 = 12;
const RECEIVER_BUILD_MIN_BATCH: usize = 4;
const RECEIVER_FLUSH_MIN_BATCH: usize = 8;
const MAX_RECEIVER_FLUSH_LANES: usize = 8;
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

#[derive(Debug, Clone)]
pub struct AvatarSyncConfig {
    pub max_degree_of_parallelism: i32,
    pub send_phase_budget_percent: i32,
    pub default_interval_ms: u64,
    pub base_multiplier: f32,
    pub increase_rate: f32,
    pub high_distance_sq: f32,
    pub medium_distance_sq: f32,
    pub low_distance_sq: f32,
    pub enable_bundle_compression: bool,
    pub enable_bundle_zstd: bool,
    pub bundle_zstd_delta_bundles: bool,
    pub bundle_zstd_level: i32,
    pub enable_delta_compression: bool,
    pub delta_keyframe_interval_ms: u64,
    pub delta_keyframe_max_interval_ms: u64,
    pub strip_additional_data_at_low_quality: bool,
    pub bundle_min_messages: usize,
    pub bundle_min_bytes: usize,
    pub min_receiver_slices: usize,
    pub max_receiver_slices: usize,
    pub tick_budget_ms: f64,
    pub receiver_cycle_budget_ms: f64,
    pub spatial_cull_enabled: bool,
    pub enable_compute_offload: bool,
    pub compute_device: String,
    pub compute_distance_update_interval_ticks: u64,
    pub enable_bsr_profiling: bool,
    pub collect_extended_metrics: bool,
}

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
    outbound_sequence: u8,
    base_sequence: u8,
    deltas: [OnceLock<Option<PreSerializedDelta>>; 4],
    #[cfg(test)]
    init_counts: [AtomicU64; 4],
}

impl LazyDeltaFrame {
    fn new(
        current: Arc<LazyQualityFrame>,
        baseline: Arc<LazyQualityFrame>,
        outbound_sequence: u8,
        base_sequence: u8,
        high_delta: &[u8],
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Result<Arc<Self>> {
        let frame = Self {
            current,
            baseline,
            outbound_sequence,
            base_sequence,
            deltas: std::array::from_fn(|_| OnceLock::new()),
            #[cfg(test)]
            init_counts: std::array::from_fn(|_| AtomicU64::new(0)),
        };
        let high_additional = frame
            .current
            .quality(pool, profiler, BitQuality::High)?
            .map(|packet| packet.additional_data.as_ref())
            .unwrap_or(&[]);
        let high = pre_serialize_delta(
            frame.current.peer_id,
            outbound_sequence,
            base_sequence,
            BitQuality::High,
            high_delta,
            high_additional,
        );
        let _ = frame.deltas[BitQuality::High as usize].set(Some(high));
        Ok(Arc::new(frame))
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
                    self.outbound_sequence,
                    self.base_sequence,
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
    #[cfg(test)]
    peer_id: PeerId,
    incarnation: u64,
    small_id: bool,
    position: [f32; 3],
    generation: u64,
    last_inbound_sequence: u8,
    outbound_sequence: u8,
    has_received_first: bool,
    #[cfg(test)]
    qualities: [Option<PreSerializedQuality>; 4],
    #[cfg(test)]
    keyframe_qualities: [Option<PreSerializedQuality>; 4],
    #[cfg(test)]
    keyframe_payloads: [Option<Bytes>; 4],
    #[cfg(test)]
    deltas: [Option<PreSerializedDelta>; 4],
    keyframe_generation: u64,
    keyframe_sequence: u8,
    last_keyframe: Instant,
    keyframe_stretch_shift: u8,
    small_delta_streak: u8,
    current_is_keyframe: bool,
    lazy_current: Option<Arc<LazyQualityFrame>>,
    lazy_keyframe: Option<Arc<LazyQualityFrame>>,
    lazy_deltas: Option<Arc<LazyDeltaFrame>>,
}

impl PlayerAvatarState {
    #[inline]
    fn current_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedQuality> {
        match self.lazy_current.as_ref() {
            Some(frame) => frame.quality(pool, profiler, quality).ok().flatten(),
            None => {
                #[cfg(test)]
                {
                    self.qualities[quality as usize].as_ref()
                }
                #[cfg(not(test))]
                {
                    None
                }
            }
        }
    }

    #[inline]
    fn keyframe_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedQuality> {
        match self.lazy_keyframe.as_ref() {
            Some(frame) => frame.quality(pool, profiler, quality).ok().flatten(),
            None => {
                #[cfg(test)]
                {
                    self.keyframe_qualities[quality as usize].as_ref()
                }
                #[cfg(not(test))]
                {
                    None
                }
            }
        }
    }

    #[inline]
    fn delta_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedDelta> {
        match self.lazy_deltas.as_ref() {
            Some(frame) => frame.quality(pool, profiler, quality).ok().flatten(),
            None => {
                #[cfg(test)]
                {
                    self.deltas[quality as usize].as_ref()
                }
                #[cfg(not(test))]
                {
                    None
                }
            }
        }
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

struct SpatialGrid {
    cell_size: f32,
    cells: HashMap<(i32, i32, i32), Vec<usize>>,
}

impl SpatialGrid {
    fn build(
        peer_states: &[(PeerId, Arc<PlayerAvatarState>)],
        low_distance_sq: f32,
    ) -> Option<Self> {
        let cell_size = low_distance_sq.sqrt();
        if !cell_size.is_finite() || cell_size <= f32::EPSILON {
            return None;
        }
        let mut cells = HashMap::with_capacity(peer_states.len());
        for (index, (_, state)) in peer_states.iter().enumerate() {
            cells
                .entry(Self::cell_for_position(state.position, cell_size))
                .or_insert_with(Vec::new)
                .push(index);
        }
        Some(Self { cell_size, cells })
    }

    fn ordered_indices(&self, position: [f32; 3], peer_count: usize) -> Vec<usize> {
        let (cx, cy, cz) = Self::cell_for_position(position, self.cell_size);
        let mut included = vec![false; peer_count];
        let mut indices = Vec::new();
        for x in (cx - 1)..=(cx + 1) {
            for y in (cy - 1)..=(cy + 1) {
                for z in (cz - 1)..=(cz + 1) {
                    if let Some(cell) = self.cells.get(&(x, y, z)) {
                        for index in cell {
                            if *index < peer_count && !included[*index] {
                                included[*index] = true;
                                indices.push(*index);
                            }
                        }
                    }
                }
            }
        }
        for (index, seen) in included.into_iter().enumerate() {
            if !seen {
                indices.push(index);
            }
        }
        indices
    }

    fn cell_for_position(position: [f32; 3], cell_size: f32) -> (i32, i32, i32) {
        (
            (position[0] / cell_size).floor() as i32,
            (position[1] / cell_size).floor() as i32,
            (position[2] / cell_size).floor() as i32,
        )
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
    receivers: Vec<(PeerId, Arc<PlayerAvatarState>)>,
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
    membership_generation: u64,
    incarnation: u64,
    row: Arc<parking_lot::Mutex<ReceiverTrackingState>>,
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

#[derive(Clone, Copy)]
struct TemplateChoice {
    template: Option<u8>,
    valid_current: bool,
    baseline_after: Option<u64>,
    delta: bool,
}

#[derive(Default)]
struct SenderTemplates<'a> {
    sender_id: PeerId,
    packets: [OnceLock<PacketTemplate<'a>>; 12],
    // Each mode requests either current full (bypass/deltas disabled),
    // baseline-establishing full, or delta-if-eligible. Cache the final choice,
    // including failed/absent packets, to avoid per-receiver materialization.
    choices: [[OnceLock<TemplateChoice>; 3]; 4],
}

impl<'a> SenderTemplates<'a> {
    #[allow(clippy::too_many_arguments)]
    fn select(
        &self,
        sender: &'a PlayerAvatarState,
        quality: BitQuality,
        mode: usize,
        pool: &BytePool,
        profiler: &BsrProfiler,
        prefer_full: impl FnOnce(bool) -> bool,
    ) -> TemplateChoice {
        let q = quality as usize;
        *self.choices[q][mode].get_or_init(|| {
            let current = sender.current_quality(quality, pool, profiler);
            let mut choice = TemplateChoice {
                template: None,
                valid_current: current.is_some(),
                baseline_after: None,
                delta: false,
            };
            let Some(current) = current else {
                return choice;
            };
            let (kind, packet) = if mode == 2 && !prefer_full(!current.additional_data.is_empty()) {
                let delta = sender.delta_quality(quality, pool, profiler);
                if let Some(delta) = delta {
                    choice.delta = true;
                    (2, Some(PacketTemplate::delta(delta, sender.small_id)))
                } else {
                    (0, None)
                }
            } else {
                (0, None)
            };
            let (kind, packet) = if let Some(packet) = packet {
                (kind, packet)
            } else {
                let newer =
                    !sender.current_is_keyframe && sender.generation != sender.keyframe_generation;
                if mode != 0 {
                    choice.baseline_after = Some(if newer {
                        NO_RECEIVER_BASELINE
                    } else {
                        sender.keyframe_generation
                    });
                }
                if mode == 0 || newer {
                    (0, PacketTemplate::full(current, sender.small_id))
                } else {
                    let Some(key) = sender.keyframe_quality(quality, pool, profiler) else {
                        choice.baseline_after = None;
                        return choice;
                    };
                    let packet = PacketTemplate::full(key, sender.small_id);
                    let current_packet = PacketTemplate::full(current, sender.small_id);
                    let identical = packet.bytes.as_ptr() == current_packet.bytes.as_ptr()
                        && packet.bytes.len() == current_packet.bytes.len()
                        && packet.channel == current_packet.channel
                        && packet.offset == current_packet.offset;
                    (if identical { 0 } else { 1 }, packet)
                }
            };
            let slot = q * 3 + kind;
            self.packets[slot].get_or_init(|| packet);
            choice.template = Some(slot as u8);
            choice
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
    windows: Vec<(usize, usize)>,
    cohort_common: Vec<BundleAvatarSend<'a>>,
    cohort_packets: Vec<OutboundAvatarSend<'a>>,
    cohort_active_indices: Vec<usize>,
    cohort_seen_sender: Vec<u32>,
    cohort_epoch: u32,
}

struct LiveSenderSnapshot<'a> {
    peer_states: &'a [(PeerId, Arc<PlayerAvatarState>)],
    live_senders: Vec<bool>,
    membership_generation: u64,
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

const SENDER_WINDOW: usize = 64;
const RECEIVER_COHORT_SIZE: usize = 16;

fn peers_are_colocated(peers: &[(PeerId, Arc<PlayerAvatarState>)], high_distance_sq: f32) -> bool {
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

struct EncodedWindow {
    inputs: Vec<(PeerId, Bytes, u8, usize, u8)>,
    packets: Vec<CachedWindowPacket>,
    mtu_budget: usize,
    ratio: f32,
}

#[derive(Clone)]
struct CachedWindowPacket {
    sender_id: Option<PeerId>,
    channel: u8,
    payload: Bytes,
    patch: Option<(usize, u8)>,
}

impl EncodedWindow {
    fn matches(&self, items: &[BundleAvatarSend<'_>], mtu_budget: usize) -> bool {
        self.mtu_budget == mtu_budget
            && self.inputs.len() == items.len()
            && items.iter().zip(&self.inputs).all(
                |(item, (sender_id, bytes, channel, offset, value))| {
                    bytes.as_ptr() == item.payload.as_ptr()
                        && bytes.len() == item.payload.len()
                        && *sender_id == item.sender_id
                        && *channel == item.original_channel
                        && *offset == item.interval_offset
                        && *value == item.interval_byte
                },
            )
    }

    fn admission_charge(items: &[BundleAvatarSend<'_>]) -> usize {
        // Inputs remain owned by the entry; encoded bundles can approach raw size,
        // while fallback packets share the input allocations. Include per-packet
        // and map overhead so concurrent window entries stay inside the tick cap.
        items.iter().fold(512usize, |charge, item| {
            charge
                .saturating_add(item.payload.len().saturating_mul(2))
                .saturating_add(std::mem::size_of::<(PeerId, Bytes, u8, usize, u8)>())
                .saturating_add(std::mem::size_of::<CachedWindowPacket>())
        })
    }
}

struct AvatarBundleCache {
    windows: Vec<OnceLock<Option<EncodedWindow>>>,
    cohort: bool,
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
            windows: Vec::new(),
            cohort: false,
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

    #[allow(clippy::too_many_arguments)]
    fn emit_window<'a>(
        &self,
        direct: &mut Vec<OutboundAvatarSend<'a>>,
        items: &[BundleAvatarSend<'a>],
        slot: &OnceLock<Option<EncodedWindow>>,
        ratio: &mut f32,
        profiler: &BsrProfiler,
        config: &AvatarSyncConfig,
        wire_budget: usize,
    ) {
        let cached = slot.get_or_init(|| {
            let charge = EncodedWindow::admission_charge(items);
            if !self.reserve(charge) {
                return None;
            }

            let mut sends = Vec::new();
            let mut final_ratio = *ratio;
            emit_greedy_avatar_bundles(
                &mut sends,
                items,
                &mut final_ratio,
                profiler,
                config,
                self,
                wire_budget,
            );
            Some(EncodedWindow {
                inputs: items
                    .iter()
                    .map(|item| {
                        (
                            item.sender_id,
                            item.payload.clone(),
                            item.original_channel,
                            item.interval_offset,
                            item.interval_byte,
                        )
                    })
                    .collect(),
                packets: sends
                    .into_iter()
                    .map(|send| match send {
                        OutboundAvatarSend::Borrowed {
                            sender_id,
                            channel,
                            payload,
                            patch,
                        } => CachedWindowPacket {
                            sender_id,
                            channel,
                            payload: payload.clone(),
                            patch,
                        },
                        OutboundAvatarSend::Owned {
                            sender_id,
                            channel,
                            payload,
                            patch,
                        } => CachedWindowPacket {
                            sender_id,
                            channel,
                            payload,
                            patch,
                        },
                    })
                    .collect(),
                mtu_budget: wire_budget,
                ratio: final_ratio,
            })
        });

        if let Some(cached) = cached
            .as_ref()
            .filter(|cached| cached.matches(items, wire_budget))
        {
            direct.extend(
                cached
                    .packets
                    .iter()
                    .map(|packet| OutboundAvatarSend::Owned {
                        sender_id: packet.sender_id,
                        channel: packet.channel,
                        payload: packet.payload.clone(),
                        patch: packet.patch,
                    }),
            );
            *ratio = cached.ratio;
        } else {
            emit_greedy_avatar_bundles(direct, items, ratio, profiler, config, self, wire_budget);
        }
    }

    fn cell_for(
        &self,
        items: &[BundleAvatarSend<'_>],
        compression: AvatarBundleCompression,
    ) -> Option<Arc<BundleCacheCell>> {
        // One cohort encode already serves every recipient of the shared list.
        if self.cohort {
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
    counters: Arc<AvatarSyncCounters>,
    state: parking_lot::Mutex<AvatarDiagnosticWindow>,
}

impl AvatarSyncDiagnostics {
    fn from_env(counters: Arc<AvatarSyncCounters>) -> Option<Arc<Self>> {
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
        Some(Arc::new(Self {
            observer_id,
            observer_file,
            start_marker,
            global_output_path: output_path.with_extension("global.csv"),
            output_path,
            window_duration: Duration::from_secs(window_secs),
            counters,
            state: parking_lot::Mutex::new(AvatarDiagnosticWindow::default()),
        }))
    }

    fn write_global_sample(&self, elapsed_ms: u64) {
        let line = format!(
            "{elapsed_ms},{},{},{},{},{},{},{},{},{},{}\n",
            self.counters.inbound_updates.load(Ordering::Relaxed),
            self.counters
                .outbound_logical_avatar_sends
                .load(Ordering::Relaxed),
            self.counters.tick_count.load(Ordering::Relaxed),
            self.counters.tick_micros.load(Ordering::Relaxed),
            self.counters.build_micros.load(Ordering::Relaxed),
            self.counters.flush_micros.load(Ordering::Relaxed),
            self.counters.outbound_messages.load(Ordering::Relaxed),
            self.counters.pending_replacements.load(Ordering::Relaxed),
            self.counters.sendmmsg_datagrams.load(Ordering::Relaxed),
            self.counters.pending_buffered.load(Ordering::Relaxed),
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
        states: &DashMap<PeerId, Arc<PlayerAvatarState>>,
        tracking: &DashMap<PeerId, Arc<parking_lot::Mutex<ReceiverTrackingState>>>,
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
            self.write_global_sample(0);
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
        self.write_global_sample(elapsed_ms);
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
                sender.outbound_sequence,
                sender.keyframe_generation,
                sender.current_is_keyframe,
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
    memory_reclaim: Arc<parking_lot::RwLock<Option<crate::memory_reclaim::MemoryReclaimEpoch>>>,
    distance_offload: Arc<parking_lot::Mutex<DistanceOffload>>,
    config: Arc<parking_lot::RwLock<AvatarRuntimeConfig>>,
    // Read guards cover admission/state commits and tracking row attachment.
    // Receiver locks serialize sender teardown without holding this gate.
    // Tokens reject work drained or snapshotted before a peer ID is reused.
    live_players: Arc<parking_lot::RwLock<PeerIdMap<u64>>>,
    membership_generation: Arc<AtomicU64>,
    states: Arc<DashMap<PeerId, Arc<PlayerAvatarState>>>,
    pending: Arc<DashMap<PeerId, PendingPoses>>,
    tracking: Arc<DashMap<PeerId, Arc<parking_lot::Mutex<ReceiverTrackingState>>>>,
    bundle_ratios: Arc<DashMap<PeerId, f32>>,
    generation: Arc<AtomicU64>,
    monotonic_origin: Instant,
    slice_state: Arc<parking_lot::Mutex<SliceState>>,
    payload_pool: Arc<BytePool>,
    counters: Arc<AvatarSyncCounters>,
    profiler: Arc<BsrProfiler>,
    collect_extended_metrics: Arc<AtomicBool>,
    offloaded_pairs: Arc<DashMap<u64, ()>>,
    bypass_reduction_ids: Arc<DashMap<PeerId, ()>>,
    diagnostics: Option<Arc<AvatarSyncDiagnostics>>,
    // Optional additional socket concurrency limit, independent of the build.
    receiver_flush_lanes: usize,
    #[cfg(target_os = "linux")]
    sendmmsg: bool,
}

impl AvatarSyncSystem {
    pub fn new(config: AvatarSyncConfig) -> Self {
        let profiler_enabled = config.enable_bsr_profiling;
        let collect_extended_metrics = config.collect_extended_metrics;
        let counters = Arc::new(AvatarSyncCounters::default());
        let diagnostics = AvatarSyncDiagnostics::from_env(Arc::clone(&counters));
        Self {
            memory_reclaim: Arc::new(parking_lot::RwLock::new(None)),
            distance_offload: Arc::new(parking_lot::Mutex::new(DistanceOffload::default())),
            config: Arc::new(parking_lot::RwLock::new(AvatarRuntimeConfig::new(config))),
            live_players: Arc::new(parking_lot::RwLock::new(PeerIdMap::default())),
            membership_generation: Arc::new(AtomicU64::new(0)),
            states: Arc::new(DashMap::new()),
            pending: Arc::new(DashMap::new()),
            tracking: Arc::new(DashMap::new()),
            bundle_ratios: Arc::new(DashMap::new()),
            generation: Arc::new(AtomicU64::new(1)),
            monotonic_origin: Instant::now(),
            slice_state: Arc::new(parking_lot::Mutex::new(SliceState {
                slice_count: 1,
                cycle: None,
                tick_period_ms: AVATAR_TICK_INTERVAL_MS,
                smoothed_tick_micros: 0,
                last_completed_cycle_micros: 0,
            })),
            payload_pool: Arc::new(BytePool::new()),
            counters,
            profiler: Arc::new(BsrProfiler::new(profiler_enabled)),
            collect_extended_metrics: Arc::new(AtomicBool::new(collect_extended_metrics)),
            offloaded_pairs: Arc::new(DashMap::new()),
            bypass_reduction_ids: Arc::new(DashMap::new()),
            diagnostics,
            #[cfg(target_os = "linux")]
            sendmmsg: env_bool("BASIS_AVATAR_SENDMMSG").unwrap_or(true),
            receiver_flush_lanes: env_usize("BASIS_AVATAR_FLUSH_LANES")
                .unwrap_or(if cfg!(windows) {
                    6
                } else if cfg!(target_os = "linux") {
                    1
                } else {
                    0
                })
                .min(MAX_RECEIVER_FLUSH_LANES),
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
        self.offloaded_pairs = offloaded_pairs;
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
        self.config.write().replace(config);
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
                    state.has_received_first
                        && !newer_sequence(update.payload[0], state.last_inbound_sequence)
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

    fn tracking_rows(&self) -> Vec<Arc<parking_lot::Mutex<ReceiverTrackingState>>> {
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
                    if let Some(epoch) = system.memory_reclaim.read().as_ref() {
                        epoch.poll_current_thread();
                    }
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
            diagnostics.maybe_emit(&self.states, &self.tracking);
        }
        let runtime_config = self.config.read().clone();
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
            && !config.spatial_cull_enabled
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
        let spatial_grid = if config.spatial_cull_enabled {
            SpatialGrid::build(&peer_states, config.low_distance_sq)
        } else {
            None
        };

        let build_start = Instant::now();
        // Share the census only within this immutable tick roster. Receiver builds
        // validate its epoch under the admission gate and refresh after a join/leave.
        let live_sender_snapshot = self.live_sender_snapshot(&peer_states);
        // A tick owns one immutable sender snapshot, so identical bundle chunks can
        // share their encoded bytes across all receiver builds in this tick.
        let bundle_cache = AvatarBundleCache {
            codec: runtime_config.codec_for_tick(use_cohorts || large_room),
            cohort: use_cohorts || large_room,
            windows: Vec::new(),
            ..AvatarBundleCache::default()
        };
        // Avoid cloning states for receiver_states: par_iter over slice directly.
        // build_sends_for_receiver only needs position from receiver state.
        let offloaded_empty = self.offloaded_pairs.is_empty();
        let bypass_empty = receiver_plan.bypass_empty;
        let templates = use_cohorts.then(|| {
            peer_states
                .iter()
                .map(|(sender_id, _)| SenderTemplates {
                    sender_id: *sender_id,
                    ..Default::default()
                })
                .collect::<Vec<_>>()
        });
        let sender_generations: Vec<u64> = peer_states
            .iter()
            .map(|(_, state)| state.generation)
            .collect();
        let fixed_unreliable_limit = transport.fixed_unreliable_payload_limit();
        let group_size = if use_cohorts {
            RECEIVER_COHORT_SIZE
        } else {
            RECEIVER_BUILD_MIN_BATCH
        };
        let jobs = workers.min(receiver_plan.receivers.len().div_ceil(group_size));
        let receiver_groups = build_receiver_groups(
            &receiver_plan.receivers,
            group_size,
            jobs,
            |scratch: &mut ReceiverBuildScratch<'_>, receivers, out| {
                if !use_cohorts {
                    for (receiver_id, receiver_state) in receivers {
                        let Some(session) = transport.peer_session(*receiver_id) else {
                            continue;
                        };
                        let mtu = session.mtu();
                        let Some(mut batch) = self.build_sends_for_receiver_with_incarnation(
                            *receiver_id,
                            receiver_state.incarnation,
                            receiver_state.position,
                            if mtu > AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES {
                                mtu - AVATAR_BUNDLE_MTU_HEADROOM_BYTES
                            } else {
                                AVATAR_BUNDLE_WIRE_BUDGET_BYTES
                                    .min(mtu.saturating_sub(AVATAR_BUNDLE_MTU_HEADROOM_BYTES))
                            },
                            &peer_states,
                            Some(&sender_generations),
                            spatial_grid.as_ref(),
                            distance_bucket.as_ref().and_then(|bucket| {
                                bucket.row(
                                    &DistancePeer {
                                        id: *receiver_id,
                                        incarnation: receiver_state.incarnation,
                                        position: [0.0; 4],
                                    },
                                    &gpu_sender_indices,
                                )
                            }),
                            config,
                            now_ms,
                            receiver_plan.receiver_cycle,
                            receiver_plan.effective_tick_interval_ms,
                            offloaded_empty,
                            bypass_empty,
                            &bundle_cache,
                            scratch,
                            Some(&live_sender_snapshot),
                            None,
                        ) else {
                            continue;
                        };
                        if let Some(max_payload) = fixed_unreliable_limit {
                            filter_fixed_mtu_oversized_sends(self, &mut batch, max_payload);
                        }
                        out.push((session, batch));
                    }
                    return;
                }
                if scratch.cohort_seen_sender.len() < peer_states.len() {
                    scratch.cohort_seen_sender.resize(peer_states.len(), 0);
                }
                scratch.cohort_epoch = scratch.cohort_epoch.wrapping_add(1);
                if scratch.cohort_epoch == 0 {
                    scratch.cohort_seen_sender.fill(0);
                    scratch.cohort_epoch = 1;
                }
                scratch.cohort_active_indices.clear();
                let (sessions, mut rows): (Vec<_>, Vec<_>) = receivers
                    .iter()
                    .filter_map(|(receiver_id, receiver_state)| {
                        let session = transport.peer_session(*receiver_id)?;
                        let mtu = session.mtu();
                        let batch = self.build_sends_for_receiver_with_incarnation(
                            *receiver_id,
                            receiver_state.incarnation,
                            receiver_state.position,
                            if mtu > AVATAR_BUNDLE_UNCONFIRMED_MTU_BYTES {
                                mtu - AVATAR_BUNDLE_MTU_HEADROOM_BYTES
                            } else {
                                AVATAR_BUNDLE_WIRE_BUDGET_BYTES
                                    .min(mtu.saturating_sub(AVATAR_BUNDLE_MTU_HEADROOM_BYTES))
                            },
                            &peer_states,
                            Some(&sender_generations),
                            spatial_grid.as_ref(),
                            distance_bucket.as_ref().and_then(|bucket| {
                                bucket.row(
                                    &DistancePeer {
                                        id: *receiver_id,
                                        incarnation: receiver_state.incarnation,
                                        position: [0.0; 4],
                                    },
                                    &gpu_sender_indices,
                                )
                            }),
                            config,
                            now_ms,
                            receiver_plan.receiver_cycle,
                            receiver_plan.effective_tick_interval_ms,
                            offloaded_empty,
                            bypass_empty,
                            &bundle_cache,
                            scratch,
                            Some(&live_sender_snapshot),
                            templates.as_deref(),
                        )?;
                        Some((session, batch))
                    })
                    .unzip();
                if !rows.is_empty() {
                    scratch.cohort_active_indices.sort_unstable();
                    packetize_cohort(
                        &mut rows,
                        &scratch.cohort_active_indices,
                        &self.profiler,
                        config,
                        &bundle_cache,
                        templates.as_ref().unwrap(),
                        &mut scratch.cohort_common,
                        &mut scratch.cohort_packets,
                    );
                }
                for (session, mut batch) in sessions.into_iter().zip(rows) {
                    if let Some(plan) = batch.plan.take() {
                        if !self.finish_cohort_plan(batch.receiver, &plan, &peer_states) {
                            continue;
                        }
                    }
                    if let Some(max_payload) = fixed_unreliable_limit {
                        filter_fixed_mtu_oversized_sends(self, &mut batch, max_payload);
                    }
                    out.push((session, batch));
                }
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
        let flush_jobs = if self.receiver_flush_lanes == 0 {
            jobs
        } else {
            jobs.min(self.receiver_flush_lanes)
        };
        let flush_result = flush_receiver_groups_parallel(
            transport.clone(),
            receiver_groups,
            self,
            flush_jobs,
            #[cfg(target_os = "linux")]
            self.sendmmsg,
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
        // Small bursts finish in a few hundred microseconds; waking the full Rayon pool
        // costs more in futex/scheduling overhead than processing inline on the tick thread.
        let update_count = if updates.len() < 256 {
            updates
                .into_iter()
                .map(|(peer_id, pending)| {
                    let count = 1 + pending.earlier.len();
                    for update in pending.into_updates() {
                        self.commit_processed_update(
                            process_pending_update(peer_id, update),
                            config,
                        );
                    }
                    count
                })
                .sum()
        } else {
            // Each sender belongs to one worker. Preserve order within a burst.
            updates
                .into_par_iter()
                .with_min_len(64)
                .map(|(peer_id, pending)| {
                    let count = 1 + pending.earlier.len();
                    for update in pending.into_updates() {
                        self.commit_processed_update(
                            process_pending_update(peer_id, update),
                            config,
                        );
                    }
                    count
                })
                .sum()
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
        let avatar_payload = &update.payload[1..1 + update.payload_len];
        let additional_data = &update.payload[1 + update.payload_len..];
        if let Some(mut current) = self.states.get_mut(&update.peer_id) {
            if current.has_received_first
                && !newer_sequence(update.inbound_sequence, current.last_inbound_sequence)
            {
                self.payload_pool.put(update.payload);
                return;
            }
            let current = Arc::make_mut(&mut current);
            current.last_inbound_sequence = update.inbound_sequence;
            current.outbound_sequence = current.outbound_sequence.wrapping_add(1);
            current.has_received_first = true;
            current.position = update.position;
            current.generation = generation;
            if let Ok(frame) = LazyQualityFrame::new(
                &self.profiler,
                update.peer_id,
                current.outbound_sequence,
                update.quality,
                avatar_payload,
                additional_data,
                config.strip_additional_data_at_low_quality,
            ) {
                let _ = update_lazy_outbound_delta_state(
                    current,
                    frame,
                    generation,
                    config,
                    Instant::now(),
                    &self.payload_pool,
                    &self.profiler,
                );
            }
            self.payload_pool.put(update.payload);
            return;
        }

        if let Ok(frame) = LazyQualityFrame::new(
            &self.profiler,
            update.peer_id,
            0,
            update.quality,
            avatar_payload,
            additional_data,
            config.strip_additional_data_at_low_quality,
        ) {
            let now = Instant::now();
            #[cfg(test)]
            let qualities = lazy_frame_eager_view(&frame);
            #[cfg(test)]
            let keyframe_payloads = quality_payloads(&qualities);
            self.states.insert(
                update.peer_id,
                Arc::new(PlayerAvatarState {
                    #[cfg(test)]
                    peer_id: update.peer_id,
                    incarnation: update.incarnation,
                    small_id: update.peer_id <= u8::MAX as u16,
                    position: update.position,
                    generation,
                    last_inbound_sequence: update.inbound_sequence,
                    outbound_sequence: 0,
                    has_received_first: true,
                    #[cfg(test)]
                    keyframe_qualities: qualities.clone(),
                    #[cfg(test)]
                    keyframe_payloads,
                    #[cfg(test)]
                    deltas: [None, None, None, None],
                    keyframe_generation: generation,
                    keyframe_sequence: 0,
                    last_keyframe: now,
                    keyframe_stretch_shift: 0,
                    small_delta_streak: 0,
                    current_is_keyframe: true,
                    #[cfg(test)]
                    qualities,
                    lazy_current: Some(Arc::clone(&frame)),
                    lazy_keyframe: Some(frame),
                    lazy_deltas: None,
                }),
            );
        }
        self.payload_pool.put(update.payload);
    }

    fn live_sender_snapshot<'a>(
        &self,
        peer_states: &'a [(PeerId, Arc<PlayerAvatarState>)],
    ) -> LiveSenderSnapshot<'a> {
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

    fn finish_cohort_plan(
        &self,
        receiver: PeerId,
        plan: &CohortPlan,
        peers: &[(PeerId, Arc<PlayerAvatarState>)],
    ) -> bool {
        let live = self.live_players.read();
        if live.get(&receiver) != Some(&plan.incarnation) {
            return false;
        }
        if self.membership_generation.load(Ordering::Relaxed) != plan.membership_generation
            && plan.entries.iter().zip(peers).any(|(item, (id, sender))| {
                item.present() && live.get(id) != Some(&sender.incarnation)
            })
        {
            drop(live);
            plan.row.lock().senders.reset_all_baselines();
            return false;
        }
        self.bundle_ratios.insert(receiver, plan.ratio);
        true
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    fn build_sends_for_receiver<'a>(
        &self,
        receiver_id: PeerId,
        receiver_position: [f32; 3],
        bundle_wire_budget: usize,
        peer_states: &'a [(PeerId, Arc<PlayerAvatarState>)],
        spatial_grid: Option<&SpatialGrid>,
        distance_row: Option<DistanceRow<'_>>,
        config: &AvatarSyncConfig,
        now_ms: u64,
        receiver_cycle: usize,
        effective_tick_interval_ms: u64,
        offloaded_empty: bool,
        bypass_empty: bool,
        bundle_cache: &AvatarBundleCache,
        scratch: &mut ReceiverBuildScratch<'a>,
        live_sender_snapshot: Option<&LiveSenderSnapshot<'_>>,
    ) -> Option<OutboundAvatarBatch<'a>> {
        let receiver_incarnation = peer_states
            .iter()
            .find(|(id, _)| *id == receiver_id)?
            .1
            .incarnation;
        self.build_sends_for_receiver_with_incarnation(
            receiver_id,
            receiver_incarnation,
            receiver_position,
            bundle_wire_budget,
            peer_states,
            None,
            spatial_grid,
            distance_row,
            config,
            now_ms,
            receiver_cycle,
            effective_tick_interval_ms,
            offloaded_empty,
            bypass_empty,
            bundle_cache,
            scratch,
            live_sender_snapshot,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_sends_for_receiver_with_incarnation<'a>(
        &self,
        receiver_id: PeerId,
        receiver_incarnation: u64,
        receiver_position: [f32; 3],
        bundle_wire_budget: usize,
        peer_states: &'a [(PeerId, Arc<PlayerAvatarState>)],
        sender_generations: Option<&[u64]>,
        spatial_grid: Option<&SpatialGrid>,
        distance_row: Option<DistanceRow<'_>>,
        config: &AvatarSyncConfig,
        now_ms: u64,
        receiver_cycle: usize,
        effective_tick_interval_ms: u64,
        offloaded_empty: bool,
        bypass_empty: bool,
        bundle_cache: &AvatarBundleCache,
        scratch: &mut ReceiverBuildScratch<'a>,
        live_sender_snapshot: Option<&LiveSenderSnapshot<'_>>,
        templates: Option<&[SenderTemplates<'a>]>,
    ) -> Option<OutboundAvatarBatch<'a>> {
        let row = {
            let live = self.live_players.read();
            if live.get(&receiver_id) != Some(&receiver_incarnation) {
                return None;
            }
            if let Some(existing) = self.tracking.get(&receiver_id) {
                Arc::clone(existing.value())
            } else {
                Arc::clone(self.tracking.entry(receiver_id).or_default().value())
            }
        };
        // Never hold the admission lock while waiting on a receiver or encoding.
        let mut receiver_tracking = row.lock();
        let (membership_generation, live_senders) = {
            let live = self.live_players.read();
            if live.get(&receiver_id) != Some(&receiver_incarnation) {
                return None;
            }
            let generation = self.membership_generation.load(Ordering::Relaxed);
            if let Some(snapshot) = live_sender_snapshot.filter(|snapshot| {
                snapshot.membership_generation == generation
                    && std::ptr::eq(snapshot.peer_states, peer_states)
            }) {
                (generation, snapshot.live_senders.as_slice())
            } else {
                scratch.live_senders.clear();
                scratch.live_senders.extend(
                    peer_states
                        .iter()
                        .map(|(id, state)| live.get(id) == Some(&state.incarnation)),
                );
                (generation, scratch.live_senders.as_slice())
            }
        };
        // Sender teardown waits on this row outside the admission lock. Its
        // incarnation check preserves replacements admitted during old teardown.
        let peer_count = peer_states.len();
        let mut spatial_candidates: Option<Vec<usize>> = None;
        if let Some(grid) = spatial_grid {
            spatial_candidates = Some(grid.ordered_indices(receiver_position, peer_count));
        }
        let initial_send_capacity = peer_count.saturating_sub(1);
        let diagnostic_active = self
            .diagnostics
            .as_ref()
            .is_some_and(|diagnostics| diagnostics.observer_id.get() == Some(&receiver_id));
        let mut diagnostic_items = Vec::new();
        if diagnostic_active {
            diagnostic_items.reserve(initial_send_capacity);
        }
        let mut direct = if config.enable_bundle_compression {
            Vec::new()
        } else {
            Vec::with_capacity(initial_send_capacity)
        };
        scratch.windows.clear();
        let mut cohort_entries = templates.map(|_| vec![PacketToken::default(); peer_count]);
        let bundle = &mut scratch.bundle;
        bundle.clear();
        if config.enable_bundle_compression && bundle.capacity() < initial_send_capacity {
            // Keep the existing sender-count capacity policy, but reserve it once per Rayon
            // folder instead of allocating a new vector for every receiver in that folder.
            bundle.reserve_exact(initial_send_capacity);
        }
        // Refresh on this receiver's first eligible build, rather than consuming a
        // global due flag in whichever slice happens to run at the time. A receiver
        // cycle longer than the refresh interval therefore refreshes every visit.
        let gpu_epoch = distance_row.map(|row| row.epoch);
        let policy = reduction_policy(config);
        let first_distance_update = receiver_tracking.last_distance_update_ms.is_none();
        let update_distances = receiver_tracking.last_reduction_policy != Some(policy)
            || gpu_epoch != receiver_tracking.last_gpu_epoch
            || receiver_tracking
                .last_distance_update_ms
                .is_none_or(|last| now_ms.saturating_sub(last) >= DISTANCE_UPDATE_INTERVAL_MS);
        if update_distances {
            // In large rooms, stagger initial distance-refresh deadlines across receivers
            // so all peers do not recompute O(N^2) distances on the same 500 ms spike tick.
            let stamped_ms = if first_distance_update && peer_count >= 64 {
                now_ms.saturating_sub(
                    (u64::from(receiver_id).wrapping_mul(17)) % DISTANCE_UPDATE_INTERVAL_MS,
                )
            } else {
                now_ms
            };
            receiver_tracking.last_distance_update_ms = Some(stamped_ms);
            receiver_tracking.last_gpu_epoch = gpu_epoch;
            receiver_tracking.last_reduction_policy = Some(policy);
        }
        scratch.sent_senders.clear();
        let mut logical_sends = 0u64;
        let (had_bundle_ratio, initial_bundle_ratio) = if config.enable_bundle_compression {
            match self.bundle_ratios.get(&receiver_id) {
                Some(ratio) => (true, *ratio),
                None => (false, AVATAR_BUNDLE_INITIAL_RATIO),
            }
        } else {
            (false, AVATAR_BUNDLE_INITIAL_RATIO)
        };
        let mut bundle_ratio = initial_bundle_ratio;
        let minimum_interval_ms = config.default_interval_ms.max(1);
        let track_cohort_active = templates.is_some()
            && scratch.cohort_epoch != 0
            && scratch.cohort_seen_sender.len() >= peer_count;
        for offset in 0..peer_count {
            let peer_index = match &spatial_candidates {
                Some(indices) => indices[offset],
                None => offset,
            };
            let sender_id = peer_states[peer_index].0;
            if !update_distances {
                let sender_gen = sender_generations
                    .map_or_else(|| peer_states[peer_index].1.generation, |g| g[peer_index]);
                if receiver_tracking
                    .senders
                    .fast_seen_up_to(sender_id, sender_gen)
                {
                    continue;
                }
            }
            let sender_state = &peer_states[peer_index].1;
            if sender_id == receiver_id || !live_senders[peer_index] {
                continue;
            }
            if !offloaded_empty
                && self
                    .offloaded_pairs
                    .contains_key(&pack_pair(receiver_id, sender_id))
            {
                continue;
            }
            let bypass_reduction =
                !bypass_empty && self.bypass_reduction_ids.contains_key(&sender_id);
            let pair_decision = || {
                distance_row
                    .and_then(|row| row.get(peer_index))
                    .unwrap_or_else(|| {
                        let distance =
                            distance_sq_position(receiver_position, sender_state.position);
                        let (interval_byte, interval_ms) =
                            calculate_interval_from_distance_sq(distance, config);
                        ReductionDecision {
                            quality: quality_from_distance_sq(distance, config),
                            interval_byte,
                            interval_ms,
                        }
                    })
            };
            let mut entry =
                receiver_tracking
                    .senders
                    .get_or_insert_with(sender_id, peer_count, || {
                        ReceiverTracking::new(sender_state.incarnation, pair_decision())
                    });
            if entry.tracking.incarnation != sender_state.incarnation {
                entry.reset_incarnation(sender_state.incarnation, pair_decision());
            }
            let tracking = &mut *entry.tracking;
            if update_distances {
                let decision = pair_decision();
                if tracking.cached_interval_ms != decision.interval_ms {
                    tracking.late_ms = 0;
                }
                tracking.cached_quality_index = decision.quality;
                tracking.cached_interval_byte = decision.interval_byte;
                tracking.cached_interval_ms = decision.interval_ms;
            }
            let quality_index = if bypass_reduction {
                BitQuality::High as u8
            } else {
                tracking.cached_quality_index
            };
            if sender_state.generation <= tracking.last_seen_generation {
                continue;
            }
            let late_ms = if bypass_reduction || tracking.last_seen_generation == 0 {
                0
            } else {
                let interval = tracking.cached_interval_ms.max(minimum_interval_ms);
                let elapsed = now_ms.saturating_sub(tracking.last_sent_ms);
                let Some(late) = elapsed
                    .saturating_add(u64::from(tracking.late_ms))
                    .checked_sub(interval)
                else {
                    continue;
                };
                // Avoid adding a whole visit of rounding error to every send.
                // Discard debt after an idle interval and never catch up in bursts.
                if late >= interval {
                    0
                } else {
                    late.min(interval / 2).min(u64::from(u8::MAX)) as u8
                }
            };
            let current_quality = bit_quality_from_index(quality_index);
            if let (Some(templates), Some(entries)) = (templates, &mut cohort_entries) {
                let mode = if !config.enable_delta_compression || bypass_reduction {
                    0
                } else if !sender_state.current_is_keyframe
                    && tracking.baseline_keyframe_generation == sender_state.keyframe_generation
                    && tracking.baseline_quality == quality_index
                {
                    2
                } else {
                    1
                };
                let choice = templates[peer_index].select(
                    sender_state,
                    current_quality,
                    mode,
                    &self.payload_pool,
                    &self.profiler,
                    |has_extras| {
                        *bundle_cache.prefer_full[quality_index as usize][usize::from(has_extras)]
                            .get_or_init(|| {
                                prefer_full_poses(
                                    peer_states,
                                    config,
                                    now_ms,
                                    current_quality,
                                    has_extras,
                                    &self.payload_pool,
                                    &self.profiler,
                                    &bundle_cache.codec,
                                )
                            })
                    },
                );
                if choice.valid_current {
                    entry.record_send(sender_state.generation, now_ms, late_ms);
                }
                let Some(template) = choice.template else {
                    continue;
                };
                let tracking = entry.tracking;
                if let Some(baseline) = choice.baseline_after {
                    tracking.baseline_keyframe_generation = baseline;
                    tracking.baseline_quality = quality_index;
                }
                let interval = if bypass_reduction {
                    0
                } else {
                    advertised_interval_byte(
                        tracking.cached_interval_byte,
                        tracking.cached_interval_ms,
                        receiver_cycle,
                        effective_tick_interval_ms,
                        config.default_interval_ms,
                    )
                };
                entries[peer_index] = PacketToken::new(template, interval);
                if track_cohort_active
                    && scratch.cohort_seen_sender[peer_index] != scratch.cohort_epoch
                {
                    scratch.cohort_seen_sender[peer_index] = scratch.cohort_epoch;
                    scratch.cohort_active_indices.push(peer_index);
                }
                logical_sends += 1;
                if diagnostic_active {
                    diagnostic_items.push((sender_id, quality_index, choice.delta));
                }
                continue;
            }
            let Some(current_packet) =
                sender_state.current_quality(current_quality, &self.payload_pool, &self.profiler)
            else {
                continue;
            };
            entry.record_send(sender_state.generation, now_ms, late_ms);
            let tracking = entry.tracking;
            let cached_interval_byte = tracking.cached_interval_byte;
            let cached_interval_ms = tracking.cached_interval_ms;
            let baseline_keyframe_generation = tracking.baseline_keyframe_generation;
            let baseline_quality = tracking.baseline_quality;
            let interval_byte = if bypass_reduction {
                0
            } else {
                advertised_interval_byte(
                    cached_interval_byte,
                    cached_interval_ms,
                    receiver_cycle,
                    effective_tick_interval_ms,
                    config.default_interval_ms,
                )
            };

            let delta_packet = if config.enable_delta_compression
                && !bypass_reduction
                && !sender_state.current_is_keyframe
                && baseline_keyframe_generation == sender_state.keyframe_generation
                && baseline_quality == quality_index
                && !*bundle_cache.prefer_full[quality_index as usize]
                    [usize::from(!current_packet.additional_data.is_empty())]
                .get_or_init(|| {
                    prefer_full_poses(
                        peer_states,
                        config,
                        now_ms,
                        current_quality,
                        !current_packet.additional_data.is_empty(),
                        &self.payload_pool,
                        &self.profiler,
                        &bundle_cache.codec,
                    )
                }) {
                sender_state.delta_quality(current_quality, &self.payload_pool, &self.profiler)
            } else {
                None
            };
            let send_delta = delta_packet.is_some();

            let (channel, packet_bytes, interval_offset) = if let Some(delta) = delta_packet {
                if sender_state.small_id {
                    (channels::DELTA_AVATAR, &delta.bytes_small, 2)
                } else {
                    (channels::DELTA_AVATAR, &delta.bytes_large, 3)
                }
            } else {
                // A receiver can need a full frame after a quality/baseline transition even
                // though the sender's newest state is already newer than the global keyframe.
                // Re-sending that older keyframe makes additional avatar data move backwards.
                // Send the current full frame instead and keep deltas paused until the next
                // real keyframe establishes a baseline both sides agree on.
                let current_is_newer_than_keyframe = config.enable_delta_compression
                    && !bypass_reduction
                    && !sender_state.current_is_keyframe
                    && sender_state.generation != sender_state.keyframe_generation;
                let packet = if config.enable_delta_compression && !bypass_reduction {
                    if current_is_newer_than_keyframe {
                        current_packet
                    } else {
                        let Some(keyframe) = sender_state.keyframe_quality(
                            current_quality,
                            &self.payload_pool,
                            &self.profiler,
                        ) else {
                            continue;
                        };
                        keyframe
                    }
                } else {
                    current_packet
                };
                if config.enable_delta_compression && !bypass_reduction {
                    tracking.baseline_keyframe_generation = if current_is_newer_than_keyframe {
                        NO_RECEIVER_BASELINE
                    } else {
                        sender_state.keyframe_generation
                    };
                    tracking.baseline_quality = quality_index;
                }
                if sender_state.small_id {
                    (packet.channel_small, &packet.bytes_small, 1)
                } else {
                    (packet.channel_large, &packet.bytes_large, 2)
                }
            };
            logical_sends += 1;
            scratch
                .sent_senders
                .push((sender_id, sender_state.incarnation));
            if diagnostic_active {
                diagnostic_items.push((sender_id, quality_index, send_delta));
            }

            if config.enable_bundle_compression {
                if !bundle_cache.windows.is_empty() {
                    let window = peer_index / SENDER_WINDOW;
                    if scratch
                        .windows
                        .last()
                        .is_none_or(|&(last, _)| last != window)
                    {
                        scratch.windows.push((window, bundle.len()));
                    }
                }
                bundle.push(BundleAvatarSend {
                    sender_id,
                    original_channel: channel,
                    // The tick's immutable peer snapshot owns these bytes through
                    // encoding and flush. Only admitted cache keys need a clone.
                    payload: packet_bytes,
                    interval_offset,
                    interval_byte,
                });
            } else {
                direct.push(OutboundAvatarSend::Borrowed {
                    sender_id: Some(sender_id),
                    channel,
                    payload: packet_bytes,
                    patch: Some((interval_offset, interval_byte)),
                });
            }
        }

        drop(receiver_tracking);
        if let Some(entries) = cohort_entries {
            return (logical_sends > 0).then_some(OutboundAvatarBatch {
                receiver: receiver_id,
                sends: direct,
                diagnostic_items,
                logical_sends: logical_sends as usize,
                plan: Some(CohortPlan {
                    entries,
                    wire_budget: bundle_wire_budget,
                    ratio: bundle_ratio,
                    membership_generation,
                    incarnation: receiver_incarnation,
                    row,
                }),
            });
        }
        if config.enable_bundle_compression {
            if scratch.windows.is_empty() {
                emit_greedy_avatar_bundles(
                    &mut direct,
                    bundle,
                    &mut bundle_ratio,
                    &self.profiler,
                    config,
                    bundle_cache,
                    bundle_wire_budget,
                );
            } else {
                for (i, &(window, start)) in scratch.windows.iter().enumerate() {
                    let end = scratch
                        .windows
                        .get(i + 1)
                        .map_or(bundle.len(), |&(_, start)| start);
                    let items = &bundle[start..end];
                    if items.len() == SENDER_WINDOW {
                        let slot = &bundle_cache.windows[window];
                        bundle_cache.emit_window(
                            &mut direct,
                            items,
                            slot,
                            &mut bundle_ratio,
                            &self.profiler,
                            config,
                            bundle_wire_budget,
                        );
                    } else {
                        emit_greedy_avatar_bundles(
                            &mut direct,
                            items,
                            &mut bundle_ratio,
                            &self.profiler,
                            config,
                            bundle_cache,
                            bundle_wire_budget,
                        );
                    }
                }
            }
        }
        bundle.clear();
        let live = self.live_players.read();
        if live.get(&receiver_id) != Some(&receiver_incarnation) {
            return None;
        }
        // Both generation reads are under the admission lock. An unchanged
        // generation proves every snapshotted sender still has its incarnation.
        if self.membership_generation.load(Ordering::Relaxed) != membership_generation
            && scratch
                .sent_senders
                .iter()
                .any(|(id, incarnation)| live.get(id) != Some(incarnation))
        {
            drop(live);
            // Encoding raced a sender departure/reuse. Do not emit its old
            // frame, and retry still-live frames on the next receiver visit.
            // Never wait on a receiver while holding the admission gate.
            row.lock().senders.reset_all_baselines();
            return None;
        }
        if config.enable_bundle_compression
            && (!had_bundle_ratio || (bundle_ratio - initial_bundle_ratio).abs() > 0.005)
        {
            self.bundle_ratios.insert(receiver_id, bundle_ratio);
        }
        // Only direct sends escape; scratch holds no bundle items between builds.
        bundle.clear();
        (!direct.is_empty()).then_some(OutboundAvatarBatch {
            receiver: receiver_id,
            sends: direct,
            diagnostic_items,
            logical_sends: logical_sends as usize,
            plan: None,
        })
    }

    fn advance_slice_state(
        &self,
        peer_states: &[(PeerId, Arc<PlayerAvatarState>)],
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

impl AvatarSyncConfig {
    pub fn apply_env_tuning(mut self) -> Self {
        self.min_receiver_slices = env_usize("BASIS_AVATAR_MIN_RECEIVER_SLICES")
            .unwrap_or(self.min_receiver_slices)
            .clamp(1, MAX_SLICE_COUNT);
        self.max_receiver_slices = env_usize("BASIS_AVATAR_MAX_RECEIVER_SLICES")
            .unwrap_or(self.max_receiver_slices)
            .max(self.min_receiver_slices)
            .min(MAX_SLICE_COUNT);
        self.tick_budget_ms = env_f64("BASIS_AVATAR_TICK_BUDGET_MS").unwrap_or(self.tick_budget_ms);
        self.receiver_cycle_budget_ms = env_f64("BASIS_AVATAR_RECEIVER_CYCLE_BUDGET_MS")
            .unwrap_or(self.receiver_cycle_budget_ms);
        self.spatial_cull_enabled =
            env_bool("BASIS_AVATAR_SPATIAL_CULL").unwrap_or(self.spatial_cull_enabled);
        self.enable_bsr_profiling =
            env_bool("EnableBSRProfiling").unwrap_or(self.enable_bsr_profiling);
        self
    }
}

fn env_usize(name: &str) -> Option<usize> {
    env::var(name).ok()?.parse().ok()
}

fn env_f64(name: &str) -> Option<f64> {
    env::var(name).ok()?.parse().ok()
}

fn env_bool(name: &str) -> Option<bool> {
    let value = env::var(name).ok()?;
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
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
    receiver_groups: Vec<(basis_transport::PeerSession, OutboundAvatarBatch<'a>)>,
    system: &AvatarSyncSystem,
    flush_lanes: usize,
    #[cfg(target_os = "linux")] sendmmsg: bool,
) -> Result<()> {
    let diagnostics = system.diagnostics.as_deref();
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
        let send_chunk = |chunk: &[(basis_transport::PeerSession, OutboundAvatarBatch<'a>)]| {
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
                diagnostics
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
    let flush_batch = |(session, batch): &(
        basis_transport::PeerSession,
        OutboundAvatarBatch<'a>,
    )|
     -> Result<()> {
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
    peers: &[(PeerId, Arc<PlayerAvatarState>)],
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
        let Some(deltas) = state.lazy_deltas.as_ref() else {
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

#[cfg(test)]
fn quality_payloads(qualities: &[Option<PreSerializedQuality>; 4]) -> [Option<Bytes>; 4] {
    std::array::from_fn(|index| {
        qualities[index].as_ref().and_then(|packet| {
            let quality = match index {
                0 => BitQuality::VeryLow,
                1 => BitQuality::Low,
                2 => BitQuality::Medium,
                _ => BitQuality::High,
            };
            let end = 3 + quality.payload_len();
            (packet.bytes_small.len() >= end).then(|| packet.bytes_small.slice(3..end))
        })
    })
}

#[cfg(test)]
fn lazy_frame_eager_view(frame: &LazyQualityFrame) -> [Option<PreSerializedQuality>; 4] {
    let mut qualities = [None, None, None, None];
    if let Some(Ok(Some(packet))) = frame.qualities[frame.source_quality as usize].get() {
        qualities[frame.source_quality as usize] = Some(packet.clone());
    }
    qualities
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

#[cfg(test)]
fn update_outbound_delta_state(
    state: &mut PlayerAvatarState,
    qualities: [Option<PreSerializedQuality>; 4],
    generation: u64,
    config: &AvatarSyncConfig,
    now: Instant,
) {
    let current_payloads = quality_payloads(&qualities);
    let keyframe_interval = effective_keyframe_interval_ms(config, state.keyframe_stretch_shift);
    let mut is_keyframe = !config.enable_delta_compression
        || state.keyframe_payloads[BitQuality::High as usize].is_none()
        || now.duration_since(state.last_keyframe)
            >= Duration::from_millis(keyframe_interval.max(1));

    let high_delta = if !is_keyframe {
        match (
            state.keyframe_payloads[BitQuality::High as usize].as_ref(),
            current_payloads[BitQuality::High as usize].as_ref(),
        ) {
            (Some(baseline), Some(current)) => {
                match build_delta(baseline.as_ref(), current.as_ref(), BitQuality::High) {
                    Ok(delta) if delta.len() < BitQuality::High.payload_len() => {
                        update_keyframe_stretch(state, config, delta.len());
                        Some(delta)
                    }
                    Ok(_) | Err(_) => {
                        is_keyframe = true;
                        state.keyframe_stretch_shift = 0;
                        state.small_delta_streak = 0;
                        None
                    }
                }
            }
            _ => {
                is_keyframe = true;
                None
            }
        }
    } else {
        None
    };

    if is_keyframe {
        state.keyframe_qualities = qualities.clone();
        state.keyframe_payloads = current_payloads;
        state.deltas = [None, None, None, None];
        state.keyframe_generation = generation;
        state.keyframe_sequence = state.outbound_sequence;
        state.last_keyframe = now;
        state.current_is_keyframe = true;
    } else {
        state.deltas = build_delta_packets(
            state.peer_id,
            state.outbound_sequence,
            state.keyframe_sequence,
            &state.keyframe_payloads,
            &current_payloads,
            &qualities,
            high_delta.as_deref(),
        );
        state.current_is_keyframe = false;
    }
    state.qualities = qualities;
}

fn update_lazy_outbound_delta_state(
    state: &mut PlayerAvatarState,
    current: Arc<LazyQualityFrame>,
    generation: u64,
    config: &AvatarSyncConfig,
    now: Instant,
    pool: &BytePool,
    profiler: &BsrProfiler,
) -> Result<()> {
    let current_payload = current.payload(pool, profiler, BitQuality::High)?;
    let keyframe_interval = effective_keyframe_interval_ms(config, state.keyframe_stretch_shift);
    let mut is_keyframe = !config.enable_delta_compression
        || state
            .lazy_keyframe
            .as_ref()
            .and_then(|frame| {
                frame
                    .quality(pool, profiler, BitQuality::High)
                    .ok()
                    .flatten()
            })
            .is_none()
        || now.duration_since(state.last_keyframe)
            >= Duration::from_millis(keyframe_interval.max(1));

    let mut high_delta = None;
    if !is_keyframe {
        let baseline = state
            .lazy_keyframe
            .as_ref()
            .map(|frame| frame.payload(pool, profiler, BitQuality::High))
            .transpose()?
            .flatten();
        match (baseline, current_payload) {
            (Some(baseline), Some(current_payload)) => {
                let mut delta = pool.take(0);
                match build_delta_into(
                    baseline.as_ref(),
                    current_payload.as_ref(),
                    BitQuality::High,
                    &mut delta,
                ) {
                    Ok(len) if len < BitQuality::High.payload_len() => {
                        update_keyframe_stretch(state, config, len);
                        high_delta = Some(delta);
                    }
                    Ok(_) | Err(_) => {
                        pool.put(delta);
                        is_keyframe = true;
                        state.keyframe_stretch_shift = 0;
                        state.small_delta_streak = 0;
                    }
                }
            }
            _ => {
                is_keyframe = true;
            }
        }
    }

    #[cfg(test)]
    let current_qualities = lazy_frame_eager_view(&current);
    if is_keyframe {
        #[cfg(test)]
        {
            state.keyframe_qualities = current_qualities.clone();
            state.keyframe_payloads = quality_payloads(&current_qualities);
            state.deltas = [None, None, None, None];
        }
        state.lazy_keyframe = Some(Arc::clone(&current));
        state.lazy_deltas = None;
        state.keyframe_generation = generation;
        state.keyframe_sequence = state.outbound_sequence;
        state.last_keyframe = now;
        state.current_is_keyframe = true;
    } else {
        let baseline = state
            .lazy_keyframe
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing lazy keyframe frame"))?;
        let Some(delta_buf) = high_delta else {
            anyhow::bail!("missing High delta for non-keyframe");
        };
        let built = LazyDeltaFrame::new(
            Arc::clone(&current),
            baseline,
            state.outbound_sequence,
            state.keyframe_sequence,
            &delta_buf,
            pool,
            profiler,
        );
        pool.put(delta_buf);
        state.lazy_deltas = Some(built?);
        #[cfg(test)]
        {
            state.deltas = [None, None, None, None];
        }
        state.current_is_keyframe = false;
    }
    #[cfg(test)]
    {
        state.qualities = current_qualities;
    }
    state.lazy_current = Some(current);
    Ok(())
}

#[cfg(test)]
fn build_delta_packets(
    peer_id: PeerId,
    outbound_sequence: u8,
    base_sequence: u8,
    baselines: &[Option<Bytes>; 4],
    current: &[Option<Bytes>; 4],
    qualities: &[Option<PreSerializedQuality>; 4],
    reusable_high_delta: Option<&[u8]>,
) -> [Option<PreSerializedDelta>; 4] {
    std::array::from_fn(|index| {
        let baseline = baselines[index].as_ref()?;
        let current = current[index].as_ref()?;
        let quality = match index {
            0 => BitQuality::VeryLow,
            1 => BitQuality::Low,
            2 => BitQuality::Medium,
            _ => BitQuality::High,
        };
        let body = if quality == BitQuality::High {
            if let Some(delta) = reusable_high_delta {
                std::borrow::Cow::Borrowed(delta)
            } else {
                std::borrow::Cow::Owned(
                    build_delta(baseline.as_ref(), current.as_ref(), quality).ok()?,
                )
            }
        } else {
            std::borrow::Cow::Owned(build_delta(baseline.as_ref(), current.as_ref(), quality).ok()?)
        };
        let additional_data = qualities[index]
            .as_ref()
            .map(|packet| packet.additional_data.as_ref())
            .unwrap_or(&[]);
        Some(pre_serialize_delta(
            peer_id,
            outbound_sequence,
            base_sequence,
            quality,
            body.as_ref(),
            additional_data,
        ))
    })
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

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn build_quality_packets(
    pool: &BytePool,
    profiler: &BsrProfiler,
    peer_id: PeerId,
    outbound_sequence: u8,
    inbound_quality: BitQuality,
    payload: &[u8],
    additional_data: &[u8],
    strip_additional_data_at_low_quality: bool,
) -> Result<[Option<PreSerializedQuality>; 4]> {
    let mut qualities: [Option<PreSerializedQuality>; 4] = [None, None, None, None];
    match inbound_quality {
        BitQuality::High => {
            qualities[BitQuality::High as usize] = Some(pre_serialize(
                peer_id,
                outbound_sequence,
                BitQuality::High,
                payload,
                additional_data,
            ));
            let mut medium = pool.take(BitQuality::Medium.payload_len());
            let mut low = pool.take(BitQuality::Low.payload_len());
            let mut very_low = pool.take(BitQuality::VeryLow.payload_len());
            repack_high_to_lower_into(payload, BitQuality::Medium, &mut medium)?;
            repack_high_to_lower_into(payload, BitQuality::Low, &mut low)?;
            repack_high_to_lower_into(payload, BitQuality::VeryLow, &mut very_low)?;
            qualities[BitQuality::Medium as usize] = Some(pre_serialize(
                peer_id,
                outbound_sequence,
                BitQuality::Medium,
                &medium,
                additional_data,
            ));
            let low_additional = if strip_additional_data_at_low_quality {
                &[][..]
            } else {
                additional_data
            };
            qualities[BitQuality::Low as usize] = Some(pre_serialize(
                peer_id,
                outbound_sequence,
                BitQuality::Low,
                &low,
                low_additional,
            ));
            qualities[BitQuality::VeryLow as usize] = Some(pre_serialize(
                peer_id,
                outbound_sequence,
                BitQuality::VeryLow,
                &very_low,
                low_additional,
            ));
            pool.put(medium);
            pool.put(low);
            pool.put(very_low);
            profiler.add_pre_serializations(4);
        }
        other => {
            let target_additional = if strip_additional_data_at_low_quality
                && matches!(other, BitQuality::Low | BitQuality::VeryLow)
            {
                &[][..]
            } else {
                additional_data
            };
            qualities[other as usize] = Some(pre_serialize(
                peer_id,
                outbound_sequence,
                other,
                payload,
                target_additional,
            ));
            profiler.add_pre_serializations(1);
        }
    }
    Ok(qualities)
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
#[inline(always)]
fn distance_sq_position(receiver: [f32; 3], sender: [f32; 3]) -> f32 {
    let dx = receiver[0] - sender[0];
    let dy = receiver[1] - sender[1];
    let dz = receiver[2] - sender[2];
    dx * dx + dy * dy + dz * dz
}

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

fn quality_from_distance_sq(distance_sq: f32, config: &AvatarSyncConfig) -> u8 {
    if distance_sq <= config.high_distance_sq {
        BitQuality::High as u8
    } else if distance_sq <= config.medium_distance_sq {
        BitQuality::Medium as u8
    } else if distance_sq <= config.low_distance_sq {
        BitQuality::Low as u8
    } else {
        BitQuality::VeryLow as u8
    }
}

fn calculate_interval_from_distance_sq(distance_sq: f32, config: &AvatarSyncConfig) -> (u8, u64) {
    let base_interval_ms = config.default_interval_ms.max(1) as i32;
    let raw_interval = (base_interval_ms as f32
        * (config.base_multiplier + distance_sq * config.increase_rate))
        as i32;
    let interval_byte = channels::encode_avatar_interval_byte(raw_interval, base_interval_ms);
    let actual_interval =
        channels::decode_avatar_interval_ms(interval_byte, base_interval_ms).max(1) as u64;
    (interval_byte, actual_interval)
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
mod tests {
    use super::*;
    use basis_protocol::avatar::{decode_avatar_bundle, encode_avatar_bundle, AvatarBundleItem};

    #[test]
    fn sender_tracking_preserves_baselines_across_sparse_ids_growth_and_reclaim() {
        let mut row = SenderTracking::default();
        let baseline = || ReceiverTracking {
            incarnation: 9,
            last_seen_generation: 42,
            last_sent_ms: 100,
            late_ms: 0,
            cached_quality_index: 0,
            cached_interval_byte: 1,
            cached_interval_ms: 20,
            baseline_keyframe_generation: 41,
            baseline_quality: 0,
        };
        row.get_or_insert_with(100, 2, baseline);
        row.get_or_insert_with(u16::MAX, 2, baseline);
        assert!(row.dense.is_empty());
        row.get_or_insert_with(101, 100, baseline);
        assert_eq!(
            row.get_or_insert_with(100, 100, || unreachable!())
                .tracking
                .last_seen_generation,
            42
        );
        row.remove(&101);
        row.shrink_to_fit();
        assert!(row.dense.len() <= 2);
        assert_eq!(row.get(&100).unwrap().baseline_keyframe_generation, 41);
        assert_eq!(row.get(&u16::MAX).unwrap().incarnation, 9);
        row.invalidate_delta_baselines();
        for id in [100, u16::MAX] {
            let sender = row.get(&id).unwrap();
            assert_eq!(sender.baseline_keyframe_generation, 0);
            assert_eq!(sender.baseline_quality, u8::MAX);
            assert_eq!(sender.last_seen_generation, 42);
        }
        row.remove(&100);
        assert!(row.get(&100).is_none());
    }

    #[test]
    fn worker_spread_preserves_cohort_boundaries_and_visits_each_receiver_once() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(8)
            .build()
            .unwrap();
        for size in [RECEIVER_BUILD_MIN_BATCH, RECEIVER_COHORT_SIZE] {
            for count in [1, 15, 16, 17, 129, 601] {
                let receivers = (0..count).collect::<Vec<_>>();
                for workers in [1, 2, 3, 5, 8] {
                    let jobs = workers.min(receivers.len().div_ceil(size));
                    let allocations = AtomicUsize::new(0);
                    let active = AtomicUsize::new(0);
                    let result = pool.install(|| {
                        let caller = thread::current().id();
                        build_receiver_groups(
                            &receivers,
                            size,
                            jobs,
                            |used: &mut bool, group, out: &mut Vec<usize>| {
                                if !*used {
                                    *used = true;
                                    allocations.fetch_add(1, Ordering::Relaxed);
                                }
                                if jobs == 1 {
                                    assert_eq!(thread::current().id(), caller);
                                }
                                assert!(active.fetch_add(1, Ordering::SeqCst) < jobs);
                                assert_eq!(group[0] % size, 0);
                                assert_eq!(group.len(), size.min(count - group[0]));
                                thread::yield_now();
                                active.fetch_sub(1, Ordering::SeqCst);
                                out.extend_from_slice(group);
                            },
                        )
                    });
                    assert_eq!(result, receivers);
                    assert_eq!(allocations.load(Ordering::Relaxed), jobs);
                }
            }
        }
    }

    #[test]
    fn send_settings_refresh_isolated_from_old_ticks_and_unrelated_edits() {
        let mut settings = receiver_build_test_config();
        let system = AvatarSyncSystem::new(settings.clone());
        let before = system.config.read().workers.clone();
        settings.bundle_zstd_level += 1;
        system.update_config(settings.clone());
        assert!(Arc::ptr_eq(&before, &system.config.read().workers));
        settings.max_degree_of_parallelism = 1;
        system.update_config(settings.clone());
        let pinned = system.config.read().workers.clone();
        assert!(!Arc::ptr_eq(&before, &pinned));
        settings.send_phase_budget_percent = 70;
        system.update_config(settings);
        pinned.lock().record(1_000, 1, 4, Duration::from_millis(1));
        let send = system.stats().send;
        assert_eq!((send.workers, send.cap, send.budget_percent), (1, 1, 70));
        assert_eq!(send.pairs_per_worker_ms, 0.0);
    }

    #[test]
    fn receiver_flush_visits_every_receiver_once_with_bounded_concurrency() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(8)
            .build()
            .unwrap();
        for lanes in [0, 1, 2, 4, 6, 8] {
            for count in [0, 1, 3, 17, 65] {
                let receivers = (0..count).collect::<Vec<_>>();
                let visits = (0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>();
                let active = AtomicUsize::new(0);
                let peak = AtomicUsize::new(0);
                pool.install(|| {
                    try_for_each_receiver_flush(&receivers, lanes, |receiver| {
                        let concurrent = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(concurrent, Ordering::SeqCst);
                        visits[*receiver].fetch_add(1, Ordering::SeqCst);
                        thread::yield_now();
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    })
                })
                .unwrap();
                assert!(visits
                    .iter()
                    .all(|visits| visits.load(Ordering::SeqCst) == 1));
                assert_eq!(active.load(Ordering::SeqCst), 0);
                if lanes > 0 {
                    assert!(peak.load(Ordering::SeqCst) <= lanes);
                }
            }
        }
    }

    #[test]
    fn receiver_flush_propagates_transport_failure() {
        for lanes in [0, 1, 2, 4, 6, 8] {
            let visits = AtomicU64::new(0);
            let error = try_for_each_receiver_flush(&[1, 2, 3], lanes, |receiver| {
                visits.fetch_add(1, Ordering::Relaxed);
                if *receiver == 2 {
                    anyhow::bail!("send failed");
                }
                Ok(())
            })
            .unwrap_err();
            assert_eq!(error.to_string(), "send failed");
            assert_eq!(visits.load(Ordering::Relaxed), 3);
        }
    }

    #[test]
    fn profile_window_capture_preserves_counters_and_gating() {
        let profiler = BsrProfiler::new(false);
        profiler.add_tick(3);
        profiler.try_capture_window();
        assert!(profiler.latest().is_none());
        profiler.set_enabled(true);
        profiler.add_tick(3);
        profiler.add_sends(2);
        profiler.add_phase_micros(BsrPhase::Drain, 12);
        profiler.add_bundle_emitted(2, 100, 50, 7, true);
        profiler.try_capture_window();
        assert!(profiler.latest().is_none()); // Five-second gate still applies.
        profiler.last_capture_micros.store(0, Ordering::Relaxed);
        profiler.try_capture_window();
        let snapshot = profiler.latest().unwrap();
        assert_eq!(
            (snapshot.ticks, snapshot.messages, snapshot.sends),
            (1, 3, 2)
        );
        assert_eq!(snapshot.drain_micros, 12);
        assert_eq!(snapshot.bundle_messages, 2);
        assert_eq!(snapshot.bundle_raw_bytes, 100);
        assert_eq!(snapshot.bundle_compressed_bytes, 50);
        assert_eq!(snapshot.bundle_zstd_micros, 7);
        assert_eq!(profiler.tick_count.load(Ordering::Relaxed), 0);
        profiler.try_capture_window();
        assert_eq!(profiler.latest().unwrap().captured_at, snapshot.captured_at);
    }

    #[test]
    fn bundle_cache_retains_borrowed_payload_backing_until_cache_drop() {
        struct Owner {
            dropped: Arc<AtomicBool>,
        }
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &[1, 2, 3, 4]
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Relaxed);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let cache = AvatarBundleCache::default();
        {
            let payload = Bytes::from_owner(Owner {
                dropped: Arc::clone(&dropped),
            });
            cache
                .cell_for(
                    &[BundleAvatarSend {
                        sender_id: 0,
                        original_channel: channels::DELTA_AVATAR,
                        payload: &payload,
                        interval_offset: 1,
                        interval_byte: 20,
                    }],
                    AvatarBundleCompression::Lz4,
                )
                .unwrap();
        }
        assert!(!dropped.load(Ordering::Relaxed));
        drop(cache);
        assert!(dropped.load(Ordering::Relaxed));
    }

    #[test]
    fn bundle_cache_fingerprint_collisions_preserve_full_identity() {
        let first = Bytes::from_static(&[1, 2, 3, 4]);
        let second = Bytes::from_static(&[5, 6, 7, 8]);
        let different_backing = Bytes::from(vec![1, 2, 3, 4]);
        let base = vec![
            BundleAvatarSend {
                sender_id: 0,
                original_channel: channels::DELTA_AVATAR,
                payload: &first,
                interval_offset: 1,
                interval_byte: 20,
            },
            BundleAvatarSend {
                sender_id: 0,
                original_channel: channels::DELTA_AVATAR,
                payload: &second,
                interval_offset: 1,
                interval_byte: 20,
            },
        ];
        let mut variants = vec![(base.clone(), AvatarBundleCompression::Lz4)];
        let mut patched = base.clone();
        patched[0].interval_byte += 1;
        variants.push((patched, AvatarBundleCompression::Lz4));
        let mut offset = base.clone();
        offset[0].interval_offset += 1;
        variants.push((offset, AvatarBundleCompression::Lz4));
        let mut channel = base.clone();
        channel[0].original_channel += 1;
        variants.push((channel, AvatarBundleCompression::Lz4));
        let mut reversed = base.clone();
        reversed.reverse();
        variants.push((reversed, AvatarBundleCompression::Lz4));
        let mut backing = base.clone();
        backing[0].payload = &different_backing;
        variants.push((backing, AvatarBundleCompression::Lz4));
        variants.push((
            base.clone(),
            AvatarBundleCompression::ZstdDictionary { level: -2 },
        ));
        variants.push((base, AvatarBundleCompression::ZstdDictionary { level: 1 }));
        let collide = |items: &[BundleAvatarSend<'_>], compression| {
            let mut lookup = BundleCacheLookup::new(items, compression);
            lookup.fingerprint = 7;
            lookup
        };
        let mut entries = HashMap::new();
        for (index, (items, compression)) in variants.iter().enumerate() {
            entries.insert(
                BundleCacheKey {
                    lookup: collide(items, *compression),
                    _owners: items
                        .iter()
                        .map(|item| Bytes::clone(item.payload))
                        .collect(),
                },
                index,
            );
        }
        assert_eq!(entries.len(), variants.len());
        for (index, (items, compression)) in variants.iter().enumerate() {
            assert_eq!(entries.get(&collide(items, *compression)), Some(&index));
        }
    }

    #[test]
    fn bundle_cache_preserves_exact_encoded_bytes_and_patch_identity() {
        let config = receiver_build_test_config();
        let profiler = BsrProfiler::new(false);
        let cache = AvatarBundleCache::default();
        let payloads = (0..6)
            .map(|index| {
                Bytes::from(
                    (0..80)
                        .map(|offset| ((index * 37 + offset * 13) % 256) as u8)
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        let mut bundle = payloads
            .iter()
            .map(|payload| BundleAvatarSend {
                sender_id: 0,
                original_channel: channels::DELTA_AVATAR,
                payload,
                interval_offset: 2,
                interval_byte: 20,
            })
            .collect::<Vec<_>>();
        let expected = |items: &[BundleAvatarSend<'_>]| {
            let slices = items
                .iter()
                .map(|item| AvatarBundleSlice {
                    original_channel: item.original_channel,
                    payload: item.payload,
                    interval_patch: Some((item.interval_offset, item.interval_byte)),
                })
                .collect::<Vec<_>>();
            try_encode_avatar_bundle_slices_with_compression(&slices, AvatarBundleCompression::Lz4)
                .unwrap()
        };
        let key = BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4);
        assert_eq!(key.raw_len, expected(&bundle).raw_len);
        assert_eq!(key.flags, expected(&bundle).bytes[0]);
        for _ in 0..2 {
            let mut direct = Vec::new();
            let mut slices = Vec::new();
            let result = try_emit_bundle_range(
                &mut direct,
                &bundle,
                0..bundle.len(),
                &profiler,
                &config,
                &cache,
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                &mut slices,
            )
            .unwrap();
            assert!(matches!(result, BundleEmit::Emitted { .. }));
            assert_eq!(direct.len(), 1);
            assert_eq!(direct[0].payload(), expected(&bundle).bytes);
        }
        assert_eq!(cache.entries.len(), 1);

        bundle[0].interval_byte += 1;
        let mut direct = Vec::new();
        let mut slices = Vec::new();
        try_emit_bundle_range(
            &mut direct,
            &bundle,
            0..bundle.len(),
            &profiler,
            &config,
            &cache,
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &mut slices,
        )
        .unwrap();
        assert_eq!(direct[0].payload(), expected(&bundle).bytes);
        assert_eq!(cache.entries.len(), 2);
        assert_ne!(
            BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4),
            BundleCacheLookup::new(
                &bundle,
                AvatarBundleCompression::ZstdDictionary { level: -2 }
            )
        );
    }

    #[test]
    fn encoded_window_matches_identity_and_replays_fallback_output() {
        let payloads = (0..SENDER_WINDOW)
            .map(|index| Bytes::from(vec![index as u8; 8]))
            .collect::<Vec<_>>();
        let items = payloads
            .iter()
            .enumerate()
            .map(|(index, payload)| BundleAvatarSend {
                sender_id: index as PeerId,
                original_channel: channels::PLAYER_AVATAR_HIGH,
                payload,
                interval_offset: 2,
                interval_byte: index as u8,
            })
            .collect::<Vec<_>>();
        let encoded = EncodedWindow {
            inputs: items
                .iter()
                .map(|item| {
                    (
                        item.sender_id,
                        item.payload.clone(),
                        item.original_channel,
                        item.interval_offset,
                        item.interval_byte,
                    )
                })
                .collect(),
            packets: Vec::new(),
            mtu_budget: 4,
            ratio: AVATAR_BUNDLE_INITIAL_RATIO,
        };
        assert!(encoded.matches(&items, 4));
        assert!(!encoded.matches(&items, 5));
        let mut changed_interval = items.clone();
        changed_interval[3].interval_byte ^= 1;
        assert!(!encoded.matches(&changed_interval, 4));
        let mut reordered = items.clone();
        reordered.swap(3, 4);
        assert!(!encoded.matches(&reordered, 4));
        let other_backing = Bytes::copy_from_slice(items[0].payload);
        let mut changed_identity = items.clone();
        changed_identity[0].payload = &other_backing;
        assert!(!encoded.matches(&changed_identity, 4));

        let config = receiver_build_test_config();
        let profiler = BsrProfiler::new(false);
        let cache = AvatarBundleCache::default();
        let slot = OnceLock::new();
        let mut ratio = AVATAR_BUNDLE_INITIAL_RATIO;
        let mut first = Vec::new();
        cache.emit_window(&mut first, &items, &slot, &mut ratio, &profiler, &config, 4);
        assert!(first
            .iter()
            .all(|send| send.channel() != channels::COMPRESSED_AVATAR_BUNDLE));
        assert_eq!(first.len(), SENDER_WINDOW);

        let first_packets = first
            .iter()
            .map(|send| {
                (
                    send.channel(),
                    send.payload().to_vec(),
                    send.interval_patch(),
                )
            })
            .collect::<Vec<_>>();
        let mut replay = Vec::new();
        let mut replay_ratio = AVATAR_BUNDLE_INITIAL_RATIO;
        cache.emit_window(
            &mut replay,
            &items,
            &slot,
            &mut replay_ratio,
            &profiler,
            &config,
            4,
        );
        let replay_packets = replay
            .iter()
            .map(|send| {
                (
                    send.channel(),
                    send.payload().to_vec(),
                    send.interval_patch(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(replay_packets, first_packets);
        assert_eq!(replay_ratio, ratio);
        assert!(cache.reserved_bytes.load(Ordering::Relaxed) <= cache.byte_limit);
        assert_eq!(cache.reserved_entries.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn failed_bundle_encoding_is_not_cached() {
        let cell = BundleCacheCell::default();
        let mut attempts = 0;
        assert!(cell
            .get_or_encode(|| {
                attempts += 1;
                anyhow::bail!("transient encode failure")
            })
            .is_err());
        let (encoded, _) = cell
            .get_or_encode(|| {
                attempts += 1;
                Ok(EncodedAvatarBundle {
                    bytes: vec![1, 2, 3],
                    raw_len: 5,
                    compressed_len: 0,
                })
            })
            .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(encoded.bytes.as_ref(), &[1, 2, 3]);
    }

    #[test]
    fn confirmed_mtu_expands_bundle_without_changing_encoded_bytes() {
        let mut random = 0x9876_5432u32;
        let payload = (0..1200)
            .map(|_| {
                random ^= random << 13;
                random ^= random >> 17;
                random ^= random << 5;
                random as u8
            })
            .collect::<Vec<_>>();
        let payload = Bytes::from(payload);
        let bundle = vec![BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload: &payload,
            interval_offset: 2,
            interval_byte: 17,
        }];
        let cache = AvatarBundleCache::default();
        let config = receiver_build_test_config();
        let profiler = BsrProfiler::new(false);
        let mut direct = Vec::new();
        let mut slices = Vec::new();
        assert!(matches!(
            try_emit_bundle_range(
                &mut direct,
                &bundle,
                0..1,
                &profiler,
                &config,
                &cache,
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                &mut slices,
            )
            .unwrap(),
            BundleEmit::Overshot { .. }
        ));
        assert!(direct.is_empty());
        assert!(matches!(
            try_emit_bundle_range(
                &mut direct,
                &bundle,
                0..1,
                &profiler,
                &config,
                &cache,
                1392 - AVATAR_BUNDLE_MTU_HEADROOM_BYTES,
                &mut slices,
            )
            .unwrap(),
            BundleEmit::Emitted { .. }
        ));
        let expected = try_encode_avatar_bundle_slices_with_compression(
            &[AvatarBundleSlice {
                original_channel: bundle[0].original_channel,
                payload: bundle[0].payload,
                interval_patch: Some((2, 17)),
            }],
            AvatarBundleCompression::Lz4,
        )
        .unwrap();
        assert_eq!(direct[0].payload(), expected.bytes);
        assert!(direct[0].payload().len() <= 1392 - AVATAR_BUNDLE_MTU_HEADROOM_BYTES);
    }

    #[test]
    fn bundle_cache_budget_falls_back_and_preserves_overshoot() {
        let mut random = 0x1234_5678u32;
        let payload = (0..2048)
            .map(|_| {
                random ^= random << 13;
                random ^= random >> 17;
                random ^= random << 5;
                random as u8
            })
            .collect::<Vec<_>>();
        let payload = Bytes::from(payload);
        let mut bundle = vec![BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload: &payload,
            interval_offset: 2,
            interval_byte: 20,
        }];
        let charge =
            BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4).admission_charge();
        let cache = AvatarBundleCache {
            entry_limit: 2,
            byte_limit: charge,
            ..AvatarBundleCache::default()
        };
        let config = receiver_build_test_config();
        let profiler = BsrProfiler::new(false);
        for patch_byte in [20, 21] {
            bundle[0].interval_byte = patch_byte;
            let expected = try_encode_avatar_bundle_slices_with_compression(
                &[AvatarBundleSlice {
                    original_channel: bundle[0].original_channel,
                    payload: bundle[0].payload,
                    interval_patch: Some((bundle[0].interval_offset, patch_byte)),
                }],
                AvatarBundleCompression::Lz4,
            )
            .unwrap();
            assert!(expected.bytes.len() > AVATAR_BUNDLE_WIRE_BUDGET_BYTES);
            let mut direct = Vec::new();
            let mut slices = Vec::new();
            let actual = try_emit_bundle_range(
                &mut direct,
                &bundle,
                0..1,
                &profiler,
                &config,
                &cache,
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                &mut slices,
            )
            .unwrap();
            assert!(matches!(
                actual,
                BundleEmit::Overshot {
                    raw_len,
                    compressed_len
                } if raw_len == expected.raw_len && compressed_len == expected.compressed_len
            ));
            assert!(direct.is_empty());
        }
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.reserved_entries.load(Ordering::Relaxed), 1);
        assert_eq!(cache.reserved_bytes.load(Ordering::Relaxed), charge);
    }

    #[test]
    fn oversized_first_avatar_preserves_bundling_for_following_senders() {
        let mut config = receiver_build_test_config();
        config.bundle_min_messages = 2;
        let big = Bytes::from(vec![19; 4096]);
        let small = Bytes::from(vec![5; 160]);
        let entry = |payload| BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload,
            interval_offset: 2,
            interval_byte: 20,
        };
        let mut items = vec![entry(&big)];
        items.extend((0..12).map(|_| entry(&small)));
        let mut emitted = Vec::new();
        emit_greedy_avatar_bundles(
            &mut emitted,
            &items,
            &mut 0.9,
            &BsrProfiler::new(false),
            &config,
            &AvatarBundleCache::default(),
            1100,
        );
        assert!(matches!(
            emitted.first(),
            Some(OutboundAvatarSend::Borrowed { .. })
        ));
        let following: usize = emitted[1..]
            .iter()
            .map(|packet| match packet {
                OutboundAvatarSend::Owned { payload, .. } => {
                    decode_avatar_bundle(payload).unwrap().len()
                }
                OutboundAvatarSend::Borrowed { .. } => 1,
            })
            .sum();
        assert_eq!(following, 12);
        assert!(emitted.len() < 13);
    }

    #[test]
    fn cohort_frames_match_individual_build_across_baselines_and_quality_changes() {
        fn decode_rows(rows: &[OutboundAvatarBatch<'_>]) -> Vec<(u8, Vec<u8>)> {
            let mut out = Vec::new();
            for packet in rows.iter().flat_map(|row| &row.sends) {
                if packet.channel() == channels::COMPRESSED_AVATAR_BUNDLE {
                    out.extend(
                        decode_avatar_bundle(packet.payload())
                            .unwrap()
                            .into_iter()
                            .map(|item| (item.original_channel, item.payload)),
                    );
                } else {
                    let mut bytes = packet.payload().to_vec();
                    if let Some((offset, value)) = packet.interval_patch() {
                        bytes[offset] = value;
                    }
                    out.push((packet.channel(), bytes));
                }
            }
            out.sort_unstable();
            out
        }
        let mut config = receiver_build_test_config();
        config.enable_delta_compression = true;
        config.high_distance_sq = 9.0;
        config.medium_distance_sq = 25.0;
        config.low_distance_sq = 81.0;
        let reference = AvatarSyncSystem::new(config.clone());
        let cohort = AvatarSyncSystem::new(config.clone());
        let mut peers = receiver_build_test_peers(&[]);
        for system in [&reference, &cohort] {
            register_test_peers(system, &peers);
            system.set_bypass_reduction(6, true);
            system.offloaded_pairs.insert(pack_pair(1, 2), ());
        }
        for step in 1..=3u8 {
            for (id, state) in &mut peers {
                let state = Arc::make_mut(state);
                state.current_is_keyframe = step == 1;
                state.generation = u64::from(step);
                state.qualities = delta_test_qualities(*id, step, 0, true);
                if step == 1 {
                    state.keyframe_qualities = state.qualities.clone();
                } else {
                    state.deltas = reference_build_delta_packets(
                        *id,
                        step,
                        1,
                        &delta_test_payloads(&state.keyframe_qualities),
                        &delta_test_payloads(&state.qualities),
                        &state.qualities,
                    );
                }
            }
            let reference_cache = AvatarBundleCache::default();
            let cohort_cache = AvatarBundleCache {
                cohort: true,
                ..Default::default()
            };
            let templates: Vec<_> = (0..peers.len())
                .map(|_| SenderTemplates::default())
                .collect();
            let position = if step == 3 {
                [20.0, 0.0, 0.0]
            } else {
                [0.0; 3]
            };
            let expected = reference
                .build_sends_for_receiver_with_incarnation(
                    1,
                    1,
                    position,
                    1024,
                    &peers,
                    None,
                    None,
                    None,
                    &config,
                    u64::from(step) * 1000,
                    2,
                    4,
                    false,
                    false,
                    &reference_cache,
                    &mut ReceiverBuildScratch::default(),
                    None,
                    None,
                )
                .into_iter()
                .collect::<Vec<_>>();
            let mut actual = cohort
                .build_sends_for_receiver_with_incarnation(
                    1,
                    1,
                    position,
                    1024,
                    &peers,
                    None,
                    None,
                    None,
                    &config,
                    u64::from(step) * 1000,
                    2,
                    4,
                    false,
                    false,
                    &cohort_cache,
                    &mut ReceiverBuildScratch::default(),
                    None,
                    Some(&templates),
                )
                .into_iter()
                .collect::<Vec<_>>();
            let mut common = Vec::new();
            let mut packets = Vec::new();
            packetize_cohort(
                &mut actual,
                &(0..peers.len()).collect::<Vec<_>>(),
                &cohort.profiler,
                &config,
                &cohort_cache,
                &templates,
                &mut common,
                &mut packets,
            );
            for row in &mut actual {
                assert!(cohort.finish_cohort_plan(row.receiver, &row.plan.take().unwrap(), &peers));
            }
            let expected = decode_rows(&expected);
            assert!(!expected.is_empty());
            if step == 2 {
                assert!(expected.iter().any(|(c, _)| *c == channels::DELTA_AVATAR));
            }
            assert_eq!(decode_rows(&actual), expected);
            let state = |system: &AvatarSyncSystem| {
                let reference = system.tracking.get(&1).unwrap();
                let row = reference.lock();
                peers
                    .iter()
                    .map(|(id, _)| {
                        row.senders.get(id).map(|t| {
                            (
                                t.last_seen_generation,
                                t.last_sent_ms,
                                t.cached_interval_byte,
                                t.cached_interval_ms,
                                t.cached_quality_index,
                                t.baseline_keyframe_generation,
                                t.baseline_quality,
                            )
                        })
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(state(&reference), state(&cohort));
        }
    }

    #[test]
    fn equal_cohort_choices_resolve_to_the_same_packet_and_patch() {
        let peers = receiver_build_test_peers_from_ids([1, 300], &[]);
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        for (_, sender) in &peers {
            let templates = SenderTemplates::default();
            for quality in [BitQuality::VeryLow, BitQuality::Medium, BitQuality::High] {
                let current = templates.select(sender, quality, 0, &pool, &profiler, |_| false);
                let key = templates.select(sender, quality, 1, &pool, &profiler, |_| false);
                // This fixture's keyframe and current frame share the same allocation.
                assert_eq!(current.template, key.template);
                assert_eq!(current.baseline_after, None);
                assert_eq!(key.baseline_after, Some(sender.keyframe_generation));
                let output = templates.resolve(PacketToken::new(key.template.unwrap(), 73));
                let packet = sender.qualities[quality as usize].as_ref().unwrap();
                let actual = PacketTemplate::full(packet, sender.small_id);
                assert_eq!(output.original_channel, actual.channel);
                assert_eq!(output.payload.as_ptr(), actual.bytes.as_ptr());
                assert_eq!(output.payload.len(), actual.bytes.len());
                assert_eq!(output.interval_offset, actual.offset);
                assert_eq!(output.interval_byte, 73);
            }
        }
    }

    #[test]
    fn cohort_token_distinguishes_every_template_and_interval() {
        let mut seen = std::collections::HashSet::new();
        for template in 0..12 {
            for interval in 0..=u8::MAX {
                let token = PacketToken::new(template, interval);
                assert!(token.present());
                assert_eq!(token.template(), usize::from(template));
                assert_eq!(token.interval(), interval);
                assert!(seen.insert(token.0));
            }
        }
        assert!(!PacketToken::default().present());
    }

    #[test]
    fn receiver_cohort_preserves_selected_payloads_and_patches() {
        let payloads: Vec<_> = (0..40)
            .map(|id| {
                let mut bytes = vec![42; 80];
                bytes[0] = id;
                Bytes::from(bytes)
            })
            .collect();
        let config = receiver_build_test_config();
        let cache = AvatarBundleCache {
            cohort: true,
            ..Default::default()
        };
        let profiler = BsrProfiler::new(false);
        let templates: Vec<_> = payloads
            .iter()
            .map(|bytes| {
                let table = SenderTemplates::default();
                for (i, channel) in [channels::PLAYER_AVATAR_HIGH, channels::PLAYER_AVATAR_MEDIUM]
                    .into_iter()
                    .enumerate()
                {
                    table.packets[i].get_or_init(|| PacketTemplate {
                        channel,
                        bytes,
                        offset: 1,
                    });
                }
                table
            })
            .collect();
        let mut rows: Vec<_> = (0..9)
            .map(|r: usize| {
                let entries = (0..payloads.len())
                    .map(|i| {
                        if (i + r).is_multiple_of(5) {
                            PacketToken::default()
                        } else {
                            PacketToken::new(
                                u8::from(i >= 32 && r >= 3),
                                if i % 3 == 0 { r as u8 } else { 0 },
                            )
                        }
                    })
                    .collect();
                OutboundAvatarBatch {
                    receiver: r as PeerId,
                    sends: vec![],
                    diagnostic_items: vec![],
                    logical_sends: 0,
                    plan: Some(CohortPlan {
                        entries,
                        ratio: 0.6,
                        wire_budget: if r == 0 { 18 } else { 1024 },
                        membership_generation: 0,
                        incarnation: 0,
                        row: Default::default(),
                    }),
                }
            })
            .collect();
        let mut common = Vec::new();
        let mut packets = Vec::new();
        packetize_cohort(
            &mut rows,
            &(0..payloads.len()).collect::<Vec<_>>(),
            &profiler,
            &config,
            &cache,
            &templates,
            &mut common,
            &mut packets,
        );
        for row in rows {
            let plan = row.plan.unwrap();
            let mut expected = Vec::new();
            let r = usize::from(row.receiver);
            for (i, payload) in payloads.iter().enumerate() {
                if (i + r).is_multiple_of(5) {
                    continue;
                }
                let mut bytes = payload.to_vec();
                bytes[1] = if i % 3 == 0 { r as u8 } else { 0 };
                expected.push((
                    if i < 32 || r < 3 {
                        channels::PLAYER_AVATAR_HIGH
                    } else {
                        channels::PLAYER_AVATAR_MEDIUM
                    },
                    bytes,
                ));
            }
            let mut actual = Vec::new();
            for send in row.sends {
                if send.channel() == channels::COMPRESSED_AVATAR_BUNDLE {
                    assert!(send.payload().len() <= plan.wire_budget);
                    for item in decode_avatar_bundle(send.payload()).unwrap() {
                        actual.push((item.original_channel, item.payload));
                    }
                } else {
                    let mut bytes = send.payload().to_vec();
                    if let Some((offset, patch)) = send.interval_patch() {
                        bytes[offset] = patch;
                    }
                    actual.push((send.channel(), bytes));
                }
            }
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn frame_selection_compares_encoded_bundle_contents() {
        let mut seed = 314159_u32;
        let random: Vec<_> = (0..4096)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                seed as u8
            })
            .collect();
        let repeated = vec![42; 4096];
        fn items(channel: u8, data: &[u8]) -> Vec<AvatarBundleSlice<'_>> {
            data.chunks(256)
                .map(|payload| AvatarBundleSlice {
                    original_channel: channel,
                    payload,
                    interval_patch: None,
                })
                .collect()
        }
        let mut config = receiver_build_test_config();
        config.enable_bundle_zstd = true;
        let full_small = items(channels::PLAYER_AVATAR_HIGH, &repeated);
        let full_large = items(channels::PLAYER_AVATAR_HIGH, &random);
        let delta_small = items(channels::DELTA_AVATAR, &repeated);
        let delta_large = items(channels::DELTA_AVATAR, &random);
        for zstd_delta in [true, false] {
            config.bundle_zstd_delta_bundles = zstd_delta;
            assert!(prefer_encoded_full_bundle(
                &full_small,
                &delta_large,
                super::bundle_codec::avatar_bundle_codec(&config, false),
                super::bundle_codec::avatar_bundle_codec(&config, true),
            ));
            assert!(!prefer_encoded_full_bundle(
                &full_large,
                &delta_small,
                super::bundle_codec::avatar_bundle_codec(&config, false),
                super::bundle_codec::avatar_bundle_codec(&config, true),
            ));
        }
    }

    pub(super) fn receiver_build_test_config() -> AvatarSyncConfig {
        AvatarSyncConfig {
            max_degree_of_parallelism: 0,
            send_phase_budget_percent: 0,
            default_interval_ms: 1,
            base_multiplier: 1.0,
            increase_rate: 0.005,
            high_distance_sq: 1.0e6,
            medium_distance_sq: 1.0e7,
            low_distance_sq: 1.0e8,
            enable_bundle_compression: true,
            enable_bundle_zstd: false,
            bundle_zstd_delta_bundles: false,
            bundle_zstd_level: -2,
            enable_delta_compression: false,
            delta_keyframe_interval_ms: 500,
            delta_keyframe_max_interval_ms: 2000,
            strip_additional_data_at_low_quality: true,
            bundle_min_messages: 4,
            bundle_min_bytes: 128,
            min_receiver_slices: 1,
            max_receiver_slices: MAX_SLICE_COUNT,
            tick_budget_ms: DEFAULT_AVATAR_TICK_BUDGET_MS,
            receiver_cycle_budget_ms: DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
            spatial_cull_enabled: false,
            enable_compute_offload: false,
            compute_device: String::new(),
            compute_distance_update_interval_ticks: 32,
            enable_bsr_profiling: true,
            collect_extended_metrics: true,
        }
    }

    fn register_test_peers(system: &AvatarSyncSystem, peers: &[(PeerId, Arc<PlayerAvatarState>)]) {
        let mut live = system.live_players.write();
        system.membership_generation.fetch_add(1, Ordering::Relaxed);
        for (id, state) in peers {
            live.insert(*id, state.incarnation);
            system
                .generation
                .fetch_max(state.incarnation + 1, Ordering::Relaxed);
        }
    }

    fn membership_test_batch(
        system: &AvatarSyncSystem,
        peers: &[(PeerId, Arc<PlayerAvatarState>)],
        live_snapshot: Option<&LiveSenderSnapshot<'_>>,
    ) -> Option<AvatarBatchSnapshot> {
        let batch = system.build_sends_for_receiver(
            1,
            [0.0; 3],
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            peers,
            None,
            None,
            &receiver_build_test_config(),
            1_000,
            1,
            AVATAR_TICK_INTERVAL_MS,
            true,
            true,
            &AvatarBundleCache::default(),
            &mut ReceiverBuildScratch::default(),
            live_snapshot,
        );
        snapshot_avatar_batch(batch.as_ref())
    }

    #[test]
    fn shared_membership_snapshot_refreshes_after_departure_and_id_reuse() {
        for reuse in [false, true] {
            let config = receiver_build_test_config();
            let checked = AvatarSyncSystem::new(config.clone());
            let shared = AvatarSyncSystem::new(config);
            let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
            register_test_peers(&checked, &peers);
            register_test_peers(&shared, &peers);
            let snapshot = shared.live_sender_snapshot(&peers);
            for system in [&checked, &shared] {
                system.remove_player(2);
                if reuse {
                    system.register_player(2);
                }
            }
            let actual = membership_test_batch(&shared, &peers, Some(&snapshot));
            assert_eq!(actual, membership_test_batch(&checked, &peers, None));
            let batch = actual.unwrap();
            assert_eq!(batch.1.len(), 1);
            assert_eq!(batch.1[0].1[0], 3); // No frame from departed incarnation 2.

            shared.remove_player(1);
            shared.register_player(1);
            assert!(membership_test_batch(&shared, &peers, Some(&snapshot)).is_none());
            assert!(!shared.tracking.contains_key(&1));
        }
    }

    #[test]
    fn shared_membership_snapshot_cannot_apply_to_a_different_roster_order() {
        let config = receiver_build_test_config();
        let checked = AvatarSyncSystem::new(config.clone());
        let shared = AvatarSyncSystem::new(config);
        let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
        let live_peers = vec![peers[0].clone(), peers[2].clone()];
        register_test_peers(&checked, &live_peers);
        register_test_peers(&shared, &live_peers);
        let snapshot = shared.live_sender_snapshot(&peers);
        let reordered = vec![peers[2].clone(), peers[0].clone(), peers[1].clone()];
        let actual = membership_test_batch(&shared, &reordered, Some(&snapshot));
        assert_eq!(actual, membership_test_batch(&checked, &reordered, None));
        let batch = actual.unwrap();
        assert_eq!(batch.1.len(), 1);
        assert_eq!(batch.1[0].1[0], 3); // The old mask's true bit must not admit peer 2.
    }

    #[test]
    fn stale_first_pose_cannot_block_a_valid_sequence_after_wrap() {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        system.register_player(1);
        let send = |sequence| {
            let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
            payload[0] = sequence;
            system
                .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
        };
        send(0);
        system.process_pending_updates(&config);
        send(240);
        send(120);
        assert_eq!(system.process_pending_updates(&config), 1);
        assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 120);
        send(240);
        send(0);
        assert_eq!(system.process_pending_updates(&config), 2);
        assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 0);
    }

    #[test]
    fn pending_pose_keeps_newest_sequence_across_reordering_duplicates_and_wrap() {
        let mut config = receiver_build_test_config();
        config.collect_extended_metrics = false;
        let system = AvatarSyncSystem::new(config.clone());
        system.register_player(1);
        let queue = |seq| {
            let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
            payload[0] = seq;
            system
                .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
        };
        queue(254);
        system.process_pending_updates(&config);
        for seq in [255, 0, 0, 255, 128] {
            queue(seq);
        }
        system.process_pending_updates(&config);
        assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 0);
        for seq in 1..=MAX_PENDING_POSES as u8 + 1 {
            queue(seq);
        }
        assert_eq!(system.process_pending_updates(&config), MAX_PENDING_POSES);
        assert_eq!(system.stats().pending_buffered, 0);
        assert_eq!(system.stats().pending_replacements, 0);
        config.collect_extended_metrics = true;
        system.update_config(config.clone());
        for seq in [12, 11, 12] {
            queue(seq);
        }
        system.process_pending_updates(&config);
        assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 12);
        assert_eq!(system.stats().pending_replacements, 0);
    }

    #[test]
    fn pending_bursts_are_processed_in_order_and_bounded_per_sender() {
        let mut config = receiver_build_test_config();
        config.collect_extended_metrics = true;
        let system = AvatarSyncSystem::new(config.clone());
        let send = |id, sequence| {
            let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
            payload[0] = sequence;
            system
                .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
        };
        system.register_player(1);
        system.register_player(2);
        send(1, 1);
        send(2, 1);
        assert_eq!(system.stats().pending_replacements, 0);
        send(1, 2);
        assert_eq!(system.stats().pending_updates, 3);
        assert_eq!(system.process_pending_updates(&config), 3);
        assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 2);
        assert_eq!(system.states.get(&1).unwrap().outbound_sequence, 1);
        assert_eq!(system.stats().pending_buffered, 1);
        assert_eq!(system.stats().pending_replacements, 0);
        for seq in 3..=3 + MAX_PENDING_POSES as u8 {
            send(1, seq);
        }
        assert_eq!(system.stats().pending_updates, MAX_PENDING_POSES);
        assert_eq!(system.stats().pending_replacements, 1);
        assert_eq!(system.process_pending_updates(&config), MAX_PENDING_POSES);
        assert_eq!(
            system.states.get(&1).unwrap().last_inbound_sequence,
            3 + MAX_PENDING_POSES as u8
        );
    }

    #[test]
    fn drained_update_cannot_recreate_disconnected_or_reused_peer() {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let peer = 7;
        system.register_player(peer);
        let payload = vec![0; 1 + BitQuality::High.payload_len()];
        system
            .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
        let (_, pending) = system.pending.remove(&peer).unwrap();
        let old_incarnation = pending.latest.incarnation;
        let update = process_pending_update(peer, pending.latest);
        system.remove_player(peer);
        system.register_player(peer);
        assert_ne!(system.live_players.read()[&peer], old_incarnation);
        system.commit_processed_update(update, &config);
        assert!(!system.states.contains_key(&peer));
        system
            .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
        system.process_pending_updates(&config);
        assert_eq!(
            system.states.get(&peer).unwrap().incarnation,
            system.live_players.read()[&peer]
        );
        system.remove_player(peer);
        system
            .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
        assert!(system.pending.is_empty());
    }

    #[test]
    fn stale_receiver_and_sender_snapshots_cannot_recreate_tracking() {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
        register_test_peers(&system, &peers);
        let build = |receiver| {
            let mut scratch = ReceiverBuildScratch::default();
            let cache = AvatarBundleCache::default();
            system
                .build_sends_for_receiver(
                    receiver,
                    [0.0; 3],
                    AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                    &peers,
                    None,
                    None,
                    &config,
                    1000,
                    1,
                    AVATAR_TICK_INTERVAL_MS,
                    true,
                    true,
                    &cache,
                    &mut scratch,
                    None,
                )
                .is_some()
        };
        assert!(build(1));
        system.remove_player(2);
        system.register_player(2);
        assert!(!build(2));
        let _ = build(1);
        assert!(!system.tracking.contains_key(&2));
        assert!(system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&2)
            .is_none());
        assert!(system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&3)
            .is_some());
    }

    fn assert_disconnect_during_blocked_encoding(departing_id: PeerId) {
        use std::sync::mpsc;
        use std::time::Duration;

        let mut config = receiver_build_test_config();
        config.high_distance_sq = 1.0;
        let system = AvatarSyncSystem::new(config.clone());
        let payload = vec![0; 1 + BitQuality::High.payload_len()];
        for id in [1, 2, 3] {
            system.register_player(id);
            system
                .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
        }
        system.process_pending_updates(&config);
        let mut peers = system
            .states
            .iter()
            .map(|entry| (*entry.key(), Arc::clone(entry.value())))
            .collect::<Vec<_>>();
        Arc::make_mut(&mut peers.iter_mut().find(|(id, _)| *id == 2).unwrap().1).position =
            [100.0, 0.0, 0.0];
        let frame = Arc::clone(
            peers
                .iter()
                .find(|(id, _)| *id == 2)
                .unwrap()
                .1
                .lazy_current
                .as_ref()
                .unwrap(),
        );
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        // Hold an actual lazy quality initialization while the receiver waits on it.
        let encoding_frame = Arc::clone(&frame);
        let encoder_frame = Arc::clone(&frame);
        let encoder = std::thread::spawn(move || {
            encoding_frame.qualities[BitQuality::Medium as usize].get_or_init(|| {
                ready_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(Some(pre_serialize(
                    encoder_frame.peer_id,
                    encoder_frame.outbound_sequence,
                    BitQuality::Medium,
                    &vec![0; BitQuality::Medium.payload_len()],
                    &[],
                )))
            });
        });
        ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let builder_system = system.clone();
        let builder = std::thread::spawn(move || {
            let live_sender_snapshot = builder_system.live_sender_snapshot(&peers);
            let sent = builder_system
                .build_sends_for_receiver(
                    1,
                    [0.0; 3],
                    AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                    &peers,
                    None,
                    None,
                    &config,
                    1000,
                    1,
                    AVATAR_TICK_INTERVAL_MS,
                    true,
                    true,
                    &AvatarBundleCache::default(),
                    &mut ReceiverBuildScratch::default(),
                    Some(&live_sender_snapshot),
                )
                .is_some();
            (sent, peers, config)
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while frame.request_counts[BitQuality::Medium as usize].load(Ordering::Relaxed) == 0
            && Instant::now() < deadline
        {
            std::thread::yield_now();
        }
        let building =
            frame.request_counts[BitQuality::Medium as usize].load(Ordering::Relaxed) > 0;
        let disconnect_system = system.clone();
        let disconnect = std::thread::spawn(move || disconnect_system.remove_player(departing_id));
        let deadline = Instant::now() + Duration::from_secs(2);
        let admission_closed = loop {
            if system
                .live_players
                .try_read()
                .is_some_and(|live| !live.contains_key(&departing_id))
            {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::yield_now();
        };
        let (done_tx, done_rx) = mpsc::channel();
        let registration_system = system.clone();
        let registration = std::thread::spawn(move || {
            registration_system.register_player(departing_id);
            done_tx.send(()).unwrap();
        });
        let progressed_while_encoding = done_rx.recv_timeout(Duration::from_secs(2)).is_ok();
        // Always unblock the encoder before asserting, including on regression.
        release_tx.send(()).unwrap();
        encoder.join().unwrap();
        let (sent, peers, config) = builder.join().unwrap();
        disconnect.join().unwrap();
        registration.join().unwrap();
        assert!(building, "receiver did not reach lazy encoding");
        assert!(admission_closed, "encoding blocked closure of admission");
        assert!(
            progressed_while_encoding,
            "encoding blocked disconnect/new admission"
        );
        assert!(!sent, "departed/reused snapshot escaped after encoding");
        assert!(system.is_player_registered(departing_id));
        if departing_id == 1 {
            assert!(!system.tracking.contains_key(&1));
            assert!(!system.bundle_ratios.contains_key(&1));
        } else {
            assert!(system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&departing_id)
                .is_none());
            // Sender 3 has not changed. It must be retried after cancelling the
            // raced batch instead of being suppressed by an unsent baseline.
            assert!(system
                .build_sends_for_receiver(
                    1,
                    [0.0; 3],
                    AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                    &peers,
                    None,
                    None,
                    &config,
                    1001,
                    1,
                    AVATAR_TICK_INTERVAL_MS,
                    true,
                    true,
                    &AvatarBundleCache::default(),
                    &mut ReceiverBuildScratch::default(),
                    None,
                )
                .is_some());
        }
    }

    #[test]
    fn blocked_avatar_encoding_does_not_block_disconnect_or_registration() {
        assert_disconnect_during_blocked_encoding(1);
    }

    #[test]
    fn sender_reuse_during_encoding_cancels_and_retries_live_frames() {
        assert_disconnect_during_blocked_encoding(2);
    }

    #[test]
    fn reused_sender_without_requested_quality_clears_dense_generation() {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let mut peers = receiver_build_test_peers_from_ids([1, 2], &[(2, 41)]);
        register_test_peers(&system, &peers);
        assert!(membership_test_batch(&system, &peers, None).is_some());
        let row = Arc::clone(system.tracking.get(&1).unwrap().value());
        assert!(row.lock().senders.fast_seen_up_to(2, 41));

        // A replacement can be admitted while old teardown waits for this row.
        // It only has a low-quality pose, so no send will repair the mirror.
        let replacement = Arc::make_mut(&mut peers[1].1);
        replacement.incarnation += 1;
        replacement.generation += 1;
        replacement.lazy_current = Some(
            LazyQualityFrame::new(
                &system.profiler,
                2,
                0,
                BitQuality::Low,
                &vec![0; BitQuality::Low.payload_len()],
                &[],
                true,
            )
            .unwrap(),
        );
        register_test_peers(&system, &peers);
        assert!(membership_test_batch(&system, &peers, None).is_none());
        let row = row.lock();
        let sender = row.senders.get(&2).unwrap();
        assert_eq!(sender.incarnation, peers[1].1.incarnation);
        assert_eq!(sender.last_seen_generation, 0);
        assert!(!row.senders.fast_seen_up_to(2, 41));
    }

    #[test]
    fn delayed_sender_teardown_preserves_reused_incarnation_tracking() {
        use std::time::Duration;
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
        register_test_peers(&system, &peers);
        let _ = system.build_sends_for_receiver(
            1,
            [0.0; 3],
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &peers,
            None,
            None,
            &config,
            1000,
            1,
            AVATAR_TICK_INTERVAL_MS,
            true,
            true,
            &AvatarBundleCache::default(),
            &mut ReceiverBuildScratch::default(),
            None,
        );
        let row = Arc::clone(system.tracking.get(&1).unwrap().value());
        let mut held = row.lock();
        let disconnect_system = system.clone();
        let disconnect = std::thread::spawn(move || disconnect_system.remove_player(2));
        let deadline = Instant::now() + Duration::from_secs(2);
        let closed = loop {
            if system
                .live_players
                .try_read()
                .is_some_and(|live| !live.contains_key(&2))
            {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::yield_now();
        };
        if closed {
            system.register_player(2);
            held.senders
                .get_or_insert_with(2, 2, || unreachable!())
                .reset_incarnation(
                    system.live_players.read()[&2],
                    ReductionDecision {
                        quality: 3,
                        interval_byte: 0,
                        interval_ms: 1,
                    },
                );
        }
        drop(held);
        disconnect.join().unwrap();
        assert!(
            closed,
            "teardown held admission while waiting for a receiver"
        );
        assert_eq!(
            row.lock().senders.get(&2).unwrap().incarnation,
            system.live_players.read()[&2]
        );
    }

    #[test]
    fn idle_reclaim_preserves_live_frames_pending_updates_and_receiver_baselines() {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let payload = vec![0; 1 + BitQuality::High.payload_len()];
        for id in [1, 2, 3] {
            system.register_player(id);
            system
                .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
        }
        system.process_pending_updates(&config);
        let peers = system
            .states
            .iter()
            .map(|entry| (*entry.key(), Arc::clone(entry.value())))
            .collect::<Vec<_>>();
        let cache = AvatarBundleCache::default();
        let mut scratch = ReceiverBuildScratch::default();
        let _ = system.build_sends_for_receiver(
            1,
            [0.0; 3],
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &peers,
            None,
            None,
            &config,
            1000,
            1,
            AVATAR_TICK_INTERVAL_MS,
            true,
            true,
            &cache,
            &mut scratch,
            None,
        );
        system.remove_player(2);
        let frame = Arc::clone(system.states.get(&3).unwrap().value());
        let baseline = system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&3)
            .unwrap()
            .clone();
        let mut newer = payload.clone();
        newer[0] = 1;
        system
            .upsert_from_channel_payload(3, channels::PLAYER_AVATAR_HIGH, &newer)
            .unwrap();
        system.reclaim_idle_capacity();
        assert_eq!(system.states.len(), 2);
        assert!(Arc::ptr_eq(&frame, system.states.get(&3).unwrap().value()));
        let row_handle = Arc::clone(system.tracking.get(&1).unwrap().value());
        let row = row_handle.lock();
        assert_eq!(
            row.senders.get(&3).unwrap().last_seen_generation,
            baseline.last_seen_generation
        );
        assert_eq!(
            row.senders.get(&3).unwrap().baseline_keyframe_generation,
            baseline.baseline_keyframe_generation
        );
        drop(row);
        assert!(system
            .payload_pool
            .shards
            .iter()
            .all(|shard| shard.lock().is_empty()));
        assert!(system.pending.contains_key(&3));
        system.process_pending_updates(&config);
        assert_eq!(system.states.get(&3).unwrap().last_inbound_sequence, 1);
    }

    fn generation_map(states: &[(PeerId, u64)]) -> PeerIdMap<(usize, u64)> {
        let mut map = PeerIdMap::with_capacity_and_hasher(states.len(), Default::default());
        for (index, (peer_id, incarnation)) in states.iter().enumerate() {
            map.insert(*peer_id, (index, *incarnation));
        }
        map
    }

    #[test]
    fn distance_cache_refresh_is_due_per_receiver() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 20;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        config.enable_bundle_compression = false;
        let system = AvatarSyncSystem::new(config.clone());
        let mut peers = receiver_build_test_peers(&[]);
        register_test_peers(&system, &peers);
        peers.retain(|(id, _)| *id <= 3);
        for (_, state) in &mut peers {
            Arc::make_mut(state).position = [0.0; 3];
        }
        Arc::make_mut(&mut peers[2].1).position[0] = 5.0;
        let build = |receiver, peers: &[(PeerId, Arc<PlayerAvatarState>)], now_ms| {
            let mut scratch = ReceiverBuildScratch::default();
            let cache = AvatarBundleCache::default();
            system.build_sends_for_receiver(
                receiver,
                [0.0; 3],
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                peers,
                None,
                None,
                &config,
                now_ms,
                1,
                AVATAR_TICK_INTERVAL_MS,
                true,
                true,
                &cache,
                &mut scratch,
                None,
            );
        };
        let assert_cached = |receiver, distance: f32, quality| {
            let row = Arc::clone(system.tracking.get(&receiver).unwrap().value());
            let tracking = row.lock();
            let pair = tracking.senders.get(&3).unwrap();
            assert_eq!(pair.cached_quality_index, quality as u8);
            let (byte, millis) = calculate_interval_from_distance_sq(distance * distance, &config);
            assert_eq!(pair.cached_interval_byte, byte);
            assert_eq!(pair.cached_interval_ms, millis);
        };
        build(1, &peers, 0);
        build(2, &peers, 0);
        for (step, distance, previous_distance, previous, expected) in [
            (1, 15.0, 5.0, BitQuality::High, BitQuality::Medium),
            (2, 30.0, 15.0, BitQuality::Medium, BitQuality::Low),
            (3, 45.0, 30.0, BitQuality::Low, BitQuality::VeryLow),
            (4, 5.0, 45.0, BitQuality::VeryLow, BitQuality::High),
        ] {
            let sender = Arc::make_mut(&mut peers[2].1);
            sender.position[0] = distance;
            sender.generation += 1;
            let due_ms = step * DISTANCE_UPDATE_INTERVAL_MS;
            build(1, &peers, due_ms - 1);
            assert_cached(1, previous_distance, previous);
            build(1, &peers, due_ms);
            assert_cached(1, distance, expected);
        }
        // Another receiver's refreshes must not consume this receiver's due time.
        assert_cached(2, 5.0, BitQuality::High);
        Arc::make_mut(&mut peers[2].1).position[0] = 15.0;
        build(2, &peers, 2_001);
        assert_cached(2, 15.0, BitQuality::Medium);
        system.remove_player(2);
        assert!(!system.tracking.contains_key(&2));
        Arc::make_mut(&mut peers[2].1).position[0] = 45.0;
        register_test_peers(&system, &peers);
        build(2, &peers, 2_002);
        assert_cached(2, 45.0, BitQuality::VeryLow);
    }

    #[test]
    fn moving_quality_tiers_refresh_for_every_receiver_in_32_slices() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 20;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        config.min_receiver_slices = 32;
        config.max_receiver_slices = 32;
        config.enable_bundle_compression = false;
        let system = AvatarSyncSystem::new(config.clone());
        let sender_id = 63;
        let mut peers = receiver_build_test_peers_from_ids(0..=sender_id, &[]);
        register_test_peers(&system, &peers);
        for (_, state) in &mut peers {
            Arc::make_mut(state).position = [0.0; 3];
        }
        let mut now_ms = 0;
        for (distance, quality) in [
            (5.0, BitQuality::High),
            (15.0, BitQuality::Medium),
            (30.0, BitQuality::Low),
            (45.0, BitQuality::VeryLow),
            (5.0, BitQuality::High),
        ] {
            for (id, state) in &mut peers {
                let state = Arc::make_mut(state);
                state.generation += 1;
                if *id == sender_id {
                    state.position[0] = distance;
                }
            }
            let mut visited = vec![false; peers.len()];
            for _ in 0..32 {
                let plan = system.advance_slice_state(&peers, &config);
                assert_eq!(plan.receiver_cycle, 32);
                assert_eq!(plan.receivers.len(), 2);
                let cache = AvatarBundleCache::default();
                let mut scratch = ReceiverBuildScratch::default();
                for (receiver_id, receiver) in &plan.receivers {
                    assert!(!visited[*receiver_id as usize]);
                    visited[*receiver_id as usize] = true;
                    let batch = system
                        .build_sends_for_receiver(
                            *receiver_id,
                            receiver.position,
                            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                            &peers,
                            None,
                            None,
                            &config,
                            now_ms,
                            plan.receiver_cycle,
                            plan.effective_tick_interval_ms,
                            true,
                            true,
                            &cache,
                            &mut scratch,
                            None,
                        )
                        .unwrap();
                    assert_eq!(batch.sends.len(), peers.len() - 1);
                    if *receiver_id != sender_id {
                        // Direct sends preserve the peer snapshot's order. The moving
                        // sender is last, so verify the transmitted quality and interval.
                        let send = batch.sends.last().unwrap();
                        assert_eq!(
                            channels::quality_from_channel(send.channel()),
                            quality as u8
                        );
                        let row = Arc::clone(system.tracking.get(receiver_id).unwrap().value());
                        let tracking = row.lock();
                        let pair = tracking.senders.get(&sender_id).unwrap();
                        assert_eq!(pair.cached_quality_index, quality as u8);
                        let (byte, millis) =
                            calculate_interval_from_distance_sq(distance * distance, &config);
                        assert_eq!(pair.cached_interval_byte, byte);
                        assert_eq!(pair.cached_interval_ms, millis);
                        let advertised = advertised_interval_byte(
                            byte,
                            millis,
                            plan.receiver_cycle,
                            plan.effective_tick_interval_ms,
                            config.default_interval_ms,
                        );
                        assert_eq!(send.interval_patch().unwrap().1, advertised);
                    }
                }
                now_ms += 31;
            }
            assert!(visited.into_iter().all(|seen| seen));
        }
    }

    #[cfg(feature = "gpu")]
    #[test]
    fn gpu_bucket_epoch_refreshes_tiers_and_cpu_fallback_immediately() {
        use crate::gpu_distance::DistanceBucket;
        let mut config = receiver_build_test_config();
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        config.enable_bundle_compression = false;
        let system = AvatarSyncSystem::new(config.clone());
        let mut peers = receiver_build_test_peers_from_ids([1, 2], &[]);
        register_test_peers(&system, &peers);
        Arc::make_mut(&mut peers[0].1).position = [0.0; 3];
        Arc::make_mut(&mut peers[1].1).position = [15.0, 0.0, 0.0];
        let roster = peers
            .iter()
            .map(|(id, state)| DistancePeer {
                id: *id,
                incarnation: state.incarnation,
                position: [state.position[0], state.position[1], state.position[2], 0.0],
            })
            .collect::<Vec<_>>();
        let mut first_roster = roster.clone();
        first_roster[1].position[0] = 5.0;
        let first = DistanceBucket::for_test(
            1,
            first_roster,
            vec![0.0, 25.0, 25.0, 0.0],
            reduction_policy(&config),
        );
        let second = DistanceBucket::for_test(
            2,
            roster.clone(),
            vec![0.0, 225.0, 225.0, 0.0],
            reduction_policy(&config),
        );
        let build = |bucket: Option<&DistanceBucket>,
                     peers: &[(PeerId, Arc<PlayerAvatarState>)],
                     roster: &[DistancePeer],
                     now_ms| {
            let indices = bucket
                .map(|bucket| bucket.sender_indices(roster))
                .unwrap_or_default();
            let row = bucket.and_then(|bucket| bucket.row(&roster[0], &indices));
            let mut scratch = ReceiverBuildScratch::default();
            system.build_sends_for_receiver(
                1,
                [0.0; 3],
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                peers,
                None,
                row,
                &config,
                now_ms,
                1,
                AVATAR_TICK_INTERVAL_MS,
                true,
                true,
                &AvatarBundleCache::default(),
                &mut scratch,
                None,
            );
        };
        build(Some(&first), &peers, &roster, 0);
        assert_eq!(
            system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&2)
                .unwrap()
                .cached_quality_index,
            BitQuality::High as u8
        );
        build(Some(&second), &peers, &roster, 1);
        assert_eq!(
            system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&2)
                .unwrap()
                .cached_quality_index,
            BitQuality::Medium as u8
        );
        Arc::make_mut(&mut peers[1].1).position[0] = 30.0;
        build(None, &peers, &roster, 2);
        assert_eq!(
            system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&2)
                .unwrap()
                .cached_quality_index,
            BitQuality::Low as u8
        );
        system.remove_player(2);
        Arc::make_mut(&mut peers[1].1).position[0] = 45.0;
        Arc::make_mut(&mut peers[1].1).incarnation += 1;
        let mut reused = roster.clone();
        reused[1].incarnation += 1;
        register_test_peers(&system, &peers);
        build(Some(&second), &peers, &reused, 3);
        assert_eq!(
            system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&2)
                .unwrap()
                .cached_quality_index,
            BitQuality::VeryLow as u8
        );
    }

    #[cfg(feature = "gpu")]
    #[test]
    fn ambiguous_gpu_decisions_are_corrected_before_publication() {
        use crate::{gpu_distance::DistanceBucket, gpu_policy::DECISION_CORRECTION_FLAG};
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 20;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        for position in [[6.0, 8.0, 0.0, 0.0], [30.0, 0.0, 0.0, 0.0]] {
            let captured = vec![
                DistancePeer {
                    id: 1,
                    incarnation: 1,
                    position: [0.0; 4],
                },
                DistancePeer {
                    id: 2,
                    incarnation: 2,
                    position,
                },
            ];
            let wrong_gpu_decision = 255 | DECISION_CORRECTION_FLAG;
            let bucket = DistanceBucket::for_test_packed(
                1,
                captured.clone(),
                vec![0, wrong_gpu_decision, wrong_gpu_decision, 0],
                reduction_policy(&config),
            );
            let mut live = captured;
            live[1].position[0] = 50.0;
            let indices = bucket.sender_indices(&live);
            let decision = bucket.row(&live[0], &indices).unwrap().get(1).unwrap();
            let expected = distance_sq_position([0.0; 3], [position[0], position[1], position[2]]);
            let (interval_byte, interval_ms) =
                calculate_interval_from_distance_sq(expected, &config);
            assert_eq!(
                decision.quality,
                quality_from_distance_sq(expected, &config)
            );
            assert_eq!(decision.interval_byte, interval_byte);
            assert_eq!(decision.interval_ms, interval_ms);
        }
    }

    #[test]
    fn prepared_policy_matches_receiver_cpu_decisions() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 20;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        for (base, multiplier, rate) in [
            (1, 1.0, 0.005),
            (20, 1.0, 0.005),
            (47, 0.25, 0.017),
            ((i32::MAX - 2048) as u64, 1.0, 0.0000001),
        ] {
            config.default_interval_ms = base;
            config.base_multiplier = multiplier;
            config.increase_rate = rate;
            let policy = reduction_policy(&config);
            let intervals = policy.interval_table();
            for distance in [
                0.0_f32,
                100.0,
                400.0,
                1600.0,
                1990.0,
                2000.0,
                2060.0,
                2180.0,
                8540.0,
                1.0e30,
                f32::INFINITY,
            ] {
                for actual in [
                    f32::from_bits(distance.to_bits().saturating_sub(1)),
                    distance,
                    f32::from_bits(distance.to_bits().saturating_add(1)),
                ] {
                    let packed = policy.cpu_decision(actual);
                    let (byte, milliseconds) = calculate_interval_from_distance_sq(actual, &config);
                    assert_eq!(
                        (packed >> 8) as u8,
                        quality_from_distance_sq(actual, &config)
                    );
                    assert_eq!(packed as u8, byte);
                    assert_eq!(intervals[byte as usize], milliseconds);
                }
            }
        }
    }

    #[test]
    fn cpu_policy_changes_refresh_cached_decisions_immediately() {
        let mut config = receiver_build_test_config();
        config.enable_bundle_compression = false;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        let system = AvatarSyncSystem::new(config.clone());
        let mut peers = receiver_build_test_peers_from_ids([1, 2], &[]);
        register_test_peers(&system, &peers);
        Arc::make_mut(&mut peers[0].1).position = [0.0; 3];
        Arc::make_mut(&mut peers[1].1).position = [15.0, 0.0, 0.0];
        for (now_ms, high, quality) in
            [(0, 100.0, BitQuality::Medium), (1, 900.0, BitQuality::High)]
        {
            config.high_distance_sq = high;
            system.update_config(config.clone());
            system.build_sends_for_receiver(
                1,
                [0.0; 3],
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                &peers,
                None,
                None,
                &config,
                now_ms,
                1,
                AVATAR_TICK_INTERVAL_MS,
                true,
                true,
                &AvatarBundleCache::default(),
                &mut ReceiverBuildScratch::default(),
                None,
            );
            assert_eq!(
                system
                    .tracking
                    .get(&1)
                    .unwrap()
                    .lock()
                    .senders
                    .get(&2)
                    .unwrap()
                    .cached_quality_index,
                quality as u8
            );
        }
    }

    /// Isolate distance consumption from transport, scheduling, and GPU waits.
    #[cfg(feature = "gpu")]
    #[test]
    #[ignore = "manual release-mode performance experiment; requires hardware GPU"]
    fn profile_gpu_distance_consumption() {
        use crate::{gpu_distance::DistanceBucket, gpu_distance_backend::GpuDistanceBackend};
        use std::hint::black_box;
        const COUNT: usize = 2000;
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 20;
        config.high_distance_sq = 100.0;
        config.medium_distance_sq = 400.0;
        config.low_distance_sq = 1600.0;
        let mut backend = GpuDistanceBackend::new("").unwrap();
        println!("DISTANCE_PROFILE adapter={}", backend.adapter_name());
        for phase in [0.0_f32, 0.8, 2.0, 4.0] {
            let peers = (0..COUNT)
                .map(|i| {
                    let group = i / 500;
                    let motion = if group == 0 { 0.0 } else { 7.0 * phase.sin() };
                    DistancePeer {
                        id: i as PeerId,
                        incarnation: i as u64 + 1,
                        position: [group as f32 * 15.0 + motion, 0.0, 0.0, 0.0],
                    }
                })
                .collect::<Vec<_>>();
            let positions = peers.iter().map(|p| p.position).collect::<Vec<_>>();
            let policy = reduction_policy(&config);
            let matrix = backend.compute(0, &positions, &policy).unwrap();
            let bucket = DistanceBucket::for_test_packed(1, peers.clone(), matrix, policy);
            let indices = bucket.sender_indices(&peers);
            // All modes share the same captured positions, GPU output, policy,
            // roster mapping, and decision count. Timing excludes computation,
            // transfer, allocation, and one-off correctness comparison.
            let pass = |mode: usize, config: &AvatarSyncConfig| {
                let mut checksum = 0_u64;
                for (receiver_index, receiver) in peers.iter().enumerate() {
                    let row = bucket.row(receiver, &indices).unwrap();
                    for (sender_index, sender) in peers.iter().enumerate() {
                        if receiver_index == sender_index {
                            continue;
                        }
                        let decision = if mode == 1 {
                            row.get(sender_index).unwrap()
                        } else {
                            let distance = if mode == 0 {
                                distance_sq_position(
                                    receiver.position[..3].try_into().unwrap(),
                                    sender.position[..3].try_into().unwrap(),
                                )
                            } else {
                                row.exact_snapshot_distance(sender_index).unwrap()
                            };
                            let (interval_byte, interval_ms) =
                                calculate_interval_from_distance_sq(distance, config);
                            ReductionDecision {
                                quality: quality_from_distance_sq(distance, config),
                                interval_byte,
                                interval_ms,
                            }
                        };
                        let quality = decision.quality;
                        let byte = decision.interval_byte;
                        let interval = decision.interval_ms;
                        checksum = checksum.wrapping_add(
                            ((quality as u64) << 32) + ((byte as u64) << 24) + interval,
                        );
                    }
                }
                black_box(checksum)
            };
            let expected = pass(0, &config);
            assert_eq!(pass(2, &config), expected);
            assert_eq!(pass(1, &config), expected);
            println!(
                "DISTANCE_PROFILE phase={phase} raw_checksum_matches={}",
                pass(1, &config) == expected
            );
            for round in 0..8 {
                let order = if round % 2 == 0 { [0, 1, 2] } else { [2, 1, 0] };
                for mode in order {
                    let started = Instant::now();
                    let checksum = pass(black_box(mode), black_box(&config));
                    println!(
                        "DISTANCE_PROFILE phase={phase} round={round} mode={mode} pairs={} elapsed_us={} checksum={checksum}",
                        COUNT * (COUNT - 1),
                        started.elapsed().as_micros()
                    );
                }
            }
        }
    }

    fn reference_build_delta_packets(
        peer_id: PeerId,
        outbound_sequence: u8,
        base_sequence: u8,
        baselines: &[Option<Bytes>; 4],
        current: &[Option<Bytes>; 4],
        qualities: &[Option<PreSerializedQuality>; 4],
    ) -> [Option<PreSerializedDelta>; 4] {
        std::array::from_fn(|index| {
            let baseline = baselines[index].as_ref()?;
            let current = current[index].as_ref()?;
            let quality = match index {
                0 => BitQuality::VeryLow,
                1 => BitQuality::Low,
                2 => BitQuality::Medium,
                _ => BitQuality::High,
            };
            let body = build_delta(baseline.as_ref(), current.as_ref(), quality).ok()?;
            let additional_data = qualities[index]
                .as_ref()
                .map(|packet| packet.additional_data.as_ref())
                .unwrap_or(&[]);
            Some(pre_serialize_delta(
                peer_id,
                outbound_sequence,
                base_sequence,
                quality,
                &body,
                additional_data,
            ))
        })
    }

    fn delta_test_qualities(
        peer_id: PeerId,
        sequence: u8,
        payload_byte: u8,
        with_additional_data: bool,
    ) -> [Option<PreSerializedQuality>; 4] {
        std::array::from_fn(|index| {
            let quality = match index {
                0 => BitQuality::VeryLow,
                1 => BitQuality::Low,
                2 => BitQuality::Medium,
                _ => BitQuality::High,
            };
            let payload = vec![payload_byte; quality.payload_len()];
            let additional = if with_additional_data {
                if matches!(quality, BitQuality::Low | BitQuality::VeryLow) {
                    Vec::new()
                } else {
                    vec![0]
                }
            } else {
                Vec::new()
            };
            Some(pre_serialize(
                peer_id,
                sequence,
                quality,
                &payload,
                &additional,
            ))
        })
    }

    fn delta_test_payloads(qualities: &[Option<PreSerializedQuality>; 4]) -> [Option<Bytes>; 4] {
        quality_payloads(qualities)
    }

    fn receiver_build_test_peers(
        changed: &[(PeerId, u64)],
    ) -> Vec<(PeerId, Arc<PlayerAvatarState>)> {
        receiver_build_test_peers_from_ids((1..=8).map(|id| id as PeerId).chain([300]), changed)
    }

    fn receiver_build_test_peers_from_ids(
        peer_ids: impl IntoIterator<Item = PeerId>,
        changed: &[(PeerId, u64)],
    ) -> Vec<(PeerId, Arc<PlayerAvatarState>)> {
        peer_ids
            .into_iter()
            .map(|peer_id| {
                let generation = changed
                    .iter()
                    .find_map(|(id, generation)| (*id == peer_id).then_some(*generation))
                    .unwrap_or(1);
                let qualities = std::array::from_fn(|index| {
                    let quality = match index {
                        0 => BitQuality::VeryLow,
                        1 => BitQuality::Low,
                        2 => BitQuality::Medium,
                        _ => BitQuality::High,
                    };
                    let payload = (0..quality.payload_len())
                        .map(|offset| (offset as u8).wrapping_mul(31).wrapping_add(peer_id as u8))
                        .collect::<Vec<_>>();
                    Some(pre_serialize(
                        peer_id,
                        generation as u8,
                        quality,
                        &payload,
                        &[],
                    ))
                });
                (
                    peer_id,
                    Arc::new(PlayerAvatarState {
                        peer_id,
                        incarnation: 1,
                        small_id: peer_id <= u8::MAX as PeerId,
                        position: [peer_id as f32, 0.0, 0.0],
                        generation,
                        last_inbound_sequence: generation as u8,
                        outbound_sequence: generation as u8,
                        has_received_first: true,
                        qualities: qualities.clone(),
                        keyframe_qualities: qualities,
                        keyframe_payloads: [None, None, None, None],
                        deltas: [None, None, None, None],
                        keyframe_generation: generation,
                        keyframe_sequence: generation as u8,
                        last_keyframe: Instant::now(),
                        keyframe_stretch_shift: 0,
                        small_delta_streak: 0,
                        current_is_keyframe: true,
                        lazy_current: None,
                        lazy_keyframe: None,
                        lazy_deltas: None,
                    }),
                )
            })
            .collect()
    }

    type AvatarBatchSnapshot = (PeerId, Vec<(u8, Vec<u8>, Option<(usize, u8)>)>);

    fn snapshot_avatar_batch(
        batch: Option<&OutboundAvatarBatch<'_>>,
    ) -> Option<AvatarBatchSnapshot> {
        batch.map(|batch| {
            (
                batch.receiver,
                batch
                    .sends
                    .iter()
                    .map(|send| {
                        (
                            send.channel(),
                            send.payload().to_vec(),
                            send.interval_patch(),
                        )
                    })
                    .collect(),
            )
        })
    }

    fn build_fresh_and_reused<'a>(
        fresh_system: &AvatarSyncSystem,
        reused_system: &AvatarSyncSystem,
        scratch: &mut ReceiverBuildScratch<'a>,
        config: &AvatarSyncConfig,
        peers: &'a [(PeerId, Arc<PlayerAvatarState>)],
        receiver: PeerId,
        now_ms: u64,
    ) -> (Option<AvatarBatchSnapshot>, Option<OutboundAvatarBatch<'a>>) {
        let receiver_position = peers
            .iter()
            .find(|(id, _)| *id == receiver)
            .unwrap()
            .1
            .position;
        let bundle_cache = AvatarBundleCache::default();
        let build = |system: &AvatarSyncSystem,
                     scratch: &mut ReceiverBuildScratch<'a>,
                     live_snapshot: Option<&LiveSenderSnapshot<'a>>| {
            system.build_sends_for_receiver(
                receiver,
                receiver_position,
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                peers,
                None,
                None,
                config,
                now_ms,
                8,
                4,
                true,
                true,
                &bundle_cache,
                scratch,
                live_snapshot,
            )
        };
        let mut fresh_scratch = ReceiverBuildScratch::default();
        let fresh = build(fresh_system, &mut fresh_scratch, None);
        let live_snapshot = reused_system.live_sender_snapshot(peers);
        let reused = build(reused_system, scratch, Some(&live_snapshot));
        let expected = snapshot_avatar_batch(fresh.as_ref());
        assert_eq!(expected, snapshot_avatar_batch(reused.as_ref()));
        assert!(fresh_scratch.bundle.is_empty());
        assert!(scratch.bundle.is_empty());
        (expected, reused)
    }

    fn logical_channels(snapshot: &Option<AvatarBatchSnapshot>) -> Vec<u8> {
        snapshot
            .as_ref()
            .into_iter()
            .flat_map(|(_, sends)| sends)
            .flat_map(|(channel, payload, _)| {
                if *channel == channels::COMPRESSED_AVATAR_BUNDLE {
                    decode_avatar_bundle(payload)
                        .unwrap()
                        .into_iter()
                        .map(|item| item.original_channel)
                        .collect::<Vec<_>>()
                } else {
                    vec![*channel]
                }
            })
            .collect()
    }

    #[test]
    fn receiver_build_scratch_reuse_preserves_output_across_receivers_and_empty_builds() {
        let config = receiver_build_test_config();
        let fresh_system = AvatarSyncSystem::new(config.clone());
        let reused_system = AvatarSyncSystem::new(config.clone());
        let mut scratch = ReceiverBuildScratch::default();
        let base = receiver_build_test_peers(&[]);
        register_test_peers(&fresh_system, &base);
        register_test_peers(&reused_system, &base);

        // Populate for one receiver, then another. Keep the first owned result alive while
        // later calls clear and refill scratch; it must remain unchanged.
        let (initial, held_batch) = build_fresh_and_reused(
            &fresh_system,
            &reused_system,
            &mut scratch,
            &config,
            &base,
            1,
            1_000,
        );
        let held_batch = held_batch.expect("initial receiver sends keyframes");
        assert_eq!(logical_channels(&initial).len(), 8);
        assert!(initial
            .as_ref()
            .unwrap()
            .1
            .iter()
            .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));
        let scratch_ptr = scratch.bundle.as_ptr();

        let (alternate, _) = build_fresh_and_reused(
            &fresh_system,
            &reused_system,
            &mut scratch,
            &config,
            &base,
            300,
            1_001,
        );
        assert_eq!(logical_channels(&alternate).len(), 8);
        assert_eq!(scratch_ptr, scratch.bundle.as_ptr());

        // An unchanged receiver is empty; the next changed frame repopulates the same vector.
        let (empty, _) = build_fresh_and_reused(
            &fresh_system,
            &reused_system,
            &mut scratch,
            &config,
            &base,
            1,
            1_002,
        );
        assert!(empty.is_none());

        let four_changed = receiver_build_test_peers(&[(2, 2), (3, 2), (4, 2), (5, 2)]);
        let (boundary, _) = build_fresh_and_reused(
            &fresh_system,
            &reused_system,
            &mut scratch,
            &config,
            &four_changed,
            1,
            1_003,
        );
        assert_eq!(logical_channels(&boundary).len(), 4);
        assert!(boundary
            .as_ref()
            .unwrap()
            .1
            .iter()
            .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));

        let three_changed = receiver_build_test_peers(&[(2, 3), (3, 3), (4, 3), (5, 2)]);
        let (fallback, _) = build_fresh_and_reused(
            &fresh_system,
            &reused_system,
            &mut scratch,
            &config,
            &three_changed,
            1,
            1_004,
        );
        assert_eq!(logical_channels(&fallback).len(), 3);
        assert!(fallback
            .as_ref()
            .unwrap()
            .1
            .iter()
            .all(|(channel, _, _)| { *channel != channels::COMPRESSED_AVATAR_BUNDLE }));
        assert_eq!(scratch_ptr, scratch.bundle.as_ptr());
        assert_eq!(snapshot_avatar_batch(Some(&held_batch)), initial);
    }

    #[test]
    fn packet_preserialization_uses_small_and_large_ids() {
        let payload = vec![0u8; BitQuality::High.payload_len()];
        let packet = pre_serialize(300, 7, BitQuality::High, &payload, &[]);
        assert_eq!(packet.channel_small, channels::PLAYER_AVATAR_HIGH);
        assert_eq!(packet.channel_large, channels::PLAYER_AVATAR_HIGH_LARGE);
        assert_eq!(&packet.bytes_large[0..2], &300u16.to_le_bytes());
        assert_eq!(packet.bytes_large[3], 7);
    }

    #[test]
    fn additional_avatar_data_selects_odd_channels_and_is_preserved() {
        let payload = vec![0u8; BitQuality::High.payload_len()];
        let additional = [1, 0, 3, 9, 1, 2, 3];
        validate_additional_avatar_data(&additional).unwrap();
        let packet = pre_serialize(12, 7, BitQuality::High, &payload, &additional);
        assert_eq!(
            packet.channel_small,
            channels::PLAYER_AVATAR_HIGH_ADDITIONAL
        );
        assert_eq!(
            packet.channel_large,
            channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE
        );
        assert_eq!(&packet.bytes_small[3 + payload.len()..], &additional);
        assert_eq!(packet.additional_data.as_ref(), &additional);

        let delta = pre_serialize_delta(12, 8, 7, BitQuality::High, &[0, 0, 0, 0, 0], &additional);
        assert_ne!(
            delta.bytes_small[0] & channels::DELTA_HEADER_ADDITIONAL_DATA,
            0
        );
        assert_eq!(&delta.bytes_small[5 + 5..], &additional);
    }

    #[test]
    fn additional_avatar_data_is_stripped_from_low_tiers_by_default_policy() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let payload = vec![0u8; BitQuality::High.payload_len()];
        let additional = [1, 0, 3, 9, 1, 2, 3];
        let packets = build_quality_packets(
            &pool,
            &profiler,
            12,
            7,
            BitQuality::High,
            &payload,
            &additional,
            true,
        )
        .unwrap();
        assert_eq!(
            packets[BitQuality::High as usize]
                .as_ref()
                .unwrap()
                .channel_small,
            channels::PLAYER_AVATAR_HIGH_ADDITIONAL
        );
        assert_eq!(
            packets[BitQuality::Medium as usize]
                .as_ref()
                .unwrap()
                .channel_small,
            channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL
        );
        assert_eq!(
            packets[BitQuality::Low as usize]
                .as_ref()
                .unwrap()
                .channel_small,
            channels::PLAYER_AVATAR_LOW
        );
        assert_eq!(
            packets[BitQuality::VeryLow as usize]
                .as_ref()
                .unwrap()
                .channel_small,
            channels::PLAYER_AVATAR_VERY_LOW
        );
    }

    #[test]
    fn malformed_additional_avatar_data_is_rejected() {
        assert!(validate_additional_avatar_data(&[]).is_err());
        assert!(validate_additional_avatar_data(&[1]).is_err());
        assert!(validate_additional_avatar_data(&[1, 0, 3, 9, 1]).is_err());
        assert!(validate_additional_avatar_data(&[0, 1]).is_err());
    }

    #[test]
    fn lazy_quality_packets_match_eager_packets_for_all_inputs_and_policies() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let additional = [1, 0, 1, 7, 42];
        for peer_id in [42, 300] {
            for source_quality in [
                BitQuality::VeryLow,
                BitQuality::Low,
                BitQuality::Medium,
                BitQuality::High,
            ] {
                for strip in [false, true] {
                    let payload = (0..source_quality.payload_len())
                        .map(|index| (index as u8).wrapping_mul(17).wrapping_add(31))
                        .collect::<Vec<_>>();
                    let eager = build_quality_packets(
                        &pool,
                        &profiler,
                        peer_id,
                        251,
                        source_quality,
                        &payload,
                        &additional,
                        strip,
                    )
                    .unwrap();
                    let lazy = LazyQualityFrame::new(
                        &profiler,
                        peer_id,
                        251,
                        source_quality,
                        &payload,
                        &additional,
                        strip,
                    )
                    .unwrap();
                    for quality in [
                        BitQuality::VeryLow,
                        BitQuality::Low,
                        BitQuality::Medium,
                        BitQuality::High,
                    ] {
                        let actual = lazy.quality(&pool, &profiler, quality).unwrap().cloned();
                        assert_eq!(actual, eager[quality as usize]);
                        if source_quality == BitQuality::High && quality != BitQuality::High {
                            assert_eq!(
                                lazy.init_counts[quality as usize].load(Ordering::Relaxed),
                                1
                            );
                        }
                    }
                }
            }
        }

        let malformed = vec![0; BitQuality::High.payload_len() - 1];
        assert!(
            LazyQualityFrame::new(&profiler, 42, 0, BitQuality::High, &malformed, &[], false,)
                .is_err()
        );
    }

    #[test]
    fn lazy_deltas_match_eager_packets_and_keep_frozen_keyframe_across_generations() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let additional = [1, 0, 1, 7, 42];
        let baseline_payload = (0..BitQuality::High.payload_len())
            .map(|index| (index as u8).wrapping_mul(13).wrapping_add(9))
            .collect::<Vec<_>>();
        let mut current_payload = baseline_payload.clone();
        for index in [0usize, 12, 28, 55, 91, 127, 158] {
            current_payload[index] = current_payload[index].wrapping_add(1);
        }
        let baseline = LazyQualityFrame::new(
            &profiler,
            300,
            77,
            BitQuality::High,
            &baseline_payload,
            &additional,
            false,
        )
        .unwrap();
        let current = LazyQualityFrame::new(
            &profiler,
            300,
            78,
            BitQuality::High,
            &current_payload,
            &additional,
            false,
        )
        .unwrap();
        let eager_baseline = build_quality_packets(
            &pool,
            &profiler,
            300,
            77,
            BitQuality::High,
            &baseline_payload,
            &additional,
            false,
        )
        .unwrap();
        let eager_current = build_quality_packets(
            &pool,
            &profiler,
            300,
            78,
            BitQuality::High,
            &current_payload,
            &additional,
            false,
        )
        .unwrap();
        let baseline_payloads = quality_payloads(&eager_baseline);
        let current_payloads = quality_payloads(&eager_current);
        let high = build_delta(
            baseline_payloads[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            current_payloads[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            BitQuality::High,
        )
        .unwrap();
        let expected = build_delta_packets(
            300,
            78,
            77,
            &baseline_payloads,
            &current_payloads,
            &eager_current,
            Some(&high),
        );
        let lazy = LazyDeltaFrame::new(
            Arc::clone(&current),
            Arc::clone(&baseline),
            78,
            77,
            &high,
            &pool,
            &profiler,
        )
        .unwrap();
        for quality in [
            BitQuality::VeryLow,
            BitQuality::Low,
            BitQuality::Medium,
            BitQuality::High,
        ] {
            assert_eq!(
                lazy.quality(&pool, &profiler, quality).unwrap().cloned(),
                expected[quality as usize]
            );
        }
        let old_low = lazy
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .unwrap()
            .clone();

        let mut later_payload = current_payload;
        later_payload[63] ^= 0x80;
        let later = LazyQualityFrame::new(
            &profiler,
            300,
            79,
            BitQuality::High,
            &later_payload,
            &additional,
            false,
        )
        .unwrap();
        let later_high = build_delta(
            baseline_payloads[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            &later
                .payload(&pool, &profiler, BitQuality::High)
                .unwrap()
                .unwrap(),
            BitQuality::High,
        )
        .unwrap();
        let later_deltas = LazyDeltaFrame::new(
            Arc::clone(&later),
            baseline,
            79,
            77,
            &later_high,
            &pool,
            &profiler,
        )
        .unwrap();
        assert_eq!(
            lazy.quality(&pool, &profiler, BitQuality::Low)
                .unwrap()
                .unwrap(),
            &old_low
        );
        assert!(later_deltas
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .is_some());
    }

    #[test]
    fn cold_old_delta_demand_survives_keyframe_replacement_and_peer_id_reuse() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let additional = [1, 0, 1, 3, 91];
        let payload = |seed: u8| {
            (0..BitQuality::High.payload_len())
                .map(|index| (index as u8).wrapping_mul(23).wrapping_add(seed))
                .collect::<Vec<_>>()
        };

        // Keep an old High keyframe and a later generation whose Low delta has
        // never been requested. The same numeric peer ID is then reused after
        // a new keyframe, with sequence numbers wrapping across the reuse.
        let old_baseline_payload = payload(11);
        let mut old_current_payload = old_baseline_payload.clone();
        for index in [2usize, 17, 45, 90, 131] {
            old_current_payload[index] ^= 0x40;
        }
        let old_baseline = LazyQualityFrame::new(
            &profiler,
            42,
            254,
            BitQuality::High,
            &old_baseline_payload,
            &additional,
            false,
        )
        .unwrap();
        let old_current = LazyQualityFrame::new(
            &profiler,
            42,
            255,
            BitQuality::High,
            &old_current_payload,
            &additional,
            false,
        )
        .unwrap();
        let old_high_delta = build_delta(
            &old_baseline_payload,
            &old_current_payload,
            BitQuality::High,
        )
        .unwrap();
        let old_delta = LazyDeltaFrame::new(
            Arc::clone(&old_current),
            Arc::clone(&old_baseline),
            255,
            254,
            &old_high_delta,
            &pool,
            &profiler,
        )
        .unwrap();
        assert!(old_delta.deltas[BitQuality::Low as usize].get().is_none());

        // Replacement/keyframe materialization and reuse do not mutate old
        // snapshots or change the source bytes they own.
        let replacement_payload = payload(99);
        let replacement_keyframe = LazyQualityFrame::new(
            &profiler,
            42,
            0,
            BitQuality::High,
            &replacement_payload,
            &additional,
            true,
        )
        .unwrap();
        let reused_id_payload = payload(177);
        let reused_id_current = LazyQualityFrame::new(
            &profiler,
            42,
            1,
            BitQuality::High,
            &reused_id_payload,
            &additional,
            true,
        )
        .unwrap();
        let replacement_low = replacement_keyframe
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .unwrap()
            .clone();
        let reused_low = reused_id_current
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .unwrap()
            .clone();

        let eager_old_baseline = build_quality_packets(
            &pool,
            &profiler,
            42,
            254,
            BitQuality::High,
            &old_baseline_payload,
            &additional,
            false,
        )
        .unwrap();
        let eager_old_current = build_quality_packets(
            &pool,
            &profiler,
            42,
            255,
            BitQuality::High,
            &old_current_payload,
            &additional,
            false,
        )
        .unwrap();
        let baseline_payloads = quality_payloads(&eager_old_baseline);
        let current_payloads = quality_payloads(&eager_old_current);
        let expected_old = build_delta_packets(
            42,
            255,
            254,
            &baseline_payloads,
            &current_payloads,
            &eager_old_current,
            Some(&old_high_delta),
        );

        // First demand is deliberately cold and happens after both replacement
        // and ID reuse. It must still use the old sequence, additional data,
        // current frame, and frozen keyframe bytes.
        assert_eq!(
            old_delta
                .quality(&pool, &profiler, BitQuality::Low)
                .unwrap()
                .cloned(),
            expected_old[BitQuality::Low as usize]
        );
        assert_eq!(
            old_delta.init_counts[BitQuality::Low as usize].load(Ordering::Relaxed),
            1
        );
        assert_ne!(
            old_delta
                .quality(&pool, &profiler, BitQuality::Low)
                .unwrap()
                .unwrap()
                .bytes_small,
            reused_low.bytes_small
        );
        assert_ne!(replacement_low.bytes_small, reused_low.bytes_small);
        assert_eq!(old_delta.baseline.peer_id, 42);
        assert_eq!(old_delta.baseline.outbound_sequence, 254);
        assert_eq!(old_delta.current.outbound_sequence, 255);
    }

    #[test]
    fn paced_receiver_tracks_deadlines_across_full_and_split_cycles() {
        for (min, max) in [(1, 32), (2, 2)] {
            for input_ms in [20, 50, 90] {
                let mut config = receiver_build_test_config();
                config.default_interval_ms = 50;
                config.tick_budget_ms = 3.0;
                config.receiver_cycle_budget_ms = 35.0;
                config.min_receiver_slices = min;
                config.max_receiver_slices = max;
                config.enable_delta_compression = true;
                let system = AvatarSyncSystem::new(config.clone());
                system.register_player(1);
                system.register_player(2);
                system.slice_state.lock().smoothed_tick_micros = 5_000;
                system.slice_state.lock().tick_period_ms = 12;
                let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
                system
                    .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
                    .unwrap();
                let mut due = 0;
                let mut sent = Vec::new();
                let mut offset = 0;
                for t in (0..3600u64).step_by(12) {
                    if t >= due {
                        payload[0] = payload[0].wrapping_add(1);
                        system
                            .upsert_from_channel_payload(2, channels::PLAYER_AVATAR_HIGH, &payload)
                            .unwrap();
                        due += input_ms;
                    }
                    system.process_pending_updates(&config);
                    let peers =
                        [1, 2].map(|id| (id, Arc::clone(system.states.get(&id).unwrap().value())));
                    let plan = system.advance_slice_state(&peers, &config);
                    assert_eq!(plan.receiver_cycle, min);
                    assert_eq!(plan.effective_tick_interval_ms, 12);
                    if plan.receivers.iter().any(|(id, _)| *id == 1) {
                        let batch = system.build_sends_for_receiver(
                            1,
                            [0.; 3],
                            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                            &peers,
                            None,
                            None,
                            &config,
                            t + 1000,
                            plan.receiver_cycle,
                            plan.effective_tick_interval_ms,
                            true,
                            true,
                            &AvatarBundleCache::default(),
                            &mut ReceiverBuildScratch::default(),
                            None,
                        );
                        if batch.is_some() {
                            sent.push(t);
                        }
                    }
                    let start = system.slice_state.lock().cycle.as_ref().unwrap().started_at;
                    system.adapt_slice_count(
                        5_000,
                        &config,
                        start + Duration::from_millis(offset + 5),
                    );
                    offset = (offset + 12) % (min as u64 * 12);
                }
                assert_eq!(
                    sent.len(),
                    3600 / input_ms.max(50) as usize,
                    "{min} slices at {input_ms} ms"
                );
                assert!(sent.windows(2).all(|pair| pair[1] - pair[0] >= 25));
                assert_eq!(system.stats().pending_replacements, 0);
            }
        }
    }

    #[test]
    fn completed_cycle_stats_include_final_scheduled_wait() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 50;
        let system = AvatarSyncSystem::new(config.clone());
        let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
        register_test_peers(&system, &peers);
        system.advance_slice_state(&peers, &config);
        system.slice_state.lock().cycle.as_mut().unwrap().started_at =
            Instant::now() - Duration::from_millis(12);
        system.advance_slice_state(&peers, &config);
        assert!(system.stats().receiver_cycle_micros >= 12_000);
    }

    #[test]
    fn avatar_tick_pacing_backs_off_under_load_and_recovers_with_headroom() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 50;
        config.tick_budget_ms = 3.0;
        config.receiver_cycle_budget_ms = 35.0;
        let mut period = AVATAR_TICK_INTERVAL_MS;
        for expected in [6, 8, 10, 12, 12] {
            period = next_tick_period_ms(period, 5_110, 1, true, &config);
            assert_eq!(period, expected);
        }
        for work in [3_000, 2_500, 2_250] {
            assert_eq!(next_tick_period_ms(period, work, 1, true, &config), period);
        }
        for expected in (4..12).rev() {
            period = next_tick_period_ms(period, 2_000, 1, true, &config);
            assert_eq!(period, expected);
        }
        assert_eq!(next_tick_period_ms(period, 0, 1, true, &config), 4);
    }

    #[test]
    fn avatar_tick_pacing_obeys_live_send_and_cycle_limits() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 50;
        config.tick_budget_ms = 3.0;
        config.receiver_cycle_budget_ms = 35.0;
        assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 12);
        assert_eq!(next_tick_period_ms(12, 5_110, 3, true, &config), 8);
        assert_eq!(next_tick_period_ms(12, 5_110, 32, true, &config), 4);
        config.receiver_cycle_budget_ms = 15.0;
        assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 7);
        config.default_interval_ms = 20;
        assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 5);
        config.default_interval_ms = 1;
        assert_eq!(next_tick_period_ms(12, 5_110, 1, true, &config), 4);
    }

    #[test]
    fn avatar_tick_pacing_resets_for_broadcast_and_idle_rosters() {
        let mut config = receiver_build_test_config();
        config.default_interval_ms = 50;
        config.tick_budget_ms = 3.0;
        let system = AvatarSyncSystem::new(config.clone());
        let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
        register_test_peers(&system, &peers);
        system.slice_state.lock().smoothed_tick_micros = 5_110;
        for _ in 0..5 {
            system.advance_slice_state(&peers, &config);
        }
        assert_eq!(system.stats().tick_period_ms, 12);
        system.set_bypass_reduction(1, true);
        let plan = system.advance_slice_state(&peers, &config);
        assert!(!plan.bypass_empty);
        assert_eq!(system.stats().tick_period_ms, 4);
        assert_eq!(plan.effective_tick_interval_ms, 6);

        system.set_bypass_reduction(1, false);
        system.advance_slice_state(&peers, &config);
        assert_eq!(system.stats().tick_period_ms, 6);
        system.advance_slice_state(&peers[..1], &config);
        assert_eq!(system.stats().tick_period_ms, 4);
    }

    #[test]
    fn concurrent_first_quality_demand_publishes_one_immutable_cache_entry() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let payload = vec![0x53; BitQuality::High.payload_len()];
        let frame =
            LazyQualityFrame::new(&profiler, 42, 10, BitQuality::High, &payload, &[], false)
                .unwrap();
        let results = (0..64usize)
            .into_par_iter()
            .map(|_| {
                frame
                    .quality(&pool, &profiler, BitQuality::Medium)
                    .unwrap()
                    .unwrap()
                    .bytes_small
                    .clone()
            })
            .collect::<Vec<_>>();
        assert!(results.iter().all(|bytes| bytes == &results[0]));
        assert_eq!(
            frame.init_counts[BitQuality::Medium as usize].load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            frame.init_counts[BitQuality::Low as usize].load(Ordering::Relaxed),
            0
        );
    }

    #[test]
    fn lazy_state_trace_matches_eager_keyframe_and_delta_transitions() {
        let pool = BytePool::new();
        let profiler = BsrProfiler::new(false);
        let mut config = receiver_build_test_config();
        config.enable_delta_compression = true;
        config.delta_keyframe_interval_ms = 500;
        config.delta_keyframe_max_interval_ms = 500;
        let start = Instant::now();
        let additional = [1, 0, 1, 4, 22];
        let make_payload = |seed: u8| {
            (0..BitQuality::High.payload_len())
                .map(|index| (index as u8).wrapping_mul(19).wrapping_add(seed))
                .collect::<Vec<_>>()
        };
        let initial_payload = make_payload(8);
        let initial_frame = LazyQualityFrame::new(
            &profiler,
            42,
            20,
            BitQuality::High,
            &initial_payload,
            &additional,
            true,
        )
        .unwrap();
        let initial_eager = build_quality_packets(
            &pool,
            &profiler,
            42,
            20,
            BitQuality::High,
            &initial_payload,
            &additional,
            true,
        )
        .unwrap();
        let make_state = |qualities: [Option<PreSerializedQuality>; 4],
                          current_frame: Option<Arc<LazyQualityFrame>>,
                          keyframe_frame: Option<Arc<LazyQualityFrame>>| {
            let payloads = quality_payloads(&qualities);
            PlayerAvatarState {
                peer_id: 42,
                incarnation: 1,
                small_id: true,
                position: [0.0; 3],
                generation: 1,
                last_inbound_sequence: 20,
                outbound_sequence: 20,
                has_received_first: true,
                qualities: qualities.clone(),
                keyframe_qualities: qualities,
                keyframe_payloads: payloads,
                deltas: [None, None, None, None],
                keyframe_generation: 1,
                keyframe_sequence: 20,
                last_keyframe: start,
                keyframe_stretch_shift: 0,
                small_delta_streak: 0,
                current_is_keyframe: true,
                lazy_current: current_frame,
                lazy_keyframe: keyframe_frame,
                lazy_deltas: None,
            }
        };
        let mut lazy_state = make_state(
            lazy_frame_eager_view(&initial_frame),
            Some(Arc::clone(&initial_frame)),
            Some(Arc::clone(&initial_frame)),
        );
        let mut eager_state = make_state(initial_eager, None, None);

        let mut second_payload = initial_payload.clone();
        second_payload[12] ^= 0x01;
        second_payload[85] ^= 0x02;
        let second_frame = LazyQualityFrame::new(
            &profiler,
            42,
            21,
            BitQuality::High,
            &second_payload,
            &additional,
            true,
        )
        .unwrap();
        let second_eager = build_quality_packets(
            &pool,
            &profiler,
            42,
            21,
            BitQuality::High,
            &second_payload,
            &additional,
            true,
        )
        .unwrap();
        // The later config change must not alter policy captured for this frame.
        config.strip_additional_data_at_low_quality = false;
        let second_time = start + Duration::from_millis(100);
        update_lazy_outbound_delta_state(
            &mut lazy_state,
            second_frame,
            2,
            &config,
            second_time,
            &pool,
            &profiler,
        )
        .unwrap();
        update_outbound_delta_state(&mut eager_state, second_eager, 2, &config, second_time);
        assert_eq!(
            lazy_state.current_is_keyframe,
            eager_state.current_is_keyframe
        );
        assert_eq!(
            lazy_state.keyframe_generation,
            eager_state.keyframe_generation
        );
        assert_eq!(lazy_state.keyframe_sequence, eager_state.keyframe_sequence);
        assert_eq!(lazy_state.last_keyframe, eager_state.last_keyframe);
        for quality in [
            BitQuality::VeryLow,
            BitQuality::Low,
            BitQuality::Medium,
            BitQuality::High,
        ] {
            assert_eq!(
                lazy_state
                    .lazy_current
                    .as_ref()
                    .unwrap()
                    .quality(&pool, &profiler, quality)
                    .unwrap(),
                eager_state.qualities[quality as usize].as_ref()
            );
            assert_eq!(
                lazy_state
                    .lazy_deltas
                    .as_ref()
                    .unwrap()
                    .quality(&pool, &profiler, quality)
                    .unwrap(),
                eager_state.deltas[quality as usize].as_ref()
            );
        }

        let mut third_payload = second_payload.clone();
        third_payload[63] ^= 0x04;
        let third_frame = LazyQualityFrame::new(
            &profiler,
            42,
            22,
            BitQuality::High,
            &third_payload,
            &additional,
            false,
        )
        .unwrap();
        let third_eager = build_quality_packets(
            &pool,
            &profiler,
            42,
            22,
            BitQuality::High,
            &third_payload,
            &additional,
            false,
        )
        .unwrap();
        let keyframe_time = start + Duration::from_millis(600);
        update_lazy_outbound_delta_state(
            &mut lazy_state,
            third_frame,
            3,
            &config,
            keyframe_time,
            &pool,
            &profiler,
        )
        .unwrap();
        update_outbound_delta_state(&mut eager_state, third_eager, 3, &config, keyframe_time);
        assert_eq!(
            lazy_state.current_is_keyframe,
            eager_state.current_is_keyframe
        );
        assert!(lazy_state.current_is_keyframe);
        assert_eq!(
            lazy_state.keyframe_generation,
            eager_state.keyframe_generation
        );
        assert_eq!(lazy_state.keyframe_sequence, eager_state.keyframe_sequence);
        assert_eq!(lazy_state.last_keyframe, eager_state.last_keyframe);
        assert!(lazy_state.lazy_deltas.is_none());
    }

    #[test]
    fn interval_byte_matches_csharp_formula() {
        let config = AvatarSyncConfig {
            max_degree_of_parallelism: 0,
            send_phase_budget_percent: 0,
            default_interval_ms: 50,
            base_multiplier: 1.0,
            increase_rate: 0.005,
            high_distance_sq: 9.0,
            medium_distance_sq: 100.0,
            low_distance_sq: 400.0,
            enable_bundle_compression: false,
            enable_bundle_zstd: false,
            bundle_zstd_delta_bundles: false,
            bundle_zstd_level: -2,
            enable_delta_compression: false,
            delta_keyframe_interval_ms: 500,
            delta_keyframe_max_interval_ms: 2000,
            strip_additional_data_at_low_quality: true,
            bundle_min_messages: 4,
            bundle_min_bytes: 128,
            min_receiver_slices: 1,
            max_receiver_slices: 32,
            tick_budget_ms: DEFAULT_AVATAR_TICK_BUDGET_MS,
            receiver_cycle_budget_ms: DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
            spatial_cull_enabled: false,
            enable_compute_offload: false,
            compute_device: String::new(),
            compute_distance_update_interval_ticks: 32,
            enable_bsr_profiling: false,
            collect_extended_metrics: false,
        };
        let (interval_byte, actual_ms) = calculate_interval_from_distance_sq(100.0, &config);
        assert_eq!(interval_byte, 25);
        assert_eq!(actual_ms, 75);
    }

    #[test]
    fn adaptive_keyframe_interval_matches_current_csharp_rules() {
        let mut config = AvatarSyncConfig {
            max_degree_of_parallelism: 0,
            send_phase_budget_percent: 0,
            default_interval_ms: 50,
            base_multiplier: 1.0,
            increase_rate: 0.005,
            high_distance_sq: 9.0,
            medium_distance_sq: 100.0,
            low_distance_sq: 400.0,
            enable_bundle_compression: false,
            enable_bundle_zstd: false,
            bundle_zstd_delta_bundles: false,
            bundle_zstd_level: -2,
            enable_delta_compression: true,
            delta_keyframe_interval_ms: 500,
            delta_keyframe_max_interval_ms: 2000,
            strip_additional_data_at_low_quality: true,
            bundle_min_messages: 4,
            bundle_min_bytes: 128,
            min_receiver_slices: 1,
            max_receiver_slices: 32,
            tick_budget_ms: DEFAULT_AVATAR_TICK_BUDGET_MS,
            receiver_cycle_budget_ms: DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
            spatial_cull_enabled: false,
            enable_compute_offload: false,
            compute_device: String::new(),
            compute_distance_update_interval_ticks: 32,
            enable_bsr_profiling: false,
            collect_extended_metrics: false,
        };
        assert_eq!(effective_keyframe_interval_ms(&config, 0), 500);
        assert_eq!(effective_keyframe_interval_ms(&config, 1), 1000);
        assert_eq!(effective_keyframe_interval_ms(&config, 2), 2000);
        assert_eq!(effective_keyframe_interval_ms(&config, 3), 2000);

        config.delta_keyframe_max_interval_ms = 500;
        assert_eq!(effective_keyframe_interval_ms(&config, 4), 500);
    }

    #[test]
    fn reused_high_delta_matches_recomputed_packet_bytes() {
        for (peer_id, base_sequence, outbound_sequence, base_byte, current_byte, additional) in [
            (42, 255, 0, 0, 0, false),
            (300, 17, 18, 0, 1, true),
            (65_000, 128, 129, 0x55, 0xa1, true),
        ] {
            let baseline_qualities =
                delta_test_qualities(peer_id, base_sequence, base_byte, additional);
            let current_qualities =
                delta_test_qualities(peer_id, outbound_sequence, current_byte, additional);
            let mut baselines = delta_test_payloads(&baseline_qualities);
            let mut current = delta_test_payloads(&current_qualities);
            // Missing non-High qualities preserve the all-or-nothing behavior for those slots.
            if peer_id == 300 {
                baselines[BitQuality::Low as usize] = None;
                current[BitQuality::Medium as usize] = None;
            }
            let high_delta = build_delta(
                baselines[BitQuality::High as usize].as_ref().unwrap(),
                current[BitQuality::High as usize].as_ref().unwrap(),
                BitQuality::High,
            )
            .unwrap();

            let expected = reference_build_delta_packets(
                peer_id,
                outbound_sequence,
                base_sequence,
                &baselines,
                &current,
                &current_qualities,
            );
            let actual = build_delta_packets(
                peer_id,
                outbound_sequence,
                base_sequence,
                &baselines,
                &current,
                &current_qualities,
                Some(&high_delta),
            );
            for (expected, actual) in expected.iter().zip(&actual) {
                assert_eq!(
                    expected.as_ref().map(|packet| packet.bytes_small.as_ref()),
                    actual.as_ref().map(|packet| packet.bytes_small.as_ref()),
                );
                assert_eq!(
                    expected.as_ref().map(|packet| packet.bytes_large.as_ref()),
                    actual.as_ref().map(|packet| packet.bytes_large.as_ref()),
                );
            }

            // A malformed lower-quality baseline still drops only that slot.
            let mut malformed_baseline = baselines.clone();
            malformed_baseline[BitQuality::Medium as usize] = Some(Bytes::from_static(&[0, 1, 2]));
            let expected = reference_build_delta_packets(
                peer_id,
                outbound_sequence,
                base_sequence,
                &malformed_baseline,
                &current,
                &current_qualities,
            );
            let actual = build_delta_packets(
                peer_id,
                outbound_sequence,
                base_sequence,
                &malformed_baseline,
                &current,
                &current_qualities,
                Some(&high_delta),
            );
            assert!(expected[BitQuality::Medium as usize].is_none());
            assert!(actual[BitQuality::Medium as usize].is_none());
            for (expected, actual) in expected.iter().zip(&actual) {
                assert_eq!(
                    expected.as_ref().map(|packet| packet.bytes_small.as_ref()),
                    actual.as_ref().map(|packet| packet.bytes_small.as_ref()),
                );
            }

            // A missing High baseline has no reusable delta and follows the old recompute path.
            let mut missing_high = baselines.clone();
            missing_high[BitQuality::High as usize] = None;
            assert_eq!(
                reference_build_delta_packets(
                    peer_id,
                    outbound_sequence,
                    base_sequence,
                    &missing_high,
                    &current,
                    &current_qualities,
                )
                .map(|packet| packet.map(|p| (p.bytes_small, p.bytes_large))),
                build_delta_packets(
                    peer_id,
                    outbound_sequence,
                    base_sequence,
                    &missing_high,
                    &current,
                    &current_qualities,
                    None,
                )
                .map(|packet| packet.map(|p| (p.bytes_small, p.bytes_large))),
            );
        }
    }

    #[test]
    fn high_delta_reuse_keeps_stretch_and_keyframe_transitions() {
        let mut config = receiver_build_test_config();
        config.enable_delta_compression = true;
        let now = Instant::now();
        let baseline_qualities = delta_test_qualities(42, 10, 0, false);
        let baseline_payloads = delta_test_payloads(&baseline_qualities);
        let make_state = |keyframe_payloads: [Option<Bytes>; 4],
                          last_keyframe: Instant,
                          keyframe_stretch_shift,
                          small_delta_streak| PlayerAvatarState {
            peer_id: 42,
            incarnation: 1,
            small_id: true,
            position: [0.0; 3],
            generation: 1,
            last_inbound_sequence: 10,
            outbound_sequence: 10,
            has_received_first: true,
            qualities: baseline_qualities.clone(),
            keyframe_qualities: baseline_qualities.clone(),
            keyframe_payloads,
            deltas: [None, None, None, None],
            keyframe_generation: 1,
            keyframe_sequence: 10,
            last_keyframe,
            keyframe_stretch_shift,
            small_delta_streak,
            current_is_keyframe: true,
            lazy_current: None,
            lazy_keyframe: None,
            lazy_deltas: None,
        };

        let mut small_delta_state = make_state(baseline_payloads.clone(), now, 0, 3);
        let identical = delta_test_qualities(42, 11, 0, false);
        update_outbound_delta_state(&mut small_delta_state, identical.clone(), 2, &config, now);
        assert!(!small_delta_state.current_is_keyframe);
        assert_eq!(small_delta_state.keyframe_stretch_shift, 1);
        assert_eq!(small_delta_state.small_delta_streak, 0);
        assert!(small_delta_state.deltas[BitQuality::High as usize].is_some());

        let mut large_delta_state = make_state(baseline_payloads.clone(), now, 2, 3);
        let changed = delta_test_qualities(42, 12, u8::MAX, false);
        let large_high_delta = build_delta(
            baseline_payloads[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            delta_test_payloads(&changed)[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            BitQuality::High,
        )
        .unwrap();
        assert!(large_high_delta.len() > SMALL_HIGH_DELTA_BYTES);
        assert!(large_high_delta.len() < BitQuality::High.payload_len());
        update_outbound_delta_state(&mut large_delta_state, changed.clone(), 3, &config, now);
        assert!(!large_delta_state.current_is_keyframe);
        assert_eq!(large_delta_state.keyframe_stretch_shift, 0);
        assert_eq!(large_delta_state.small_delta_streak, 0);

        let mut seed = 0x1357_9bdfu32;
        let noisy_high: Vec<_> = (0..BitQuality::High.payload_len())
            .map(|_| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (seed >> 24) as u8
            })
            .collect();
        let noisy_high_delta = build_delta(
            baseline_payloads[BitQuality::High as usize]
                .as_ref()
                .unwrap(),
            &noisy_high,
            BitQuality::High,
        )
        .unwrap();
        assert!(noisy_high_delta.len() >= BitQuality::High.payload_len());
        let mut oversized_current = changed;
        oversized_current[BitQuality::High as usize] =
            Some(pre_serialize(42, 13, BitQuality::High, &noisy_high, &[]));
        let mut oversized_delta_state = make_state(baseline_payloads.clone(), now, 2, 3);
        update_outbound_delta_state(
            &mut oversized_delta_state,
            oversized_current,
            4,
            &config,
            now,
        );
        assert!(oversized_delta_state.current_is_keyframe);
        assert_eq!(oversized_delta_state.keyframe_stretch_shift, 0);
        assert_eq!(oversized_delta_state.small_delta_streak, 0);
        assert_eq!(oversized_delta_state.keyframe_sequence, 10);

        let mut missing_baseline_state = make_state([None, None, None, None], now, 1, 2);
        update_outbound_delta_state(
            &mut missing_baseline_state,
            identical.clone(),
            4,
            &config,
            now,
        );
        assert!(missing_baseline_state.current_is_keyframe);
        assert_eq!(missing_baseline_state.keyframe_stretch_shift, 1);
        assert_eq!(missing_baseline_state.small_delta_streak, 2);

        let due_time = now - Duration::from_millis(config.delta_keyframe_interval_ms);
        let mut due_keyframe_state = make_state(baseline_payloads, due_time, 0, 2);
        update_outbound_delta_state(&mut due_keyframe_state, identical, 5, &config, now);
        assert!(due_keyframe_state.current_is_keyframe);
        assert_eq!(due_keyframe_state.keyframe_sequence, 10);
    }

    #[test]
    fn slicing_adapts_from_cycle_wall_time_with_hysteresis() {
        let finished_at = Instant::now();
        let config = AvatarSyncConfig {
            max_degree_of_parallelism: 0,
            send_phase_budget_percent: 0,
            default_interval_ms: 50,
            base_multiplier: 1.0,
            increase_rate: 0.005,
            high_distance_sq: 9.0,
            medium_distance_sq: 100.0,
            low_distance_sq: 400.0,
            enable_bundle_compression: false,
            enable_bundle_zstd: false,
            bundle_zstd_delta_bundles: false,
            bundle_zstd_level: -2,
            enable_delta_compression: false,
            delta_keyframe_interval_ms: 500,
            delta_keyframe_max_interval_ms: 2000,
            strip_additional_data_at_low_quality: true,
            bundle_min_messages: 4,
            bundle_min_bytes: 128,
            min_receiver_slices: 1,
            max_receiver_slices: 32,
            tick_budget_ms: 3.0,
            receiver_cycle_budget_ms: 180.0,
            spatial_cull_enabled: false,
            enable_compute_offload: false,
            compute_device: String::new(),
            compute_distance_update_interval_ticks: 32,
            enable_bsr_profiling: false,
            collect_extended_metrics: false,
        };
        let system = AvatarSyncSystem::new(config.clone());

        system.slice_state.lock().slice_count = 8;
        system.slice_state.lock().cycle = Some(ReceiverCycle {
            roster: (0..4).map(|id| (id, id as u64)).collect(),
            cursor: 4,
            slice_count: 8,
            started_at: finished_at - Duration::from_millis(250),
        });
        system.adapt_slice_count(4_000, &config, finished_at);
        assert_eq!(system.slice_state.lock().slice_count, 6);

        system.slice_state.lock().cycle = Some(ReceiverCycle {
            roster: (0..4).map(|id| (id, id as u64)).collect(),
            cursor: 4,
            slice_count: 6,
            started_at: finished_at - Duration::from_millis(150),
        });
        system.adapt_slice_count(1_000, &config, finished_at);
        assert_eq!(system.slice_state.lock().slice_count, 6);
    }

    #[test]
    fn platform_default_budget_preserves_headroom_and_adapts_to_load() {
        let finished_at = Instant::now();
        let mut config = receiver_build_test_config();
        config.receiver_cycle_budget_ms = 180.0;
        // Windows keeps a 4-6 ms tick unsliced; the unchanged non-Windows
        // default subdivides it. Both still adapt above budget and recover.
        let intermediate_target = if cfg!(windows) { 1 } else { 2 };
        for (initial_slices, elapsed_micros, cycle_elapsed_ms, expected_slices) in [
            (1, 4_000, 170, intermediate_target),
            (1, 7_000, 170, 2),
            (8, 7_000, 250, 6),
            (2, 1_000, 100, 1),
        ] {
            let system = AvatarSyncSystem::new(config.clone());
            {
                let mut state = system.slice_state.lock();
                state.slice_count = initial_slices;
                state.cycle = Some(ReceiverCycle {
                    roster: (0..4).map(|id| (id, id as u64)).collect(),
                    cursor: 4,
                    slice_count: initial_slices,
                    started_at: finished_at - Duration::from_millis(cycle_elapsed_ms),
                });
            }
            system.adapt_slice_count(elapsed_micros, &config, finished_at);
            assert_eq!(
                system.slice_state.lock().slice_count,
                expected_slices,
                "initial_slices={initial_slices}, elapsed_micros={elapsed_micros}"
            );
        }
    }

    #[test]
    fn overloaded_cycle_reduces_slice_count_without_crossing_minimum() {
        let finished_at = Instant::now();
        let mut config = receiver_build_test_config();
        config.min_receiver_slices = 1;
        config.max_receiver_slices = 32;
        config.tick_budget_ms = 1.0;
        config.receiver_cycle_budget_ms = 1.0;
        let system = AvatarSyncSystem::new(config.clone());
        system.slice_state.lock().slice_count = 32;

        for expected in [4, 4, 4] {
            system.slice_state.lock().cycle = Some(ReceiverCycle {
                roster: (0..1_500).map(|id| (id, id as u64)).collect(),
                cursor: 1_500,
                slice_count: 32,
                started_at: finished_at - Duration::from_millis(10),
            });
            system.adapt_slice_count(10_000, &config, finished_at);
            assert_eq!(system.slice_state.lock().slice_count, expected);
        }
    }

    #[test]
    fn over_budget_slice_target_uses_controlled_cycle_duration() {
        assert_eq!(
            next_slice_target(8, 8, 1, 32, 39_000, 35_000, 1_000, 3_000),
            7
        );
        assert_eq!(
            next_slice_target(32, 32, 1, 32, 10_000, 1_000, 10_000, 1_000),
            4
        );
    }

    fn test_diagnostics() -> AvatarSyncDiagnostics {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        AvatarSyncDiagnostics {
            observer_id: OnceLock::new(),
            observer_file: Some(dir.join("observer.id")),
            start_marker: dir.join("start"),
            output_path: dir.join("pairs.csv"),
            global_output_path: dir.join("pairs.global.csv"),
            window_duration: Duration::from_secs(60),
            counters: Arc::default(),
            state: parking_lot::Mutex::default(),
        }
    }

    #[test]
    fn late_observer_does_not_shift_the_server_capture() {
        let diagnostics = test_diagnostics();
        let dir = diagnostics.start_marker.parent().unwrap();
        std::fs::create_dir(dir).unwrap();
        let states = DashMap::new();
        let tracking = DashMap::new();
        diagnostics.maybe_emit(&states, &tracking);
        assert!(!diagnostics.global_output_path.exists());
        std::fs::write(&diagnostics.start_marker, "").unwrap();
        diagnostics.maybe_emit(&states, &tracking);
        let start = diagnostics.state.lock().started_at.unwrap();
        assert!(diagnostics.observer_id.get().is_none());
        let samples = std::fs::read_to_string(&diagnostics.global_output_path).unwrap();
        assert!(samples.lines().nth(1).unwrap().starts_with("0,"));
        std::fs::write(diagnostics.observer_file.as_ref().unwrap(), "42").unwrap();
        diagnostics.maybe_emit(&states, &tracking);
        assert_eq!(diagnostics.observer_id.get(), Some(&42));
        assert_eq!(diagnostics.state.lock().started_at, Some(start));
        std::fs::remove_dir_all(dir).unwrap();
    }

    async fn connect_avatar_receiver(
        transport: &TransportHandle,
        events: &mut tokio::sync::mpsc::Receiver<basis_transport::ServerEvent>,
    ) -> (tokio::net::UdpSocket, basis_transport::PeerSession) {
        use basis_protocol::io::NetWriter;
        use basis_transport::{PacketProperty, ServerEvent};
        let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut request = NetWriter::new();
        request.put_u8(PacketProperty::ConnectRequest as u8);
        request.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
        request.put_i64(1);
        request.put_i32(0);
        request.put_u8(16);
        request.put_bytes(&[0; 16]);
        request.put_bytes(b"test");
        client
            .send_to(request.as_slice(), transport.local_addr().unwrap())
            .await
            .unwrap();
        let Some(ServerEvent::ConnectionRequest(request)) =
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
        else {
            panic!("expected connection request");
        };
        (client, transport.accept_session(&request).await.unwrap())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn partial_flush_counts_accepted_prefix_and_only_successful_observers() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (_a, first) = connect_avatar_receiver(&transport, &mut events).await;
        let (_b, failed) = connect_avatar_receiver(&transport, &mut events).await;
        let (_c, last) = connect_avatar_receiver(&transport, &mut events).await;
        let sender = transport.dedicated_unreliable_sender().unwrap();
        let batch = |session: &basis_transport::PeerSession, size| {
            (
                session.clone(),
                OutboundAvatarBatch {
                    receiver: session.peer_id(),
                    sends: vec![OutboundAvatarSend::Owned {
                        sender_id: Some(7),
                        channel: channels::PLAYER_AVATAR_HIGH,
                        payload: Bytes::from(vec![0; size]),
                        patch: None,
                    }],
                    diagnostic_items: vec![(7, 3, false)],
                    logical_sends: 1,
                    plan: None,
                },
            )
        };
        for (observer, expected) in [(&first, 1), (&failed, 0), (&last, 1)] {
            let mut system = AvatarSyncSystem::new(receiver_build_test_config());
            let diagnostics = Arc::new(test_diagnostics());
            diagnostics.observer_id.set(observer.peer_id()).unwrap();
            system.diagnostics = Some(diagnostics.clone());
            let groups = vec![batch(&first, 20), batch(&failed, 65_536), batch(&last, 20)];
            assert!(
                flush_receiver_groups_parallel(sender.clone(), groups, &system, 1, true).is_err()
            );
            assert_eq!(
                diagnostics
                    .counters
                    .sendmmsg_datagrams
                    .load(Ordering::Relaxed),
                1
            );
            let counts = diagnostics.state.lock().pair_counts[&7];
            assert_eq!(counts.built_full, 1);
            assert_eq!(counts.queue_ok_full, expected);
        }
        transport.shutdown();
    }

    #[tokio::test]
    async fn flush_counts_only_mtu_eligible_sends_with_and_without_extended_metrics() {
        use basis_protocol::config::ServerConfig;

        let (transport, mut events) = TransportHandle::bind_with_server_config(
            "127.0.0.1:0".parse().unwrap(),
            &ServerConfig {
                mtu_override: 900,
                ..ServerConfig::default()
            },
        )
        .await
        .unwrap();
        let (_client, session) = connect_avatar_receiver(&transport, &mut events).await;
        let receiver = session.peer_id();
        let pose = vec![0; 1 + BitQuality::High.payload_len()];
        let mut oversized = pose.clone();
        oversized.extend_from_slice(&[4, 0]);
        for index in 0..4 {
            oversized.extend_from_slice(&[250, index]);
            oversized.extend_from_slice(&[0; 250]);
        }
        for extended in [false, true] {
            let system = AvatarSyncSystem::new(AvatarSyncConfig {
                collect_extended_metrics: extended,
                enable_bsr_profiling: true,
                enable_bundle_compression: false,
                ..receiver_build_test_config()
            });
            // Only the receiver has a transport session. Its batch contains two
            // logical sends before filtering and just one after filtering.
            for id in [receiver, 7, 8] {
                system.register_player(id);
                let (channel, payload) = if id == 8 {
                    (channels::PLAYER_AVATAR_HIGH_ADDITIONAL, &oversized)
                } else {
                    (channels::PLAYER_AVATAR_HIGH, &pose)
                };
                system
                    .upsert_from_channel_payload(id, channel, payload)
                    .unwrap();
            }
            system
                .flush_tick(&transport, &|| vec![receiver, 7, 8])
                .unwrap();
            assert_eq!(system.profiler.send_count.load(Ordering::Relaxed), 1);
            let stats = system.stats();
            assert_eq!(stats.outbound_logical_avatar_sends, u64::from(extended));
            assert_eq!(stats.outbound_messages, u64::from(extended));
            assert_eq!(stats.outbound_batches, u64::from(extended));
        }
        transport.shutdown();
    }

    #[test]
    fn fixed_mtu_batch_filter_keeps_valid_sends_and_retries_dropped_keyframe() {
        let system = AvatarSyncSystem::new(receiver_build_test_config());
        let sender = 7;
        let receiver = 9;
        system.register_player(sender);
        system.register_player(8);
        system.register_player(receiver);
        let sender_incarnation = system.live_players.read()[&sender];
        let row = Arc::clone(system.tracking.entry(receiver).or_default().value());
        row.lock()
            .senders
            .get_or_insert_with(sender, 2, || ReceiverTracking {
                incarnation: sender_incarnation,
                last_seen_generation: 12,
                last_sent_ms: 34,
                late_ms: 0,
                cached_quality_index: 3,
                cached_interval_byte: 4,
                cached_interval_ms: 56,
                baseline_keyframe_generation: 11,
                baseline_quality: 3,
            });

        let oversized = Bytes::from(vec![0; 1_199]);
        let valid = Bytes::from(vec![0; 1_120]);
        let mut batch = OutboundAvatarBatch {
            receiver,
            sends: vec![
                OutboundAvatarSend::Borrowed {
                    sender_id: Some(sender),
                    channel: channels::PLAYER_AVATAR_HIGH,
                    payload: &oversized,
                    patch: None,
                },
                OutboundAvatarSend::Borrowed {
                    sender_id: Some(8),
                    channel: channels::PLAYER_AVATAR_HIGH,
                    payload: &valid,
                    patch: None,
                },
            ],
            diagnostic_items: vec![(sender, 3, false), (8, 3, false)],
            logical_sends: 2,
            plan: None,
        };
        filter_fixed_mtu_oversized_sends(&system, &mut batch, 1_200);
        assert_eq!(batch.sends.len(), 2);
        filter_fixed_mtu_oversized_sends(&system, &mut batch, 1_198);

        assert_eq!(batch.sends.len(), 1);
        assert_eq!(batch.sends[0].payload().len(), 1_120);
        assert_eq!(batch.logical_sends, 1);
        assert_eq!(batch.diagnostic_items, vec![(8, 3, false)]);
        let tracking = row.lock();
        let retry = tracking.senders.get(&sender).unwrap();
        assert_eq!(retry.last_seen_generation, 0);
        assert_eq!(retry.last_sent_ms, 0);
        assert_eq!(retry.baseline_keyframe_generation, 0);
        assert_eq!(retry.baseline_quality, u8::MAX);
    }

    #[test]
    fn slice_target_changes_only_after_active_cycle_completes() {
        let finished_at = Instant::now();
        let mut config = receiver_build_test_config();
        config.min_receiver_slices = 1;
        config.max_receiver_slices = 32;
        config.tick_budget_ms = 3.0;
        config.receiver_cycle_budget_ms = 180.0;
        let system = AvatarSyncSystem::new(config.clone());
        system.slice_state.lock().cycle = Some(ReceiverCycle {
            roster: (0..17).map(|id| (id, id as u64 + 1)).collect(),
            cursor: 1,
            slice_count: 1,
            started_at: finished_at,
        });

        for _ in 0..10 {
            system.adapt_slice_count(1_000, &config, finished_at);
        }
        {
            let state = system.slice_state.lock();
            assert_eq!(state.slice_count, 1);
            assert_eq!(state.cycle.as_ref().unwrap().slice_count, 1);
        }

        system.slice_state.lock().cycle.as_mut().unwrap().cursor = 17;
        system.adapt_slice_count(4_000, &config, finished_at);
        let state = system.slice_state.lock();
        assert_eq!(state.slice_count, 2);
        assert_eq!(state.cycle.as_ref().unwrap().slice_count, 1);
    }

    #[test]
    fn identity_cycle_visits_stable_roster_once_across_slice_changes() {
        for receiver_count in [2, 17, 100, 1_500] {
            let mut visits = vec![0_u8; receiver_count];
            for slices in [32, 31, 7, 1, 32, 2] {
                let roster = (0..receiver_count)
                    .map(|id| (id as PeerId, id as u64 + 1))
                    .collect::<Vec<_>>();
                let mut cycle = ReceiverCycle {
                    roster,
                    cursor: 0,
                    slice_count: slices,
                    started_at: Instant::now(),
                };
                let current = generation_map(
                    &(0..receiver_count)
                        .map(|id| (id as PeerId, id as u64 + 1))
                        .collect::<Vec<_>>(),
                );
                while cycle.cursor < cycle.roster.len() {
                    for index in select_receiver_cycle_indices(&mut cycle, &current) {
                        visits[index] += 1;
                    }
                }
                assert!(visits.iter().all(|count| *count == 1));
                visits.fill(0);
            }
        }
    }

    #[test]
    fn identity_cycle_skips_departures_and_reused_ids_then_admits_joins_next_cycle() {
        let mut cycle = ReceiverCycle {
            roster: vec![(10, 1), (20, 2), (30, 3), (40, 4)],
            cursor: 0,
            slice_count: 2,
            started_at: Instant::now(),
        };
        let first = generation_map(&[(30, 3), (10, 1), (20, 99), (50, 5)]);
        assert_eq!(select_receiver_cycle_indices(&mut cycle, &first), vec![1]);
        assert_eq!(cycle.cursor, 2);
        // The same ID with a new incarnation is a replacement; new ID 50 waits for
        // the next cycle, and remaining old-roster peers are still progressed.
        let reordered = generation_map(&[(40, 4), (20, 99), (30, 3), (50, 5)]);
        assert_eq!(
            select_receiver_cycle_indices(&mut cycle, &reordered),
            vec![2, 0]
        );
        assert_eq!(cycle.cursor, 4);
        assert_eq!(cycle.slice_count, 2);

        let next = ReceiverCycle {
            roster: vec![(40, 4), (20, 99), (30, 3), (50, 5)],
            cursor: 0,
            slice_count: 3,
            started_at: Instant::now(),
        };
        assert_eq!(
            receiver_cycle_length(next.roster.len(), next.slice_count),
            2
        );
        assert_eq!(receiver_cycle_bounds(0, 32, 0), (0, 0));
        assert_eq!(receiver_cycle_bounds(1, 32, 0), (0, 1));
    }

    #[test]
    fn current_snapshot_order_resolves_latest_pose_for_same_incarnation() {
        let mut cycle = ReceiverCycle {
            roster: vec![(10, 1), (20, 2)],
            cursor: 0,
            slice_count: 1,
            started_at: Instant::now(),
        };
        // The map index addresses this tick's current snapshot, whose position data
        // changed since roster creation; cycle entries retain identity, never poses.
        let current_positions = [[20.0, 0.0, 0.0], [10.0, 0.0, 0.0]];
        let reordered = generation_map(&[(20, 2), (10, 1)]);
        let selected = select_receiver_cycle_indices(&mut cycle, &reordered);
        assert_eq!(selected, vec![1, 0]);
        assert_eq!(
            selected
                .iter()
                .map(|index| current_positions[*index])
                .collect::<Vec<_>>(),
            vec![[10.0, 0.0, 0.0], [20.0, 0.0, 0.0]]
        );
    }

    #[test]
    fn sustained_churn_does_not_reset_a_surviving_tail_peer() {
        let tail = 1499;
        let mut cycle = ReceiverCycle {
            roster: (0..=tail).map(|id| (id as PeerId, id as u64 + 1)).collect(),
            cursor: 0,
            slice_count: 32,
            started_at: Instant::now(),
        };
        let mut selected_tail = false;
        let mut joins = 0_u16;
        while cycle.cursor < cycle.roster.len() {
            let tick = cycle.cursor;
            let mut current = vec![(tail as PeerId, (0, tail as u64 + 1))];
            // Vary the lookup order and add IDs every selection window while keeping
            // the old-roster tail continuously authenticated.
            for id in tick..tick + 8 {
                if id < tail {
                    current.push((id as PeerId, (current.len(), id as u64 + 1)));
                }
            }
            joins = joins.wrapping_add(1);
            current.push((joins.wrapping_add(2_000), (current.len(), u64::from(joins))));
            let map = current.into_iter().collect::<PeerIdMap<_>>();
            let selected = select_receiver_cycle_indices(&mut cycle, &map);
            if selected.contains(&0) {
                selected_tail = true;
            }
        }
        assert!(
            selected_tail,
            "the roster tail must receive its turn within one cycle"
        );
    }

    #[test]
    fn effective_receiver_cycle_length_uses_ceil_geometry() {
        assert_eq!(receiver_cycle_length(0, 32), 0);
        assert_eq!(receiver_cycle_length(1, 32), 1);
        assert_eq!(receiver_cycle_length(17, 32), 17);
        assert_eq!(receiver_cycle_length(100, 32), 25);
        assert_eq!(receiver_cycle_length(1_500, 31), 31);
        assert_eq!(receiver_cycle_length(1_500, 32), 32);
        assert_eq!(receiver_cycle_length(1_500, 33), 33);

        for (count, slices, cycle_ms) in [
            (17, 32, 68),
            (100, 32, 100),
            (1_500, 31, 124),
            (1_500, 32, 128),
        ] {
            let cycle = receiver_cycle_length(count, slices);
            let encoded = advertised_interval_byte(0, 0, cycle, 4, 50);
            assert_eq!(channels::decode_avatar_interval_ms(encoded, 50), cycle_ms);
        }
    }

    #[test]
    fn advertised_interval_accounts_for_receiver_slicing() {
        let base_interval_ms = 50;
        let cached_interval_byte = channels::encode_avatar_interval_byte(50, base_interval_ms);
        let cached_interval_ms =
            channels::decode_avatar_interval_ms(cached_interval_byte, base_interval_ms) as u64;

        assert_eq!(
            advertised_interval_byte(
                cached_interval_byte,
                cached_interval_ms,
                1,
                AVATAR_TICK_INTERVAL_MS,
                base_interval_ms as u64,
            ),
            cached_interval_byte
        );

        let sliced = advertised_interval_byte(
            cached_interval_byte,
            cached_interval_ms,
            32,
            AVATAR_TICK_INTERVAL_MS,
            base_interval_ms as u64,
        );
        assert_eq!(
            channels::decode_avatar_interval_ms(sliced, base_interval_ms),
            (AVATAR_TICK_INTERVAL_MS * 32) as i32
        );

        let distant_byte = channels::encode_avatar_interval_byte(500, base_interval_ms);
        let distant_ms = channels::decode_avatar_interval_ms(distant_byte, base_interval_ms) as u64;
        assert_eq!(
            advertised_interval_byte(
                distant_byte,
                distant_ms,
                32,
                AVATAR_TICK_INTERVAL_MS,
                base_interval_ms as u64,
            ),
            distant_byte
        );

        let overloaded = advertised_interval_byte(
            cached_interval_byte,
            cached_interval_ms,
            32,
            10,
            base_interval_ms as u64,
        );
        assert!(channels::decode_avatar_interval_ms(overloaded, base_interval_ms) >= 320);
    }

    #[test]
    fn bundle_decoder_accepts_encoded_sync_items() {
        let items = vec![AvatarBundleItem {
            original_channel: channels::PLAYER_AVATAR_HIGH,
            payload: vec![1, 2, 3],
        }];
        let encoded = encode_avatar_bundle(&items).unwrap();
        assert_eq!(decode_avatar_bundle(&encoded).unwrap(), items);
    }

    #[test]
    fn sender_tracking_fast_seen_stays_synced_across_resets_growth_and_reclaim() {
        let mut senders = SenderTracking::default();
        let init = |incarnation, gen| ReceiverTracking {
            incarnation,
            last_seen_generation: gen,
            last_sent_ms: 100,
            late_ms: 0,
            cached_quality_index: 3,
            cached_interval_byte: 0,
            cached_interval_ms: 50,
            baseline_keyframe_generation: gen,
            baseline_quality: 3,
        };
        // Dense path
        senders.get_or_insert_with(2, 8, || init(1, 10));
        assert!(senders.fast_seen_up_to(2, 10));
        assert!(!senders.fast_seen_up_to(2, 11));

        // Reset single sender baseline (e.g. keyframe request / bypass toggle)
        senders.reset_sender_baseline(2, 999); // mismatched incarnation ignored
        assert!(senders.fast_seen_up_to(2, 10));
        senders.reset_sender_baseline(2, 1);
        assert!(!senders.fast_seen_up_to(2, 10));
        assert_eq!(senders.get(&2).unwrap().last_seen_generation, 0);

        // Sparse-to-dense migration preserves fast_seen mirror
        senders.get_or_insert_with(100, 2, || init(2, 42));
        assert!(!senders.fast_seen_up_to(100, 42)); // still sparse
        senders.get_or_insert_with(101, 100, || init(3, 55));
        assert!(senders.fast_seen_up_to(100, 42));
        assert!(!senders.fast_seen_up_to(100, 43));

        // Removal clears fast_seen mirror
        senders.remove(&100);
        assert!(!senders.fast_seen_up_to(100, 1));

        // Global reset clears all mirrors
        assert!(senders.fast_seen_up_to(101, 55));
        senders.reset_all_baselines();
        assert!(!senders.fast_seen_up_to(101, 1));

        // Shrink preserves remaining live entries
        senders
            .get_or_insert_with(2, 8, || unreachable!())
            .record_send(77, 1234, 2);
        assert_eq!(senders.get(&2).unwrap().last_seen_generation, 77);
        senders.shrink_to_fit();
        assert!(senders.fast_seen_up_to(2, 77));
    }

    #[test]
    fn peers_are_colocated_distinguishes_dense_spread_and_non_finite() {
        let config = receiver_build_test_config();
        let make_peer = |id: PeerId, pos: [f32; 3]| {
            let system = AvatarSyncSystem::new(config.clone());
            system.register_player(id);
            let mut payload = vec![0u8; 1 + BitQuality::High.payload_len()];
            payload[0] = 1;
            system
                .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
            system.process_pending_updates(&config);
            let mut state = (*system.states.get(&id).unwrap().value().clone()).clone();
            state.position = pos;
            (id, Arc::new(state))
        };
        let colocated = vec![make_peer(0, [0.0, 0.0, 0.0]), make_peer(1, [1.0, 0.0, 0.0])];
        assert!(peers_are_colocated(&colocated, 100.0));
        let spread = vec![
            make_peer(0, [0.0, 0.0, 0.0]),
            make_peer(1, [20.0, 0.0, 0.0]),
        ];
        assert!(!peers_are_colocated(&spread, 100.0));
        let non_finite = vec![
            make_peer(0, [f32::NAN, 0.0, 0.0]),
            make_peer(1, [0.0, 0.0, 0.0]),
        ];
        assert!(!peers_are_colocated(&non_finite, 100.0));
    }
}
