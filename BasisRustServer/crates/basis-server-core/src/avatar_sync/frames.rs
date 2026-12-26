//! Pending inbound poses, immutable sender generations and their lazy wire encodings.

use super::{AvatarSyncConfig, AvatarSyncSystem, BsrPhase, BsrProfiler};
use anyhow::Result;
use basis_protocol::{
    avatar::{read_position, repack_high_to_lower_into, BitQuality},
    avatar_delta::build_delta_into,
    channels,
};
use basis_transport::PeerId;
use bytes::Bytes;
use rayon::prelude::*;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, Instant},
};

const SMALL_HIGH_DELTA_BYTES: usize = 40;
const SMALL_DELTA_STREAK_TO_STRETCH: u8 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PreSerializedQuality {
    pub(super) channel_small: u8,
    pub(super) channel_large: u8,
    pub(super) bytes_small: Bytes,
    pub(super) bytes_large: Bytes,
    pub(super) additional_data: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PreSerializedDelta {
    pub(super) bytes_small: Bytes,
    pub(super) bytes_large: Bytes,
}

/// Immutable source data for quality packets from one sender generation.
/// High is materialized eagerly; lower qualities are cached on their first
/// receiver request. The captured fields keep lazy work independent of later
/// config changes and pooled inbound buffers.
#[derive(Debug)]
pub(super) struct LazyQualityFrame {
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
    pub(super) fn new(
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
pub(super) struct PlayerAvatarState {
    pub(super) incarnation: u64,
    pub(super) small_id: bool,
    pub(super) position: [f32; 3],
    pub(super) generation: u64,
    pub(super) last_inbound_sequence: u8,
    pub(super) keyframe_generation: u64,
    last_keyframe: Instant,
    keyframe_stretch_shift: u8,
    small_delta_streak: u8,
    current: Arc<LazyQualityFrame>,
    keyframe: Arc<LazyQualityFrame>,
    deltas: Option<Arc<LazyDeltaFrame>>,
}

impl PlayerAvatarState {
    pub(super) fn new(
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

    pub(super) fn outbound_sequence(&self) -> u8 {
        self.current.outbound_sequence
    }

    #[inline]
    pub(super) fn current_is_keyframe(&self) -> bool {
        self.deltas.is_none()
    }

    #[inline]
    pub(super) fn current_quality(
        &self,
        quality: BitQuality,
        pool: &BytePool,
        profiler: &BsrProfiler,
    ) -> Option<&PreSerializedQuality> {
        self.current.quality(pool, profiler, quality).ok().flatten()
    }

    #[inline]
    pub(super) fn keyframe_quality(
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
    pub(super) fn delta_quality(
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

    pub(super) fn advance_frame(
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
pub(super) struct PendingPoses {
    latest: PendingAvatarUpdate,
    earlier: Vec<PendingAvatarUpdate>,
}

impl PendingPoses {
    pub(super) fn len(&self) -> usize {
        1 + self.earlier.len()
    }

    pub(super) fn release(self, pool: &BytePool) {
        for update in self.into_updates() {
            pool.put(update.payload);
        }
    }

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

#[derive(Debug, Default)]
pub(super) struct BytePool {
    shards: Vec<parking_lot::Mutex<Vec<Vec<u8>>>>,
    next_shard: AtomicU64,
}

impl BytePool {
    const SHARD_COUNT: usize = 32;
    const MAX_RETAINED_BUFFERS: usize = 4096;
    const MAX_RETAINED_CAPACITY: usize = 64 * 1024;

    pub(super) fn new() -> Self {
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

    pub(super) fn reclaim_idle_capacity(&self) {
        for shard in &self.shards {
            let mut buffers = shard.lock();
            buffers.clear();
            buffers.shrink_to_fit();
        }
    }

    fn next_index(&self) -> usize {
        self.next_shard.fetch_add(1, Ordering::Relaxed) as usize % Self::SHARD_COUNT
    }
}

impl AvatarSyncSystem {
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
            self.counters.record_inbound();
        }
        let quality = bit_quality_from_index(channels::quality_from_channel(channel));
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
        let retained_len = if channels::channel_has_additional_data(channel) {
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
                    self.counters.record_pending(dropped.is_some());
                }
                if let Some(old) = dropped {
                    self.payload_pool.put(old.payload);
                }
            }
        }
        Ok(())
    }

    #[inline]

    pub(super) fn process_pending_updates(&self, config: &AvatarSyncConfig) -> usize {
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
            let count = pending.len();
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
    let quality = bit_quality_from_index(channels::quality_from_channel(update.channel));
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

pub(super) fn bit_quality_from_index(index: u8) -> BitQuality {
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
    let channel_small = channels::player_avatar_channel_for_quality(quality as u8, has_additional);
    let channel_large =
        channels::player_avatar_large_channel_for_quality(quality as u8, has_additional);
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

#[cfg(test)]
mod tests;
