//! Avatar ingestion, receiver scheduling, frame selection and transport flush.
//!
//! A tick borrows one sorted snapshot of immutable frames. Receiver rows are
//! independently locked, and membership is checked again after encoding so a
//! replacement player cannot inherit another session's frames or baselines.

mod bundle_codec;
mod bundling;
mod frames;
mod runtime;
mod send_workers;
mod slicing;
mod telemetry;
mod tracking;

use self::bundling::{
    bundle_wire_budget, emit_greedy_avatar_bundles, peers_are_colocated, AvatarBundleCache,
    BundleAvatarSend, AVATAR_BUNDLE_INITIAL_RATIO, AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
    RECEIVER_COHORT_SIZE,
};
use self::frames::{
    bit_quality_from_index, BytePool, PendingPoses, PlayerAvatarState, PreSerializedDelta,
    PreSerializedQuality,
};
use self::runtime::AvatarRuntimeConfig;
pub use self::runtime::AvatarSyncConfig;
pub(crate) use self::runtime::DEFAULT_RECEIVER_FLUSH_LANES;
pub use self::send_workers::{SendWorkerStats, WORKERS_PER_SOCKET};
use self::slicing::{
    advertised_interval_byte, SliceState, AVATAR_TICK_INTERVAL_MS, MAX_SLICE_COUNT,
};
pub(crate) use self::slicing::{
    DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS, DEFAULT_AVATAR_TICK_BUDGET_MS,
};
use self::telemetry::{AvatarSyncCounters, AvatarSyncDiagnostics, BsrPhase, BsrProfiler};
pub use self::telemetry::{AvatarSyncStats, BsrProfilerSnapshot};
use self::tracking::{SenderTracking, TrackingRow};
use anyhow::Result;
use basis_protocol::{avatar::BitQuality, channels};
use basis_transport::{PeerId, TransportHandle, UnreliablePacket};
use bytes::Bytes;
use dashmap::DashMap;
use rayon::prelude::*;
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock,
    },
    thread,
    time::{Duration, Instant},
};
use tracing::warn;

use crate::gpu_distance::{
    distance_sq_position, DistanceOffload, DistancePeer, DistanceRow, OffloadSettings,
    ReductionPolicy,
};
use crate::p2p::pack_pair;

const RECEIVER_BUILD_MIN_BATCH: usize = 4;
const RECEIVER_FLUSH_MIN_BATCH: usize = 8;
const TICK_SPIN_RESERVE_MICROS: u64 = 100;
const NO_RECEIVER_BASELINE: u64 = u64::MAX;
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
type ReceiverGroup<'a> = (basis_transport::PeerSession, OutboundAvatarBatch<'a>);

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
                    self.cache.prefer_full_poses(
                        self.peers,
                        self.config,
                        self.now_ms,
                        quality,
                        has_extras,
                        &self.system.payload_pool,
                        &self.system.profiler,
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
        let tracking = entry.tracking();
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
        if let Some(baseline) = choice.baseline_after {
            entry.record_baseline(baseline, quality);
        }
        let tracking = entry.tracking();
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
            .is_some_and(|diagnostics| diagnostics.observer_id() == Some(target.id));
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
                slice_state: parking_lot::Mutex::default(),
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
        self.slice_state.lock().clamp_to(&config);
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
                pending.release(&self.payload_pool);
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
            self.slice_state.lock().reset_cycle();
            self.payload_pool.reclaim_idle_capacity();
        }
        for row in self.tracking_rows() {
            row.lock().senders.shrink_to_fit();
        }
    }

    pub fn player_position(&self, peer_id: PeerId) -> Option<[f32; 3]> {
        self.states.get(&peer_id).map(|state| state.position)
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
                self.counters.record_tick(tick_micros);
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
        let bundle_cache =
            AvatarBundleCache::for_tick(runtime_config.codec_for_tick(large_room), large_room);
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
        self.record_build(&receiver_groups, build_micros, collect_extended_metrics);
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
        self.record_flush(flush_micros, collect_extended_metrics);
        let tick_elapsed = tick_start.elapsed();
        let tick_micros = tick_elapsed.as_micros() as u64;
        if collect_extended_metrics {
            self.counters.record_tick(tick_micros);
        }
        self.profiler.add_tick(messages_processed as u64);
        self.adapt_slice_count(tick_micros, config, Instant::now());
        self.profiler.try_capture_window();
        flush_result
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
                let id = d.observer_id()?;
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
                system.counters.record_sendmmsg_datagrams(batched);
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

#[cfg(test)]
mod tests;
