//! Per-receiver frame choice, sender tracking and cohort packetization.
//!
//! Direct batches commit after local encoding. Cohort batches retain their
//! membership checkpoint until their shared packetization has finished.

use super::{
    bundling::{
        bundle_wire_budget, emit_greedy_avatar_bundles, BundleAvatarSend,
        AVATAR_BUNDLE_INITIAL_RATIO, RECEIVER_COHORT_SIZE,
    },
    flush::filter_fixed_mtu_oversized_sends,
    frames::{bit_quality_from_index, PreSerializedDelta, PreSerializedQuality},
    slicing::advertised_interval_byte,
    tracking::SenderTracking,
    AvatarBundleCache, AvatarSyncConfig, AvatarSyncSystem, BsrProfiler, BytePool,
    OutboundAvatarBatch, OutboundAvatarSend, PeerFrame, PlayerAvatarState, ReceiverGroup,
    TrackingRow,
};
use crate::{
    gpu_distance::{distance_sq_position, DistanceRow, ReductionPolicy},
    p2p::pack_pair,
};
use basis_protocol::{avatar::BitQuality, channels};
use basis_transport::{PeerId, TransportHandle};
use bytes::Bytes;
use dashmap::DashMap;
use rayon::prelude::*;
use std::sync::{atomic::Ordering, Arc, OnceLock};

const RECEIVER_BUILD_MIN_BATCH: usize = 4;

const NO_RECEIVER_BASELINE: u64 = u64::MAX;

#[derive(Debug)]
pub(super) struct CohortPlan {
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
pub(super) struct SenderTemplates<'a> {
    sender_id: PeerId,
    packets: [OnceLock<PacketTemplate<'a>>; 12],
    // Cache the complete choice, including absent packets, per quality/mode.
    choices: [[OnceLock<FrameChoice<u8>>; 3]; 4],
}

impl<'a> SenderTemplates<'a> {
    pub(super) fn for_peers(peers: &[PeerFrame]) -> Vec<Self> {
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
pub(super) struct ReceiverBuildScratch<'a> {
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

pub(super) struct LiveSenderSnapshot<'a> {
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
pub(super) struct ReceiverBuildCtx<'tick, 'frames> {
    pub(super) system: &'tick AvatarSyncSystem,
    pub(super) peers: &'frames [PeerFrame],
    pub(super) sender_generations: Option<&'tick [u64]>,
    pub(super) config: &'tick AvatarSyncConfig,
    pub(super) policy: ReductionPolicy,
    pub(super) now_ms: u64,
    pub(super) receiver_cycle: usize,
    pub(super) effective_tick_interval_ms: u64,
    pub(super) offloaded_pairs: Option<&'tick DashMap<u64, ()>>,
    pub(super) bypass_empty: bool,
    pub(super) cache: &'tick AvatarBundleCache,
    pub(super) live_snapshot: Option<&'tick LiveSenderSnapshot<'tick>>,
    pub(super) templates: Option<&'tick [SenderTemplates<'frames>]>,
}

struct PairSend<'a> {
    packet: SelectedPacket<'a>,
    quality: u8,
    interval: u8,
    delta: bool,
}

impl<'frames> ReceiverBuildCtx<'_, 'frames> {
    pub(super) fn build_groups<'distance>(
        &self,
        transport: &TransportHandle,
        receivers: &[PeerFrame],
        workers: usize,
        distance_row: impl Fn(PeerId, u64) -> Option<DistanceRow<'distance>> + Sync,
    ) -> (usize, Vec<ReceiverGroup<'frames>>) {
        let group_size = if self.templates.is_some() {
            RECEIVER_COHORT_SIZE
        } else {
            RECEIVER_BUILD_MIN_BATCH
        };
        let jobs = workers.min(receivers.len().div_ceil(group_size));
        let fixed_unreliable_limit = transport.fixed_unreliable_payload_limit();
        let receiver_groups = build_receiver_groups(
            receivers,
            group_size,
            jobs,
            |scratch: &mut ReceiverBuildScratch<'_>, receivers, out| {
                if self.templates.is_some() {
                    scratch.begin_cohort(self.peers.len());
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
                        distance_row: distance_row(*id, state.incarnation),
                    };
                    let batch = self.build(target, scratch)?;
                    Some((session, batch))
                };
                let finish = |group| self.finish_group_member(group, fixed_unreliable_limit, out);
                let batches = receivers.iter().filter_map(build);
                let Some(templates) = self.templates else {
                    batches.for_each(finish);
                    return;
                };
                let (sessions, mut rows): (Vec<_>, Vec<_>) = batches.unzip();
                if !rows.is_empty() {
                    scratch.cohort_active_indices.sort_unstable();
                    packetize_cohort(
                        &mut rows,
                        &scratch.cohort_active_indices,
                        &self.system.profiler,
                        self.config,
                        self.cache,
                        templates,
                        &mut scratch.cohort_common,
                        &mut scratch.cohort_packets,
                    );
                }
                sessions.into_iter().zip(rows).for_each(finish);
            },
        );

        (jobs, receiver_groups)
    }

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

impl AvatarSyncSystem {
    pub(super) fn live_sender_snapshot<'a>(
        &self,
        peer_states: &'a [PeerFrame],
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

#[cfg(test)]
mod tests;
