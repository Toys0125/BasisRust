//! Avatar ingestion, receiver scheduling, frame selection and transport flush.
//!
//! A tick borrows one sorted snapshot of immutable frames. Receiver rows are
//! independently locked, and membership is checked again after encoding so a
//! replacement player cannot inherit another session's frames or baselines.

mod bundle_codec;
mod bundling;
mod flush;
mod frames;
mod receiver;
mod runtime;
mod send_workers;
mod slicing;
mod telemetry;
mod tracking;

use self::bundling::{peers_are_colocated, AvatarBundleCache, AVATAR_BUNDLE_WIRE_BUDGET_BYTES};
use self::flush::flush_receiver_groups_parallel;
use self::frames::{BytePool, PendingPoses, PlayerAvatarState};
#[cfg(test)]
use self::receiver::ReceiverBuildScratch;
use self::receiver::{CohortPlan, ReceiverBuildCtx, SenderTemplates};
use self::runtime::AvatarRuntimeConfig;
pub use self::runtime::AvatarSyncConfig;
pub(crate) use self::runtime::DEFAULT_RECEIVER_FLUSH_LANES;
pub use self::send_workers::{SendWorkerStats, WORKERS_PER_SOCKET};
use self::slicing::{SliceState, MAX_SLICE_COUNT};
pub(crate) use self::slicing::{
    DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS, DEFAULT_AVATAR_TICK_BUDGET_MS,
};
use self::telemetry::{AvatarSyncCounters, AvatarSyncDiagnostics, BsrPhase, BsrProfiler};
pub use self::telemetry::{AvatarSyncStats, BsrProfilerSnapshot};
use self::tracking::TrackingRow;
use anyhow::Result;
use basis_transport::{PeerId, TransportHandle, UnreliablePacket};
use bytes::Bytes;
use dashmap::DashMap;
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tracing::warn;

use crate::gpu_distance::{DistanceOffload, DistancePeer, OffloadSettings, ReductionPolicy};

const TICK_SPIN_RESERVE_MICROS: u64 = 100;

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
        let policy = reduction_policy(config);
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
                policy,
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
            policy,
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
        let (jobs, receiver_groups) = ctx.build_groups(
            transport,
            &receiver_plan.receivers,
            workers,
            |id, incarnation| {
                distance_bucket.as_ref()?.row(
                    &DistancePeer {
                        id,
                        incarnation,
                        position: [0.0; 4],
                    },
                    &gpu_sender_indices,
                )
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
