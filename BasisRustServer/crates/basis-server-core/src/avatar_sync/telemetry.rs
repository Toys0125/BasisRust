//! Avatar timing, cumulative send counts, observer diagnostics and profiler windows.

use super::{AvatarSyncSystem, PlayerAvatarState, ReceiverGroup, SendWorkerStats, TrackingRow};
use crate::gpu_distance::GpuDistanceStats;
use basis_transport::PeerId;
use dashmap::DashMap;
use std::{
    collections::HashMap,
    env,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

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
pub(super) struct AvatarSyncCounters {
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

impl AvatarSyncCounters {
    #[inline]
    pub(super) fn record_inbound(&self) {
        self.inbound_updates.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(super) fn record_pending(&self, replaced: bool) {
        let counter = if replaced {
            &self.pending_replacements
        } else {
            &self.pending_buffered
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_tick(&self, tick_micros: u64) {
        self.tick_micros.fetch_add(tick_micros, Ordering::Relaxed);
        self.tick_count.fetch_add(1, Ordering::Relaxed);
        update_max_atomic(&self.max_tick_micros, tick_micros);
    }

    #[cfg(target_os = "linux")]
    pub(super) fn record_sendmmsg_datagrams(&self, count: usize) {
        self.sendmmsg_datagrams
            .fetch_add(count as u64, Ordering::Relaxed);
    }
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
pub(super) struct AvatarSyncDiagnostics {
    observer_id: OnceLock<PeerId>,
    observer_file: Option<PathBuf>,
    start_marker: PathBuf,
    output_path: PathBuf,
    global_output_path: PathBuf,
    window_duration: Duration,
    state: parking_lot::Mutex<AvatarDiagnosticWindow>,
}

impl AvatarSyncDiagnostics {
    pub(super) fn observer_id(&self) -> Option<PeerId> {
        self.observer_id.get().copied()
    }

    pub(super) fn from_env() -> Option<Self> {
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

    pub(super) fn record_batch(
        &self,
        receiver_id: PeerId,
        items: &[(PeerId, u8, bool)],
        queue_ok: bool,
    ) {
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

    pub(super) fn maybe_emit(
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
pub(super) struct BsrProfiler {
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

    pub(super) fn new(enabled: bool) -> Self {
        let profiler = Self::default();
        profiler.enabled.store(enabled, Ordering::Relaxed);
        profiler
            .last_capture_micros
            .store(now_micros(), Ordering::Relaxed);
        profiler
    }

    pub(super) fn set_enabled(&self, enabled: bool) {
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

    pub(super) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub(super) fn add_phase_micros(&self, phase: BsrPhase, micros: u64) {
        if !self.enabled() {
            return;
        }
        phase.counter(self).fetch_add(micros, Ordering::Relaxed);
    }

    pub(super) fn add_tick(&self, messages: u64) {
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

    pub(super) fn add_pre_serializations(&self, count: u64) {
        if self.enabled() {
            self.pre_serializations.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub(super) fn add_bundle_emitted(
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

    pub(super) fn add_bundle_tail_uncompressed(&self, messages: u64) {
        if self.enabled() {
            self.bundle_tail_uncompressed
                .fetch_add(messages, Ordering::Relaxed);
        }
    }

    pub(super) fn add_bundle_retry(&self) {
        if self.enabled() {
            self.bundle_retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn add_bundle_fallback(&self) {
        if self.enabled() {
            self.bundle_fallbacks.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn latest(&self) -> Option<BsrProfilerSnapshot> {
        self.latest.read().clone()
    }

    pub(super) fn try_capture_window(&self) {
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
pub(super) enum BsrPhase {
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

impl AvatarSyncSystem {
    pub(super) fn record_build(
        &self,
        receiver_groups: &[ReceiverGroup<'_>],
        build_micros: u64,
        collect_extended_metrics: bool,
    ) {
        if collect_extended_metrics || self.profiler.enabled() {
            // Count the final, MTU-filtered batches once, off the parallel build path.
            let mut logical = 0u64;
            let mut messages = 0u64;
            for (_, batch) in receiver_groups {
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
    }

    pub(super) fn record_flush(&self, flush_micros: u64, collect_extended_metrics: bool) {
        if collect_extended_metrics {
            self.counters
                .flush_micros
                .fetch_add(flush_micros, Ordering::Relaxed);
        }
        self.profiler
            .add_phase_micros(BsrPhase::Update, flush_micros);
        self.profiler.add_phase_micros(BsrPhase::Trigger, 0);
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
            slice_count: state.active_slice_count(),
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

#[cfg(test)]
mod tests;
