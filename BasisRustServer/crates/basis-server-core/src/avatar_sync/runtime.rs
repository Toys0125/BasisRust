//! Tuning and per-tick snapshots of settings and adaptive controllers.
use super::{
    bundle_codec::{AdaptiveBundleCodec, TickBundleCodec},
    send_workers::{SendWorkers, WORKERS_PER_SOCKET},
    MAX_SLICE_COUNT,
};
use dashmap::DashMap;
use std::sync::Arc;

pub(crate) const DEFAULT_RECEIVER_FLUSH_LANES: usize = if cfg!(windows) {
    6
} else if cfg!(target_os = "linux") {
    AvatarSyncConfig::AUTO_FLUSH_LANES
} else {
    0
};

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
    /// Zero allows all active build jobs to flush concurrently. A positive
    /// limit caps them, or use [`Self::AUTO_FLUSH_LANES`] for adaptive batching.
    pub receiver_flush_lanes: usize,
    pub sendmmsg: bool,
    pub enable_compute_offload: bool,
    pub compute_device: String,
    pub compute_distance_update_interval_ticks: u64,
    pub enable_bsr_profiling: bool,
    pub collect_extended_metrics: bool,
}

impl AvatarSyncConfig {
    /// Keep automatic selection distinct from the explicit 0..=8 settings.
    pub const AUTO_FLUSH_LANES: usize = usize::MAX;

    pub fn apply_env_tuning(self) -> Self {
        self.apply_tuning(|name| std::env::var(name).ok())
    }

    fn apply_tuning(mut self, get: impl Fn(&str) -> Option<String>) -> Self {
        let env_usize = |name: &str| get(name)?.parse::<usize>().ok();
        let env_f64 = |name: &str| get(name)?.parse::<f64>().ok();
        let env_bool = |name: &str| match get(name)?.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => None,
        };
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
        self.sendmmsg = env_bool("BASIS_AVATAR_SENDMMSG").unwrap_or(self.sendmmsg);
        if let Some(lanes) = env_usize("BASIS_AVATAR_FLUSH_LANES") {
            self.receiver_flush_lanes = lanes.min(WORKERS_PER_SOCKET);
        }
        self.enable_bsr_profiling =
            env_bool("EnableBSRProfiling").unwrap_or(self.enable_bsr_profiling);
        self
    }

    pub(super) fn flush_jobs(&self, jobs: usize, automatic: usize) -> usize {
        match self.receiver_flush_lanes {
            0 => jobs,
            Self::AUTO_FLUSH_LANES if self.sendmmsg => jobs.min(automatic),
            Self::AUTO_FLUSH_LANES => jobs.min(1),
            lanes => jobs.min(lanes).min(WORKERS_PER_SOCKET),
        }
    }
}

// Snapshot configuration and its controllers together. An in-flight tick
// cannot feed stale measurements into a newly configured controller.
#[derive(Debug, Clone)]
pub(super) struct AvatarRuntimeConfig {
    pub(super) settings: AvatarSyncConfig,
    pub(super) workers: Arc<parking_lot::Mutex<SendWorkers>>,
    pub(super) advisor: Arc<AdaptiveBundleCodec>,
    // The broker owns the live map. Snapshot its identity once so the
    // sender/receiver loop never needs a configuration lock.
    pub(super) offloaded_pairs: Arc<DashMap<u64, ()>>,
}

impl AvatarRuntimeConfig {
    fn workers(settings: &AvatarSyncConfig) -> Arc<parking_lot::Mutex<SendWorkers>> {
        Arc::new(parking_lot::Mutex::new(SendWorkers::new(
            settings.max_degree_of_parallelism,
            settings.send_phase_budget_percent,
        )))
    }

    pub(super) fn new(settings: AvatarSyncConfig) -> Self {
        Self {
            workers: Self::workers(&settings),
            settings,
            advisor: Arc::default(),
            offloaded_pairs: Arc::default(),
        }
    }

    pub(super) fn replace(&mut self, settings: AvatarSyncConfig) {
        let old = &self.settings;
        if old.max_degree_of_parallelism != settings.max_degree_of_parallelism
            || old.send_phase_budget_percent != settings.send_phase_budget_percent
        {
            self.workers = Self::workers(&settings);
        }
        if old.enable_bundle_zstd != settings.enable_bundle_zstd
            || old.bundle_zstd_level != settings.bundle_zstd_level
            || old.bundle_zstd_delta_bundles != settings.bundle_zstd_delta_bundles
            || old.enable_bundle_compression != settings.enable_bundle_compression
            || old.enable_delta_compression != settings.enable_delta_compression
        {
            self.advisor = Arc::default();
        }
        self.settings = settings;
    }

    pub(super) fn codec_for_tick(&self, large_room: bool) -> TickBundleCodec {
        if !large_room || !self.settings.enable_bundle_zstd {
            return TickBundleCodec::default();
        }
        self.advisor.for_tick()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::avatar_sync::tests::receiver_build_test_config;

    #[test]
    fn only_automatic_batched_flushes_follow_the_measured_lane_count() {
        let mut config = receiver_build_test_config();
        config.receiver_flush_lanes = AvatarSyncConfig::AUTO_FLUSH_LANES;
        let auto = config.apply_tuning(|_| None);
        assert_eq!(auto.flush_jobs(8, 3), 3);
        assert_eq!(auto.flush_jobs(2, 3), 2);
        assert_eq!(auto.flush_jobs(0, 3), 0);
        let largest = auto.clone().apply_tuning(|key| {
            (key == "BASIS_AVATAR_FLUSH_LANES").then(|| usize::MAX.to_string())
        });
        assert_eq!(largest.flush_jobs(12, 3), WORKERS_PER_SOCKET);
        let scalar = auto
            .clone()
            .apply_tuning(|key| (key == "BASIS_AVATAR_SENDMMSG").then(|| "false".into()));
        assert_eq!(scalar.flush_jobs(8, 3), 1);
        for (setting, expected) in [("0", 12), ("1", 1), ("2", 2), ("999", 8)] {
            let explicit = auto
                .clone()
                .apply_tuning(|key| (key == "BASIS_AVATAR_FLUSH_LANES").then(|| setting.into()));
            assert_eq!(explicit.flush_jobs(12, 3), expected);
        }
    }

    #[test]
    fn send_overrides_are_bounded_and_belong_to_the_tick_snapshot() {
        let defaults = receiver_build_test_config();
        let unchanged = defaults.clone().apply_tuning(|_| Some("invalid".into()));
        assert_eq!(unchanged.receiver_flush_lanes, DEFAULT_RECEIVER_FLUSH_LANES);
        assert!(unchanged.sendmmsg);
        #[cfg(target_os = "linux")]
        assert_eq!(unchanged.flush_jobs(8, 3), 3);
        #[cfg(windows)]
        assert_eq!(unchanged.flush_jobs(8, 3), 6);
        #[cfg(not(any(windows, target_os = "linux")))]
        assert_eq!(unchanged.flush_jobs(8, 3), 8);

        let tuned = defaults.clone().apply_tuning(|name| match name {
            "BASIS_AVATAR_SENDMMSG" => Some("Off".into()),
            "BASIS_AVATAR_FLUSH_LANES" => Some("999".into()),
            _ => None,
        });
        let mut runtime = AvatarRuntimeConfig::new(tuned);
        let tick = runtime.clone();
        runtime.replace(
            defaults.apply_tuning(|name| (name == "BASIS_AVATAR_FLUSH_LANES").then(|| "0".into())),
        );
        assert!(!tick.settings.sendmmsg);
        assert_eq!(tick.settings.receiver_flush_lanes, WORKERS_PER_SOCKET);
        assert_eq!(tick.settings.flush_jobs(2, 1), 2);
        assert_eq!(tick.settings.flush_jobs(100, 1), WORKERS_PER_SOCKET);
        assert!(runtime.settings.sendmmsg);
        assert_eq!(runtime.settings.flush_jobs(100, 1), 100);
        assert!(Arc::ptr_eq(&tick.workers, &runtime.workers));
        assert!(Arc::ptr_eq(&tick.advisor, &runtime.advisor));
    }
}
