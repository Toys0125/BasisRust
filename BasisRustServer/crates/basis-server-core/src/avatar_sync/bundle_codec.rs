use super::{send_workers::SendWorkers, AvatarSyncConfig, AVATAR_BUNDLE_WIRE_BUDGET_BYTES};
use anyhow::Result;
use basis_protocol::avatar::{
    try_encode_avatar_bundle_slices_with_compression, AvatarBundleCompression, AvatarBundleSlice,
    EncodedAvatarBundle,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};

// Snapshot configuration and its controllers together. An in-flight tick
// cannot feed stale measurements into a newly configured controller.
#[derive(Debug, Clone)]
pub(super) struct AvatarRuntimeConfig {
    pub(super) settings: AvatarSyncConfig,
    pub(super) workers: Arc<parking_lot::Mutex<SendWorkers>>,
    advisor: Arc<AdaptiveBundleCodec>,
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
            || old.spatial_cull_enabled != settings.spatial_cull_enabled
        {
            self.advisor = Arc::default();
        }
        self.settings = settings;
    }

    pub(super) fn codec_for_tick(&self, large_room: bool) -> TickBundleCodec {
        if !large_room || !self.settings.enable_bundle_zstd {
            return TickBundleCodec::default();
        }
        let (prefer_zstd, ticket) = self.advisor.begin_tick();
        TickBundleCodec {
            prefer_zstd,
            sample_owner: ticket.then(|| self.advisor.clone()),
            sample_ticket: AtomicBool::new(ticket),
        }
    }
}

pub(super) struct TickBundleCodec {
    prefer_zstd: bool,
    sample_owner: Option<Arc<AdaptiveBundleCodec>>,
    sample_ticket: AtomicBool,
}

impl Default for TickBundleCodec {
    fn default() -> Self {
        Self {
            prefer_zstd: true,
            sample_owner: None,
            sample_ticket: AtomicBool::new(false),
        }
    }
}

impl TickBundleCodec {
    pub(super) fn selected_codec(
        &self,
        config: &AvatarSyncConfig,
        delta_only: bool,
    ) -> AvatarBundleCompression {
        if !self.prefer_zstd {
            AvatarBundleCompression::Lz4
        } else {
            avatar_bundle_codec(config, delta_only)
        }
    }

    pub(super) fn encode(
        &self,
        slices: &[AvatarBundleSlice<'_>],
        compression: AvatarBundleCompression,
        config: &AvatarSyncConfig,
        delta_only: bool,
        first_range: bool,
        wire_budget: usize,
    ) -> Result<EncodedAvatarBundle> {
        let zstd_is_permitted =
            config.enable_bundle_zstd && (!delta_only || config.bundle_zstd_delta_bundles);
        let sampling = if first_range && zstd_is_permitted && slices.len() >= CODEC_SAMPLE_MIN_ITEMS
        {
            self.sample_owner.as_deref()
        } else {
            None
        };
        if let Some(advisor) = sampling.filter(|_| {
            self.sample_ticket.load(Ordering::Relaxed)
                && codec_sample_is_bounded(slices)
                && self.sample_ticket.swap(false, Ordering::Relaxed)
        }) {
            let started = Instant::now();
            let selected = try_encode_avatar_bundle_slices_with_compression(slices, compression)?;
            let selected_us = started.elapsed().as_micros().min(u64::MAX as u128) as u64;
            let alternate = match compression {
                AvatarBundleCompression::Lz4 => AvatarBundleCompression::ZstdDictionary {
                    level: config.bundle_zstd_level,
                },
                AvatarBundleCompression::ZstdDictionary { .. } => AvatarBundleCompression::Lz4,
            };
            let alternate_started = Instant::now();
            if let Ok(other) = try_encode_avatar_bundle_slices_with_compression(slices, alternate) {
                let alternate_us = alternate_started
                    .elapsed()
                    .as_micros()
                    .min(u64::MAX as u128) as u64;
                let (lz4_bytes, lz4_us, zstd_bytes, zstd_us) = match compression {
                    AvatarBundleCompression::Lz4 => (
                        selected.bytes.len(),
                        selected_us,
                        other.bytes.len(),
                        alternate_us,
                    ),
                    AvatarBundleCompression::ZstdDictionary { .. } => (
                        other.bytes.len(),
                        alternate_us,
                        selected.bytes.len(),
                        selected_us,
                    ),
                };
                if codec_sample_fits_wire_budget(lz4_bytes, zstd_bytes, wire_budget) {
                    advisor.observe(lz4_bytes, lz4_us, zstd_bytes, zstd_us);
                }
            }
            return Ok(selected);
        }
        try_encode_avatar_bundle_slices_with_compression(slices, compression)
    }
}

pub(super) fn avatar_bundle_codec(
    config: &AvatarSyncConfig,
    delta_only: bool,
) -> AvatarBundleCompression {
    if config.enable_bundle_zstd && (!delta_only || config.bundle_zstd_delta_bundles) {
        AvatarBundleCompression::ZstdDictionary {
            level: config.bundle_zstd_level,
        }
    } else {
        AvatarBundleCompression::Lz4
    }
}

// Sparse paired measurements from real, emit-eligible bundles. One candidate at most every
// eight eligible mixed-cohort ticks, shared across all receiver workers in that tick.
const CODEC_SAMPLE_TICK_MASK: u64 = 7;
const CODEC_SAMPLE_MIN_ITEMS: usize = 8;
const CODEC_SAMPLE_MAX_ITEMS: usize = 32;
const CODEC_SAMPLE_MIN_RAW_BYTES: usize = 512;
const CODEC_SAMPLE_MAX_RAW_BYTES: usize = 16 * 1024;
const CODEC_SAMPLE_MIN_SAVING_BYTES: u64 = 48;
const CODEC_SAMPLE_MIN_SAVING_PERCENT: u64 = 8;
const CODEC_SAMPLE_BYTES_PER_EXTRA_MICROSECOND: u64 = 16;
const CODEC_SAMPLE_DECISIONS: u8 = 4;

#[derive(Debug, Default)]
struct CodecSampleWindow {
    count: u8,
    zstd_saved_bytes: i128,
    required_saved_bytes: u64,
}

#[derive(Debug)]
struct AdaptiveBundleCodec {
    ticks: AtomicU64,
    prefer_zstd: AtomicBool,
    samples: parking_lot::Mutex<CodecSampleWindow>,
}

impl Default for AdaptiveBundleCodec {
    fn default() -> Self {
        Self {
            ticks: AtomicU64::new(0),
            prefer_zstd: AtomicBool::new(true),
            samples: parking_lot::Mutex::new(CodecSampleWindow::default()),
        }
    }
}

impl AdaptiveBundleCodec {
    fn begin_tick(&self) -> (bool, bool) {
        let tick = self.ticks.fetch_add(1, Ordering::Relaxed);
        (
            self.prefer_zstd.load(Ordering::Relaxed),
            tick & CODEC_SAMPLE_TICK_MASK == 0,
        )
    }

    fn observe(&self, lz4_bytes: usize, lz4_us: u64, zstd_bytes: usize, zstd_us: u64) {
        let saved = lz4_bytes as i128 - zstd_bytes as i128;
        let extra_us = zstd_us.saturating_sub(lz4_us);
        let required = required_zstd_saving(lz4_bytes as u64, extra_us);
        let mut window = self.samples.lock();
        window.count += 1;
        window.zstd_saved_bytes = window.zstd_saved_bytes.saturating_add(saved);
        window.required_saved_bytes = window.required_saved_bytes.saturating_add(required);
        if window.count >= CODEC_SAMPLE_DECISIONS {
            self.prefer_zstd.store(
                window.zstd_saved_bytes >= window.required_saved_bytes as i128,
                Ordering::Relaxed,
            );
            *window = CodecSampleWindow::default();
        }
    }
}

fn required_zstd_saving(lz4_bytes: u64, extra_us: u64) -> u64 {
    CODEC_SAMPLE_MIN_SAVING_BYTES
        .max(lz4_bytes.saturating_mul(CODEC_SAMPLE_MIN_SAVING_PERCENT) / 100)
        .max(extra_us.saturating_mul(CODEC_SAMPLE_BYTES_PER_EXTRA_MICROSECOND))
}

fn codec_sample_fits_wire_budget(lz4_bytes: usize, zstd_bytes: usize, wire_budget: usize) -> bool {
    lz4_bytes <= wire_budget || zstd_bytes <= wire_budget
}

fn codec_sample_is_bounded(slices: &[AvatarBundleSlice<'_>]) -> bool {
    if !(CODEC_SAMPLE_MIN_ITEMS..=CODEC_SAMPLE_MAX_ITEMS).contains(&slices.len()) {
        return false;
    }
    let mut raw_bytes = 0usize;
    for slice in slices {
        if slice.payload.len() > AVATAR_BUNDLE_WIRE_BUDGET_BYTES {
            return false;
        }
        raw_bytes = raw_bytes.saturating_add(slice.payload.len());
    }
    (CODEC_SAMPLE_MIN_RAW_BYTES..=CODEC_SAMPLE_MAX_RAW_BYTES).contains(&raw_bytes)
}

#[cfg(test)]
mod tests {
    use super::{
        codec_sample_fits_wire_budget, codec_sample_is_bounded, AdaptiveBundleCodec,
        AvatarRuntimeConfig, CODEC_SAMPLE_DECISIONS,
    };
    use crate::avatar_sync::{
        tests::receiver_build_test_config, AvatarSyncSystem, AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
    };
    use basis_protocol::{
        avatar::{AvatarBundleCompression, AvatarBundleSlice},
        channels,
    };
    use std::sync::{atomic::Ordering, Arc};

    #[test]
    fn codec_advice_is_per_world_and_rotates_after_codec_changes() {
        let mut settings = receiver_build_test_config();
        settings.enable_bundle_zstd = true;
        let one = AvatarSyncSystem::new(settings.clone());
        let two = AvatarSyncSystem::new(settings.clone());
        let before = one.config.read().advisor.clone();
        for tick in 0..24 {
            assert_eq!(before.begin_tick().1, tick % 8 == 0);
        }
        for _ in 0..CODEC_SAMPLE_DECISIONS {
            before.observe(1000, 20, 995, 30);
        }
        assert!(!before.begin_tick().0);
        assert!(two.config.read().advisor.begin_tick().0);
        let mut unrelated = settings.clone();
        unrelated.receiver_cycle_budget_ms += 1.0;
        one.update_config(unrelated);
        assert!(Arc::ptr_eq(&before, &one.config.read().advisor));
        settings.bundle_zstd_level += 1;
        one.update_config(settings);
        let after = one.config.read().advisor.clone();
        assert!(!Arc::ptr_eq(&before, &after));
        assert!(after.begin_tick().0);
        for _ in 0..CODEC_SAMPLE_DECISIONS {
            after.observe(1000, 20, 995, 30);
        }
        assert!(!after.begin_tick().0);
        for _ in 0..CODEC_SAMPLE_DECISIONS {
            after.observe(1000, 20, 500, 21);
        }
        assert!(after.begin_tick().0);
    }

    #[test]
    fn bundle_codec_advice_respects_room_size_and_configuration() {
        let mut config = receiver_build_test_config();
        config.enable_bundle_zstd = true;
        config.bundle_zstd_delta_bundles = false;
        let mut runtime = AvatarRuntimeConfig::new(config.clone());
        runtime.advisor.prefer_zstd.store(false, Ordering::Relaxed);
        let codec = runtime.codec_for_tick(false);
        assert!(matches!(
            codec.selected_codec(&config, false),
            AvatarBundleCompression::ZstdDictionary { .. }
        ));
        let codec = runtime.codec_for_tick(true);
        assert!(matches!(
            codec.selected_codec(&config, false),
            AvatarBundleCompression::Lz4
        ));
        runtime.advisor.prefer_zstd.store(true, Ordering::Relaxed);
        let codec = runtime.codec_for_tick(true);
        assert!(matches!(
            codec.selected_codec(&config, true),
            AvatarBundleCompression::Lz4
        ));
        config.enable_bundle_zstd = false;
        runtime.replace(config.clone());
        let codec = runtime.codec_for_tick(true);
        assert!(matches!(
            codec.selected_codec(&config, false),
            AvatarBundleCompression::Lz4
        ));
        assert!(codec.sample_owner.is_none());
    }

    #[test]
    fn adaptive_bundle_codec_threshold_prefers_lz4_for_small_or_costly_savings() {
        for (lz4, zstd, lz4_us, zstd_us, expected) in [
            (1_000, 970, 20, 24, false),
            (1_000, 800, 20, 40, false),
            (1_000, 800, 20, 22, true),
            (1_000, 1_010, 20, 21, false),
        ] {
            let advisor = AdaptiveBundleCodec::default();
            for _ in 0..CODEC_SAMPLE_DECISIONS {
                advisor.observe(lz4, lz4_us, zstd, zstd_us);
            }
            assert_eq!(advisor.begin_tick().0, expected);
        }
    }

    #[test]
    fn adaptive_bundle_codec_uses_net_savings_across_its_window() {
        let advisor = AdaptiveBundleCodec::default();
        for zstd in [100, 600, 600, 600] {
            advisor.observe(400, 10, zstd, 10);
        }
        assert!(!advisor.begin_tick().0);
    }

    #[test]
    fn codec_sampling_requires_at_least_one_sendable_encoding() {
        assert!(!codec_sample_fits_wire_budget(1_201, 1_301, 1_200));
        assert!(codec_sample_fits_wire_budget(1_201, 1_100, 1_200));
        assert!(codec_sample_fits_wire_budget(1_100, 1_301, 1_200));
    }

    #[test]
    fn adaptive_bundle_codec_samples_only_bounded_realistic_bundles() {
        let payloads: Vec<_> = (0..8).map(|_| vec![7u8; 80]).collect();
        let slices: Vec<_> = payloads
            .iter()
            .map(|payload| AvatarBundleSlice {
                original_channel: channels::PLAYER_AVATAR_HIGH,
                payload,
                interval_patch: None,
            })
            .collect();
        assert!(codec_sample_is_bounded(&slices));
        assert!(!codec_sample_is_bounded(&slices[..7]));
        let large = vec![0u8; AVATAR_BUNDLE_WIRE_BUDGET_BYTES + 1];
        let oversized = vec![
            AvatarBundleSlice {
                original_channel: channels::PLAYER_AVATAR_HIGH,
                payload: &large,
                interval_patch: None,
            };
            8
        ];
        assert!(!codec_sample_is_bounded(&oversized));
    }
}
