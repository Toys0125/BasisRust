//! Convert server snapshots into the public health response without sampling disabled metrics.
#[cfg(test)]
mod tests;

use crate::avatar_sync::{AvatarSyncStats, SendWorkerStats};
use crate::{BsrProfilerSnapshot, ServerState};
use basis_protocol::avatar::AVATAR_BUNDLE_DICTIONARY_GENERATION;
use basis_server_health::{
    format_system_time, AppMessageMetrics, AvatarSyncMetrics, AvatarTimingMetrics,
    BsrBundleMetrics, BsrHealthMetrics, BsrLoadMetrics, BsrMsPerTickMetrics, BsrWindowMetrics,
    BsrZstdMetrics, ExtendedHealthMetrics, GpuDistanceMetrics, HealthState, HealthStatistics,
    ImageMetrics, RawUdpMetrics, ReliableMetrics, RustTransportMetrics, SendWorkerMetrics,
};
#[cfg(feature = "benchmark-validation")]
use basis_server_health::{SceneBatchMetrics, UploadBudgetMetrics};
use std::{net::SocketAddr, sync::Arc};

impl ServerState {
    /// Bind the configured health endpoint. The caller retains control of startup failure cleanup.
    pub async fn start_health_server(&self) -> anyhow::Result<SocketAddr> {
        let server = Arc::new(self.clone());
        let players = Arc::clone(&server);
        let statistics = Arc::clone(&server);
        let extended = Arc::clone(&server);
        basis_server_health::start_health_server(HealthState {
            config: Arc::clone(&self.config),
            player_count: Arc::new(move || players.player_count()),
            statistics: Arc::new(move || statistics.health_statistics()),
            extended_metrics: Arc::new(move || extended.extended_health_metrics()),
            bsr_metrics: Arc::new(move || server.bsr_health_metrics()),
        })
        .await
    }

    fn health_statistics(&self) -> HealthStatistics {
        let transport = self.transport.stats_snapshot();
        let depths = self.transport.depths_snapshot();
        HealthStatistics {
            sent: transport.raw_bytes_sent,
            recv: transport.raw_bytes_received,
            packets_sent: transport.raw_packets_sent,
            packets_recv: transport.raw_packets_received,
            dropped_unreliable: transport.raw_send_would_block,
            dropped_voice: 0,
            queue_per_peer: 0,
            voice_queue_per_peer: 0,
            transport: RustTransportMetrics {
                peers: depths.peers,
                reliable_pending: depths.reliable_pending,
                reliable_queued: depths.reliable_queued,
                pending_datagrams: depths.pending_datagrams,
                udp_send_would_block: transport.raw_send_would_block,
                non_reliable_dropped_datagrams: transport.non_reliable_dropped_datagrams,
            },
        }
    }

    fn extended_health_metrics(&self) -> ExtendedHealthMetrics {
        let transport = self.transport.stats_snapshot();
        let app = self.statistics.snapshot();
        let avatar = self.avatar_sync.stats();
        let (egress_dropped_messages, egress_dropped_bytes) = self.image_egress_dropped();
        let (cached_images, complete_images, cache_bytes) = self.image_cache_stats();
        ExtendedHealthMetrics {
            images: Some(ImageMetrics {
                egress_dropped_messages,
                egress_dropped_bytes,
                cached_images,
                complete_images,
                cache_bytes,
            }),
            #[cfg(feature = "benchmark-validation")]
            scene_batch: self.scene_relay_snapshot().map(Into::into),
            #[cfg(not(feature = "benchmark-validation"))]
            scene_batch: None,
            #[cfg(feature = "benchmark-validation")]
            upload_budget: Some(self.upload_budget_snapshot().into()),
            #[cfg(not(feature = "benchmark-validation"))]
            upload_budget: None,
            reliable: ReliableMetrics {
                pending: self.transport.pending_reliable_count(),
                queued: self.transport.queued_reliable_count(),
                window_fills: transport.reliable_window_fills,
                retransmits: transport.reliable_retransmits,
                dispatch_passes: transport.reliable_dispatch_passes,
                peers_visited: transport.reliable_peers_visited,
                acks_in: transport.reliable_acks_received,
                acks_released: transport.reliable_acks_released,
                acks_unknown_channel: transport.reliable_acks_unknown_channel,
                window_stalls: transport.reliable_window_stalls,
            },
            app_messages: AppMessageMetrics {
                inbound: app.inbound_packets,
                outbound: app.outbound_packets,
                protocol_errors: app.protocol_errors,
                avatar_received: app.avatar_received,
                avatar_coalesced: app.avatar_coalesced,
                avatar_rejected: app.avatar_rejected,
                avatar_processed: app.avatar_processed,
            },
            raw_udp: RawUdpMetrics {
                packets_in: transport.raw_packets_received,
                packets_out: transport.raw_packets_sent,
                bytes_in: transport.raw_bytes_received,
                bytes_out: transport.raw_bytes_sent,
                would_block: transport.raw_send_would_block,
            },
            avatar_timing: (&avatar).into(),
            avatar_sync: avatar.into(),
        }
    }

    fn bsr_health_metrics(&self) -> BsrHealthMetrics {
        let avatar = self.avatar_sync.stats();
        BsrHealthMetrics {
            load: (&avatar).into(),
            window: self
                .avatar_sync
                .bsr_profile_snapshot()
                .map(bsr_window_metrics),
        }
    }
}

impl From<SendWorkerStats> for SendWorkerMetrics {
    fn from(send: SendWorkerStats) -> Self {
        Self {
            send_workers: send.workers,
            send_worker_cap: send.cap,
            send_budget_percent: send.budget_percent,
            send_duty: send.duty,
            pairs_per_worker_ms: send.pairs_per_worker_ms,
        }
    }
}

impl From<&AvatarSyncStats> for AvatarTimingMetrics {
    fn from(avatar: &AvatarSyncStats) -> Self {
        Self {
            send: avatar.send.into(),
            process_cpu_fraction: avatar.send.cpu_fraction,
            available_cores: avatar.send.cores,
            ticks: avatar.tick_count,
            tick_period_ms: avatar.tick_period_ms,
            avg_tick_us: avatar.avg_tick_micros,
            smooth_tick_us: avatar.smoothed_tick_micros,
            avg_build_us: avatar
                .build_micros
                .checked_div(avatar.tick_count)
                .unwrap_or(0),
            avg_flush_us: avatar
                .flush_micros
                .checked_div(avatar.tick_count)
                .unwrap_or(0),
            max_tick_us: avatar.max_tick_micros,
            receiver_cycle_ms: avatar.receiver_cycle_micros / 1000,
            cycle_budget_ms: avatar.receiver_cycle_budget_micros / 1000,
            tick_budget_ms: avatar.tick_budget_micros / 1000,
        }
    }
}

impl From<AvatarSyncStats> for AvatarSyncMetrics {
    fn from(avatar: AvatarSyncStats) -> Self {
        Self {
            gpu_distance: GpuDistanceMetrics {
                enabled: avatar.gpu_distance.enabled,
                adapter: avatar.gpu_distance.adapter,
                interval_ticks: avatar.gpu_distance.interval_ticks,
                submissions: avatar.gpu_distance.submissions,
                swaps: avatar.gpu_distance.swaps,
                missed_swaps: avatar.gpu_distance.missed_swaps,
                stale_fallbacks: avatar.gpu_distance.stale_fallbacks,
                active_epoch: avatar.gpu_distance.active_epoch,
                last_error: avatar.gpu_distance.last_error,
                computed_pairs: avatar.gpu_distance.computed_pairs,
                corrected_pairs: avatar.gpu_distance.corrected_pairs,
                last_worker_micros: avatar.gpu_distance.last_worker_micros,
                max_worker_micros: avatar.gpu_distance.max_worker_micros,
            },
            inbound_updates: avatar.inbound_updates,
            outbound_messages: avatar.outbound_messages,
            outbound_logical_avatar_sends: avatar.outbound_logical_avatar_sends,
            outbound_batches: avatar.outbound_batches,
            active_states: avatar.active_states,
            pending_updates: avatar.pending_updates,
            pending_replacements: avatar.pending_replacements,
            pending_buffered: avatar.pending_buffered,
            receiver_slices: avatar.slice_count,
        }
    }
}

impl From<&AvatarSyncStats> for BsrLoadMetrics {
    fn from(avatar: &AvatarSyncStats) -> Self {
        let interval_ms = avatar.tick_period_ms.max(1);
        Self {
            tick_ms: avatar.smoothed_tick_micros as f64 / 1000.0,
            overrun_ratio: 0.0,
            interval_ms,
            hz: 1000 / interval_ms,
            shed_tier: 0,
            shed_tier_name: "not_available".to_string(),
            slice_count: avatar.slice_count,
            send: avatar.send.into(),
        }
    }
}

#[cfg(feature = "benchmark-validation")]
impl From<crate::SceneRelaySnapshot> for SceneBatchMetrics {
    fn from(scene: crate::SceneRelaySnapshot) -> Self {
        Self {
            peer_queue_limit: scene.peer_queue_limit,
            admitted_recipient_messages: scene.admitted_recipient_messages,
            rejected_recipient_messages: scene.rejected_recipient_messages,
            pending_recipient_messages: scene.pending_recipient_messages,
            peak_peer_pending_messages: scene.peak_peer_pending_messages,
            enqueued_messages: scene.enqueued_messages,
            dequeued_messages: scene.dequeued_messages,
            attempted_recipient_messages: scene.attempted_recipient_messages,
            stale_recipient_messages: scene.stale_recipient_messages,
            send_errors: scene.send_errors,
            enqueue_errors: scene.enqueue_errors,
            queue_backpressure: scene.queue_backpressure,
            fanout_backpressure: scene.fanout_backpressure,
            sent_datagrams: scene.sent_datagrams,
        }
    }
}

#[cfg(feature = "benchmark-validation")]
impl From<crate::UploadBudgetSnapshot> for UploadBudgetMetrics {
    fn from(upload: crate::UploadBudgetSnapshot) -> Self {
        Self {
            bytes_per_second_per_player: upload.bytes_per_second_per_player,
            burst_seconds: upload.burst_seconds,
            accepted_messages: upload.accepted_messages,
            accepted_bytes: upload.accepted_bytes,
            rejected_messages: upload.rejected_messages,
            rejected_bytes: upload.rejected_bytes,
            reliable_rejections: upload.reliable_rejections,
            oversized_reliable_messages: upload.oversized_reliable_messages,
            image_exempt_messages: upload.image_exempt_messages,
            image_exempt_bytes: upload.image_exempt_bytes,
        }
    }
}

fn bsr_window_metrics(snapshot: BsrProfilerSnapshot) -> BsrWindowMetrics {
    let ticks = snapshot.ticks.max(1) as f64;
    let per_tick_ms = |micros: u64| micros as f64 / 1000.0 / ticks;
    let ratio = |total: u64, count: u64| {
        if count == 0 {
            0.0
        } else {
            total as f64 / count as f64
        }
    };
    let lz4_emitted = snapshot
        .bundles_emitted
        .saturating_sub(snapshot.bundle_zstd_emitted);
    let lz4_raw = snapshot
        .bundle_raw_bytes
        .saturating_sub(snapshot.bundle_zstd_raw_bytes);
    let lz4_compressed = snapshot
        .bundle_compressed_bytes
        .saturating_sub(snapshot.bundle_zstd_compressed_bytes);
    let lz4_micros = snapshot
        .bundle_deflate_micros
        .saturating_sub(snapshot.bundle_zstd_micros);

    BsrWindowMetrics {
        captured_time: format_system_time(snapshot.captured_at),
        ticks: snapshot.ticks,
        messages: snapshot.messages,
        sends: snapshot.sends,
        pre_serialized: snapshot.pre_serializations,
        pre_serialized_skipped: snapshot.pre_serializations_skipped,
        ms_per_tick: BsrMsPerTickMetrics {
            drain: per_tick_ms(snapshot.drain_micros),
            process: per_tick_ms(snapshot.process_micros),
            distance: per_tick_ms(snapshot.distance_micros),
            update: per_tick_ms(snapshot.update_micros),
            trigger: per_tick_ms(snapshot.trigger_micros),
            total: per_tick_ms(
                snapshot
                    .drain_micros
                    .saturating_add(snapshot.process_micros)
                    .saturating_add(snapshot.distance_micros)
                    .saturating_add(snapshot.update_micros)
                    .saturating_add(snapshot.trigger_micros),
            ),
        },
        bundles: BsrBundleMetrics {
            emitted: snapshot.bundles_emitted,
            messages: snapshot.bundle_messages,
            tail_uncompressed: snapshot.bundle_tail_uncompressed,
            fallbacks: snapshot.bundle_fallbacks,
            retries: snapshot.bundle_retries,
            raw_bytes: snapshot.bundle_raw_bytes,
            compressed_bytes: snapshot.bundle_compressed_bytes,
            saved_bytes: snapshot
                .bundle_raw_bytes
                .saturating_sub(snapshot.bundle_compressed_bytes),
            ratio: ratio(snapshot.bundle_compressed_bytes, snapshot.bundle_raw_bytes),
            per_tick: snapshot.bundles_emitted as f64 / ticks,
            avg_messages: ratio(snapshot.bundle_messages, snapshot.bundles_emitted),
            deflate_ms_per_tick: per_tick_ms(snapshot.bundle_deflate_micros),
            avg_deflate_us: ratio(snapshot.bundle_deflate_micros, snapshot.bundles_emitted),
            zstd: BsrZstdMetrics {
                dict_generation: u64::from(AVATAR_BUNDLE_DICTIONARY_GENERATION),
                emitted: snapshot.bundle_zstd_emitted,
                share_of_bundles: ratio(snapshot.bundle_zstd_emitted, snapshot.bundles_emitted),
                raw_bytes: snapshot.bundle_zstd_raw_bytes,
                compressed_bytes: snapshot.bundle_zstd_compressed_bytes,
                ratio: ratio(
                    snapshot.bundle_zstd_compressed_bytes,
                    snapshot.bundle_zstd_raw_bytes,
                ),
                ms_per_tick: per_tick_ms(snapshot.bundle_zstd_micros),
                avg_us: ratio(snapshot.bundle_zstd_micros, snapshot.bundle_zstd_emitted),
                lz4_ratio: ratio(lz4_compressed, lz4_raw),
                lz4_avg_us: ratio(lz4_micros, lz4_emitted),
            },
        },
    }
}
