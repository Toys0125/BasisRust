//! Persistent edits and session-only controls have distinct routes. Config
//! updates are serialized through publication and their resulting broadcasts.
use super::*;
use crate::{image_share, is_headless_platform, request_disconnect};
use parking_lot::RwLockUpgradableReadGuard;

#[derive(Clone, Copy)]
pub(super) enum Setting {
    Locks,
    HeadlessDisallow,
    Audio(Audio),
    ResetUserBitrate,
    CrashReporting,
    AudioRanges,
    AvatarScale,
    ResourceLimits,
    Reduction,
    ImageBandwidth,
    PeerLimit,
    Locomotion,
}

#[derive(Clone, Copy)]
pub(super) enum Audio {
    Headless,
    PacketLoss,
    FrameDuration,
    Bitrate,
}

fn opus_bitrate(value: i32) -> i32 {
    if value <= 0 {
        0
    } else {
        value.clamp(6_000, 510_000)
    }
}

pub(super) async fn set_user_bitrate(
    state: &ServerState,
    peer: PeerId,
    reader: &mut NetReader<'_>,
) {
    let target = reader.get_u16().unwrap_or(peer);
    let value = opus_bitrate(reader.get_i32().unwrap_or(0));
    let _ = send_admin_payload_to_peer(
        state,
        target,
        wire::encode_user_opus_bitrate_override_payload(value),
    )
    .await;
}

impl Audio {
    pub(super) async fn update(self, state: &ServerState, reader: &mut NetReader<'_>) {
        {
            let mut audio = state.admin_runtime.audio.write();
            match self {
                Self::Headless => audio.headless_audio_off = reader.get_bool().unwrap_or(false),
                Self::PacketLoss => {
                    audio.opus_packet_loss_percent = reader.get_u8().unwrap_or(10).min(100)
                }
                Self::FrameDuration => {
                    audio.opus_frame_duration_ms = if reader.get_u8().unwrap_or(20) == 40 {
                        40
                    } else {
                        20
                    }
                }
                Self::Bitrate => {
                    audio.global_opus_bitrate = opus_bitrate(reader.get_i32().unwrap_or(0))
                }
            }
        }
        broadcast_admin_payload(state, Setting::Audio(self).current(state)).await;
    }
}

#[derive(Clone, Copy)]
pub(super) enum Edit {
    Toggle(fn(&mut ServerConfig) -> &mut bool),
    Gifs,
    CameraPolicy,
    Restriction,
    Locomotion,
    HeadlessDisallow,
    CrashReporting,
    AudioRanges,
    AvatarScale,
    ResourceLimits,
    Reduction,
    ImageBandwidth,
    PeerLimit,
    ServerName,
    ServerMotd,
}

enum Outcome {
    InvalidRestriction(u8),
    Broadcast(Setting),
    Silent,
}

impl Edit {
    fn apply(self, config: &mut ServerConfig, reader: &mut NetReader<'_>) -> Result<Outcome> {
        let field = match self {
            Self::Toggle(field) => {
                *field(config) ^= true;
                Setting::Locks
            }
            Self::Gifs => {
                config.gifs_locked ^= true;
                Setting::Locks
            }
            Self::CameraPolicy => {
                config.camera_metadata_disallow_mask = reader.get_u8().unwrap_or(0);
                Setting::Locks
            }
            Self::Restriction => {
                config.basis_user_restriction_mode = match reader.get_u8()? {
                    0 => BasisUserRestrictionMode::Normal,
                    1 => BasisUserRestrictionMode::BanList,
                    2 => BasisUserRestrictionMode::AllowList,
                    3 => BasisUserRestrictionMode::RejoinOnly,
                    value => return Ok(Outcome::InvalidRestriction(value)),
                };
                Setting::Locks
            }
            Self::Locomotion => {
                LocomotionPolicy::deserialize(reader)?.write_to_config(config);
                Setting::Locomotion
            }
            Self::HeadlessDisallow => {
                config.disallow_headless = reader.get_bool().unwrap_or(false);
                Setting::HeadlessDisallow
            }
            Self::CrashReporting => {
                config.crash_reporting_enabled = reader.get_bool().unwrap_or(true);
                Setting::CrashReporting
            }
            Self::AudioRanges => {
                config.max_microphone_range_meters =
                    sanitize_positive_range(reader.get_f32().unwrap_or(25.0), 25.0);
                config.max_hearing_range_meters =
                    sanitize_positive_range(reader.get_f32().unwrap_or(25.0), 25.0);
                Setting::AudioRanges
            }
            Self::AvatarScale => {
                (
                    config.min_avatar_eye_height_meters,
                    config.max_avatar_eye_height_meters,
                ) = sanitize_avatar_scale_limits(
                    reader.get_f32().unwrap_or(0.1),
                    reader.get_f32().unwrap_or(100.0),
                );
                Setting::AvatarScale
            }
            Self::ResourceLimits => {
                config.max_content_spheres_per_player = reader
                    .get_i32()
                    .unwrap_or(config.max_content_spheres_per_player)
                    .clamp(1, 4096);
                config.content_sphere_leave_timeout_seconds = reader
                    .get_i32()
                    .unwrap_or(config.content_sphere_leave_timeout_seconds)
                    .clamp(0, 86400);
                config.content_sphere_deletion_timer_seconds = reader
                    .get_i32()
                    .unwrap_or(config.content_sphere_deletion_timer_seconds)
                    .clamp(0, 86400);
                Setting::ResourceLimits
            }
            Self::Reduction => {
                config.bsrsmillisecond_default_interval = reader.get_i32().unwrap_or(50).max(1);
                config.bsrbase_multiplier = reader.get_i32().unwrap_or(1).max(1);
                config.bsrsincrease_rate = reader.get_f32().unwrap_or(0.005).max(0.0);
                config.bsrslowest_send_rate = reader.get_f32().unwrap_or(2.55).max(0.0);
                config.high_quality_distance = reader.get_f32().unwrap_or(10.0).clamp(0.0, 1000.0);
                config.medium_quality_distance =
                    reader.get_f32().unwrap_or(20.0).clamp(0.0, 1000.0);
                config.low_quality_distance = reader.get_f32().unwrap_or(40.0).clamp(0.0, 1000.0);
                config.enable_avatar_bundle_compression = reader.get_bool().unwrap_or(true);
                config.avatar_bundle_min_messages = reader.get_i32().unwrap_or(2).max(1);
                config.avatar_bundle_min_bytes = reader.get_i32().unwrap_or(0).max(0);
                config.enable_bsrprofiling = reader.get_bool().unwrap_or(false);
                config.enable_avatar_bundle_zstd = reader.get_bool().unwrap_or(false);
                config.avatar_bundle_zstd_delta_bundles = reader.get_bool().unwrap_or(false);
                config.avatar_bundle_zstd_level =
                    reader.get_i32().unwrap_or(-2).clamp(-131_072, 22);
                config.avatar_bundle_zstd_max_shed_tier = reader.get_i32().unwrap_or(0).clamp(0, 2);
                Setting::Reduction
            }
            Self::ImageBandwidth => {
                config.image_share_egress_megabits_per_second =
                    reader.get_i32().unwrap_or(200).max(0);
                config.image_share_download_megabits_per_second =
                    reader.get_i32().unwrap_or(200).max(0);
                config.image_share_egress_enforcement_percent =
                    reader.get_i32().unwrap_or(150).clamp(100, 1000);
                Setting::ImageBandwidth
            }
            Self::PeerLimit => {
                config.peer_limit = reader.get_i32().unwrap_or(1).clamp(1, u16::MAX as i32);
                Setting::PeerLimit
            }
            Self::ServerName => {
                config.server_name = reader.get_string()?;
                return Ok(Outcome::Silent);
            }
            Self::ServerMotd => {
                config.server_motd = reader.get_string()?;
                return Ok(Outcome::Silent);
            }
        };
        Ok(Outcome::Broadcast(field))
    }

    fn commit(
        self,
        state: &ServerState,
        body: &[u8],
        sync_parent: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<Outcome> {
        // An upgradable read leaves the current settings available to readers
        // during file I/O and excludes competing writers, including the console.
        let current = state.config.upgradable_read();
        let mut next = current.clone();
        let outcome = self.apply(&mut next, &mut NetReader::new(body))?;
        if matches!(outcome, Outcome::InvalidRestriction(_)) {
            return Ok(outcome);
        }
        if next.has_file_support {
            next.save_with_directory_sync(&state.config_path, |parent| {
                // The rename has committed. Keep readers and broadcasts in sync
                // with the visible file even when a crash could undo the rename.
                if let Err(error) = sync_parent(parent) {
                    warn!(path = %state.config_path.display(), %error,
                        "Config replaced, but directory sync failed. Crash durability is uncertain");
                }
                Ok(())
            })?;
        }
        let mut current = RwLockUpgradableReadGuard::upgrade(current);
        if matches!(self, Self::Restriction) {
            // An explicit restriction command recaptures even if already active.
            update_rejoin_population(state, next.basis_user_restriction_mode, true);
        }
        *current = next;
        Ok(outcome)
    }

    pub(super) async fn execute(
        self,
        state: &ServerState,
        peer: PeerId,
        body: Bytes,
    ) -> Result<()> {
        let _serial = state.admin_runtime.persistent_edits.lock().await;
        let outcome = run_edit(state, body, move |state, body| {
            self.commit(state, body, basis_atomic_file::sync_directory)
        })
        .await?;
        let field = match outcome {
            Outcome::InvalidRestriction(value) => {
                return send_admin_text(
                    state,
                    peer,
                    &format!("Unknown restriction mode value {value}."),
                )
                .await;
            }
            Outcome::Silent => return Ok(()),
            Outcome::Broadcast(field) => field,
        };
        if matches!(self, Self::Reduction) {
            state.refresh_runtime_config();
        }
        broadcast_admin_payload(state, field.current(state)).await;
        match self {
            Self::Gifs if !state.config.read().gifs_locked => image_share::resume_animations(state),
            Self::HeadlessDisallow if state.config.read().disallow_headless => {
                disconnect_headless_peers(state).await
            }
            Self::Locomotion => {
                send_admin_text(state, peer, "Instance locomotion policy updated.").await?
            }
            Self::Restriction => send_admin_text(state, peer, "Restriction mode updated.").await?,
            _ => {}
        }
        Ok(())
    }
}

fn sanitize_positive_range(value: f32, fallback: f32) -> f32 {
    if value.is_finite() && value > 0.0 {
        value
    } else {
        fallback
    }
}

fn sanitize_avatar_scale_limits(min_meters: f32, max_meters: f32) -> (f32, f32) {
    let mut min_meters = sanitize_positive_range(min_meters, 0.1).max(0.01);
    let mut max_meters = sanitize_positive_range(max_meters, 100.0).min(1000.0);
    min_meters = min_meters.min(1000.0);
    if max_meters < min_meters {
        max_meters = min_meters;
    }
    (min_meters, max_meters)
}

async fn disconnect_headless_peers(state: &ServerState) {
    let peers = state
        .authenticated_peers
        .iter()
        .filter_map(|peer| {
            let platform = &peer.metadata.player_platform;
            (is_headless_platform(platform))
                .then(|| peer.session.clone())
                .flatten()
        })
        .collect::<Vec<_>>();
    for session in peers {
        if let Err(error) =
            request_disconnect(state, &session, "Headless client disallowed by server.").await
        {
            warn!(
                peer = session.peer_id(),
                "failed to disconnect headless peer: {error:#}"
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn directory_sync_failure_still_publishes_the_committed_edit() {
    use crate::test_support::{connected_peer, ready_message, test_server};

    let (state, _shutdown, dir) = test_server(true).await;
    state
        .authenticated_peers
        .insert(1, connected_peer(1, ready_message("admin", "Admin")));
    let mut visible_at_sync = None;
    let outcome = Edit::Restriction
        .commit(&state, &[3], |parent| {
            assert_eq!(parent, state.config_path.parent().unwrap());
            let saved = ServerConfig::load_or_create(&state.config_path).unwrap();
            visible_at_sync = Some(saved.basis_user_restriction_mode);
            Err(std::io::Error::other("injected directory sync failure"))
        })
        .unwrap();

    assert!(matches!(outcome, Outcome::Broadcast(Setting::Locks)));
    let saved = visible_at_sync.expect("directory sync must be attempted");
    assert_eq!(saved, BasisUserRestrictionMode::RejoinOnly);
    assert_eq!(state.config.read().basis_user_restriction_mode, saved);
    assert!(state.admin_runtime.can_rejoin("admin"));
    state.shutdown().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
