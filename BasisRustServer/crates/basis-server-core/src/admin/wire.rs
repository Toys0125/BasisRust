//! Wire snapshots are shared by join replay, direct queries and edit broadcasts.
use super::settings::{Audio, Setting};
use super::*;

impl Setting {
    pub(super) fn current(self, state: &ServerState) -> Vec<u8> {
        self.encode(&state.config.read(), &state.admin_runtime.audio.read())
    }

    fn encode(self, config: &ServerConfig, audio: &GlobalState) -> Vec<u8> {
        use AdminRequestMode as Mode;
        match self {
            Self::Locks => encode_lock_state_payload(config),
            Self::HeadlessDisallow => encode_bool_admin_state_payload(
                Mode::GlobalGetHeadlessDisallowState,
                config.disallow_headless,
            ),
            Self::Audio(Audio::Headless) => encode_bool_admin_state_payload(
                Mode::GlobalGetHeadlessAudioState,
                audio.headless_audio_off,
            ),
            Self::Audio(Audio::PacketLoss) => encode_u8_admin_state_payload(
                Mode::GlobalGetOpusPacketLossState,
                audio.opus_packet_loss_percent,
            ),
            Self::Audio(Audio::FrameDuration) => encode_u8_admin_state_payload(
                Mode::GlobalGetOpusFrameDurationState,
                audio.opus_frame_duration_ms,
            ),
            Self::Audio(Audio::Bitrate) => encode_i32_admin_state_payload(
                Mode::GlobalGetOpusBitrateState,
                audio.global_opus_bitrate,
            ),
            Self::ResetUserBitrate => encode_user_opus_bitrate_override_payload(0),
            Self::CrashReporting => encode_bool_admin_state_payload(
                Mode::GlobalGetCrashReportState,
                config.crash_reporting_enabled,
            ),
            Self::AudioRanges => encode_f32_pair_admin_state_payload(
                Mode::GlobalGetAudioRangeLimits,
                config.max_microphone_range_meters,
                config.max_hearing_range_meters,
            ),
            Self::AvatarScale => encode_f32_pair_admin_state_payload(
                Mode::GlobalGetAvatarScaleLimits,
                config.min_avatar_eye_height_meters,
                config.max_avatar_eye_height_meters,
            ),
            Self::ResourceLimits => encode_resource_limits_payload(config),
            Self::Reduction => encode_reduction_settings_payload(config),
            Self::ImageBandwidth => encode_image_bandwidth_payload(config),
            Self::PeerLimit => {
                encode_i32_admin_state_payload(Mode::GlobalGetPeerLimit, config.peer_limit)
            }
            Self::Locomotion => policy_payload(&LocomotionPolicy::from(config)),
        }
    }
}

pub(super) async fn send_initial_admin_state_to_peer(state: &ServerState, peer_id: PeerId) {
    let messages = {
        let config = state.config.read();
        let audio = state.admin_runtime.audio.read();
        [
            Setting::Locks,
            Setting::Audio(Audio::Headless),
            Setting::HeadlessDisallow,
            Setting::Audio(Audio::PacketLoss),
            Setting::Audio(Audio::FrameDuration),
            Setting::ResetUserBitrate,
            Setting::Audio(Audio::Bitrate),
            Setting::CrashReporting,
            Setting::AudioRanges,
            Setting::AvatarScale,
            Setting::ResourceLimits,
            Setting::Reduction,
            Setting::ImageBandwidth,
            Setting::PeerLimit,
        ]
        .map(|field| {
            (
                channels::ADMIN,
                DeliveryMethod::ReliableOrdered,
                field.encode(&config, &audio),
            )
        })
    };
    if let Err(err) = state.transport.send_many(peer_id, &messages).await {
        warn!("failed to send initial admin state to peer {peer_id}: {err:#}");
    }
}

fn encode_lock_state_payload(locks: &ServerConfig) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::GlobalGetLockState as u8);
    write_lock_state_fields(&mut writer, locks);
    writer.into_vec()
}

fn write_lock_state_fields(writer: &mut NetWriter, locks: &ServerConfig) {
    writer.put_bool(locks.avatars_locked);
    writer.put_bool(locks.props_locked);
    writer.put_bool(locks.worlds_locked);
    writer.put_bool(locks.servers_locked);
    writer.put_bool(locks.third_person_disabled);
    writer.put_bool(locks.additional_avatar_data_lock);
    writer.put_u8(locks.camera_metadata_disallow_mask);
    writer.put_u8(locks.basis_user_restriction_mode as u8);
    writer.put_bool(locks.playspace_mover_locked);
    writer.put_bool(locks.direct_connect_locked);
    writer.put_bool(locks.cilbox_locked);
    writer.put_bool(locks.images_locked);
    writer.put_bool(locks.end_effector_ik_disabled);
    writer.put_bool(locks.text_chat_locked);
    writer.put_bool(locks.voice_chat_locked);
    writer.put_bool(locks.media_player_locked);
    writer.put_bool(locks.camera_capture_locked);
    writer.put_bool(locks.prop_grabbing_locked);
    writer.put_bool(locks.safe_display_names_forced);
    writer.put_bool(locks.gifs_locked);
    writer.put_bool(locks.content_removal_locked);
    writer.put_bool(locks.external_links_locked);
}

fn encode_bool_admin_state_payload(mode: AdminRequestMode, value: bool) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(mode as u8);
    writer.put_bool(value);
    writer.into_vec()
}

fn encode_u8_admin_state_payload(mode: AdminRequestMode, value: u8) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(mode as u8);
    writer.put_u8(value);
    writer.into_vec()
}

fn encode_resource_limits_payload(config: &ServerConfig) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::GlobalGetResourceLimits as u8);
    writer.put_i32(config.max_content_spheres_per_player);
    writer.put_i32(config.content_sphere_leave_timeout_seconds);
    writer.put_i32(config.content_sphere_deletion_timer_seconds);
    writer.into_vec()
}

fn encode_i32_admin_state_payload(mode: AdminRequestMode, value: i32) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(mode as u8);
    writer.put_i32(value);
    writer.into_vec()
}

fn encode_f32_pair_admin_state_payload(mode: AdminRequestMode, first: f32, second: f32) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(mode as u8);
    writer.put_f32(first);
    writer.put_f32(second);
    writer.into_vec()
}

fn encode_reduction_settings_payload(config: &ServerConfig) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::GlobalGetReductionSettings as u8);
    writer.put_i32(config.bsrsmillisecond_default_interval);
    writer.put_i32(config.bsrbase_multiplier);
    writer.put_f32(config.bsrsincrease_rate);
    writer.put_f32(config.bsrslowest_send_rate);
    writer.put_f32(config.high_quality_distance);
    writer.put_f32(config.medium_quality_distance);
    writer.put_f32(config.low_quality_distance);
    writer.put_bool(config.enable_avatar_bundle_compression);
    writer.put_i32(config.avatar_bundle_min_messages);
    writer.put_i32(config.avatar_bundle_min_bytes);
    writer.put_bool(config.enable_bsrprofiling);
    writer.put_bool(config.enable_avatar_bundle_zstd);
    writer.put_bool(config.avatar_bundle_zstd_delta_bundles);
    writer.put_i32(config.avatar_bundle_zstd_level);
    writer.put_i32(config.avatar_bundle_zstd_max_shed_tier);
    writer.into_vec()
}

fn encode_image_bandwidth_payload(config: &ServerConfig) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::GlobalGetImageBandwidth as u8);
    writer.put_i32(config.image_share_egress_megabits_per_second);
    writer.put_i32(config.image_share_download_megabits_per_second);
    writer.put_i32(config.image_share_egress_enforcement_percent);
    writer.into_vec()
}

pub(super) fn encode_user_opus_bitrate_override_payload(value: i32) -> Vec<u8> {
    encode_i32_admin_state_payload(AdminRequestMode::UserOpusBitrateOverride, value)
}

pub(super) async fn send_admin_payload_to_peer(
    state: &ServerState,
    peer_id: PeerId,
    payload: Vec<u8>,
) -> Result<()> {
    state
        .transport
        .send(
            peer_id,
            channels::ADMIN,
            DeliveryMethod::ReliableOrdered,
            &payload,
        )
        .await?;
    Ok(())
}

pub(super) async fn broadcast_admin_payload(state: &ServerState, payload: Vec<u8>) {
    state
        .broadcast(
            channels::ADMIN,
            DeliveryMethod::ReliableOrdered,
            &payload,
            None,
        )
        .await;
}

pub(super) fn policy_payload(policy: &LocomotionPolicy) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::GlobalGetLocomotionPolicy as u8);
    policy.serialize(&mut writer);
    writer.into_vec()
}

pub(super) fn mode_payload(mode: AdminRequestMode, target: PeerId, initiator: PeerId) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(mode as u8);
    writer.put_u16(target);
    writer.put_u16(initiator);
    writer.into_vec()
}

pub(crate) async fn send_admin_text(
    state: &ServerState,
    peer_id: PeerId,
    message: &str,
) -> Result<()> {
    if message.is_empty() {
        return Ok(());
    }
    let mut writer = NetWriter::new();
    writer.put_u8(AdminRequestMode::Message as u8);
    writer.put_string(message)?;
    send_admin_payload_to_peer(state, peer_id, writer.into_vec()).await
}
