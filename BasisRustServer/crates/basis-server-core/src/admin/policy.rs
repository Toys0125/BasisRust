//! One exhaustive routing table owns access checks and identifies the edits
//! that commit to config.xml. A new mode cannot silently inherit a default gate.
use super::settings::{Audio, Edit, Setting};
use basis_protocol::messages::AdminRequestMode as Mode;
use basis_server_permissions::nodes;

pub(super) struct Rule {
    pub(super) permission: Option<&'static str>,
    pub(super) action: Action,
}

pub(super) enum Action {
    Edit(Edit),
    Read(Setting),
    Audio(Audio),
    UserBitrate,
    Sanction,
    Mute,
    MuteState,
    Rename,
    Announce,
    QueryPermission,
    Permissions,
    EditPermissions,
    Message,
    MessageAll,
    TeleportAll,
    TeleportPlayer,
    FullQuality,
    ForceAvatar,
    LocomotionOverride,
    RequestLogs,
    DeleteLogs,
    Allowlist,
    Library,
    Reject,
}

fn requires(node: &'static str, action: Action) -> Rule {
    Rule {
        permission: Some(node),
        action,
    }
}

fn unrestricted(action: Action) -> Rule {
    Rule {
        permission: None,
        action,
    }
}

fn global(edit: Edit) -> Rule {
    requires(nodes::MODERATION_GLOBAL_LOCK, Action::Edit(edit))
}

fn editor(edit: Edit) -> Rule {
    requires(nodes::CONFIGURATION_EDITOR, Action::Edit(edit))
}

fn read(field: Setting) -> Rule {
    unrestricted(Action::Read(field))
}

pub(super) fn rule(mode: Mode) -> Rule {
    match mode {
        Mode::Ban => requires(nodes::MODERATION_BAN, Action::Sanction),
        Mode::Kick => requires(nodes::MODERATION_KICK, Action::Sanction),
        Mode::IpAndBan => requires(nodes::MODERATION_IP_BAN, Action::Sanction),
        Mode::UnBan => requires(nodes::MODERATION_UNBAN, Action::Reject),
        Mode::UnBanIP => requires(nodes::MODERATION_UNBAN_IP, Action::Reject),
        Mode::SetVoiceMute | Mode::SetTextMute => requires(nodes::MODERATION_MUTE, Action::Mute),
        Mode::GetMuteState => requires(nodes::MODERATION_MUTE, Action::MuteState),
        Mode::RenamePlayer => requires(nodes::MODERATION_RENAME, Action::Rename),
        Mode::Message => requires(nodes::MODERATION_MESSAGE, Action::Message),
        Mode::MessageAll => requires(nodes::MODERATION_MESSAGE_ALL, Action::MessageAll),
        Mode::TeleportAll => requires(nodes::MODERATION_TELEPORT, Action::TeleportAll),
        Mode::TeleportPlayer => requires(nodes::MODERATION_TELEPORT, Action::TeleportPlayer),
        Mode::EnableAnnounceMode
        | Mode::DisableAnnounceMode
        | Mode::EnableShoutMode
        | Mode::DisableShoutMode => requires(nodes::MODERATION_ANNOUNCE, Action::Announce),
        Mode::SetFullQualityBroadcast => requires(
            nodes::MODERATION_FULL_QUALITY_BROADCAST,
            Action::FullQuality,
        ),
        Mode::ForceAvatar | Mode::ForceAvatarAll => {
            requires(nodes::MODERATION_FORCE_AVATAR, Action::ForceAvatar)
        }
        Mode::SetLocomotionOverride | Mode::SetLocomotionOverrideAll => {
            requires(nodes::MODERATION_LOCOMOTION, Action::LocomotionOverride)
        }
        Mode::GetPermissions => requires(nodes::PERMISSIONS_VIEW, Action::Permissions),
        Mode::QueryPermission => unrestricted(Action::QueryPermission),
        Mode::SetUserGroup
        | Mode::SetUserNode
        | Mode::SetGroupNode
        | Mode::CreateGroup
        | Mode::DeleteGroup
        | Mode::SetGroupParent => requires(nodes::PERMISSIONS_EDIT, Action::EditPermissions),
        Mode::RequestAllLogs => requires(nodes::ADMIN_LOGS, Action::RequestLogs),
        Mode::DeleteAllLogs => requires(nodes::ADMIN_LOGS, Action::DeleteLogs),
        Mode::AddAllowlist | Mode::RemoveAllowlist => {
            requires(nodes::MODERATION_WHITELIST, Action::Allowlist)
        }
        Mode::AddDefaultLibraryItem | Mode::RemoveDefaultLibraryItem => {
            requires(nodes::CONFIGURATION_EDITOR, Action::Library)
        }

        Mode::SetServerName => editor(Edit::ServerName),
        Mode::SetServerMotd => editor(Edit::ServerMotd),
        Mode::SetAllowlistMode => editor(Edit::Restriction),
        Mode::SetGlobalPeerLimit => editor(Edit::PeerLimit),
        Mode::SetGlobalLocomotionPolicy => global(Edit::Locomotion),
        Mode::SetGlobalCameraPolicy => global(Edit::CameraPolicy),
        Mode::SetGlobalCrashReporting => global(Edit::CrashReporting),
        Mode::SetGlobalAudioRangeLimits => global(Edit::AudioRanges),
        Mode::SetGlobalHeadlessDisallow => global(Edit::HeadlessDisallow),
        Mode::SetGlobalAvatarScaleLimits => global(Edit::AvatarScale),
        Mode::SetGlobalResourceLimits => global(Edit::ResourceLimits),
        Mode::SetGlobalReductionSettings => global(Edit::Reduction),
        Mode::SetGlobalImageBandwidth => global(Edit::ImageBandwidth),
        Mode::GlobalToggleGifs => global(Edit::Gifs),
        Mode::GlobalToggleAvatars => global(Edit::Toggle(|c| &mut c.avatars_locked)),
        Mode::GlobalToggleProps => global(Edit::Toggle(|c| &mut c.props_locked)),
        Mode::GlobalToggleWorlds => global(Edit::Toggle(|c| &mut c.worlds_locked)),
        Mode::GlobalToggleServers => global(Edit::Toggle(|c| &mut c.servers_locked)),
        Mode::GlobalToggleThirdPerson => global(Edit::Toggle(|c| &mut c.third_person_disabled)),
        Mode::GlobalToggleAdditionalAvatarDataLock => {
            global(Edit::Toggle(|c| &mut c.additional_avatar_data_lock))
        }
        Mode::GlobalTogglePlayspaceMover => global(Edit::Toggle(|c| &mut c.playspace_mover_locked)),
        Mode::GlobalToggleDirectConnect => global(Edit::Toggle(|c| &mut c.direct_connect_locked)),
        Mode::GlobalToggleCilbox => global(Edit::Toggle(|c| &mut c.cilbox_locked)),
        Mode::GlobalToggleImages => global(Edit::Toggle(|c| &mut c.images_locked)),
        Mode::GlobalToggleEndEffectorIK => {
            global(Edit::Toggle(|c| &mut c.end_effector_ik_disabled))
        }
        Mode::GlobalToggleTextChat => global(Edit::Toggle(|c| &mut c.text_chat_locked)),
        Mode::GlobalToggleVoiceChat => global(Edit::Toggle(|c| &mut c.voice_chat_locked)),
        Mode::GlobalToggleMediaPlayer => global(Edit::Toggle(|c| &mut c.media_player_locked)),
        Mode::GlobalToggleCameraCapture => global(Edit::Toggle(|c| &mut c.camera_capture_locked)),
        Mode::GlobalTogglePropGrabbing => global(Edit::Toggle(|c| &mut c.prop_grabbing_locked)),
        Mode::GlobalToggleSafeDisplayNames => {
            global(Edit::Toggle(|c| &mut c.safe_display_names_forced))
        }
        Mode::GlobalToggleContentRemoval => global(Edit::Toggle(|c| &mut c.content_removal_locked)),
        Mode::GlobalToggleExternalLinks => global(Edit::Toggle(|c| &mut c.external_links_locked)),

        Mode::SetGlobalHeadlessAudio => requires(
            nodes::MODERATION_HEADLESS_AUDIO,
            Action::Audio(Audio::Headless),
        ),
        Mode::SetGlobalOpusPacketLoss => requires(
            nodes::MODERATION_GLOBAL_LOCK,
            Action::Audio(Audio::PacketLoss),
        ),
        Mode::SetGlobalOpusFrameDuration => requires(
            nodes::MODERATION_OPUS_BITRATE,
            Action::Audio(Audio::FrameDuration),
        ),
        Mode::SetGlobalOpusBitrate => requires(
            nodes::MODERATION_OPUS_BITRATE,
            Action::Audio(Audio::Bitrate),
        ),
        Mode::SetUserOpusBitrate => requires(nodes::MODERATION_OPUS_BITRATE, Action::UserBitrate),

        Mode::GlobalGetLockState => read(Setting::Locks),
        Mode::GlobalGetHeadlessAudioState => read(Setting::Audio(Audio::Headless)),
        Mode::GlobalGetOpusPacketLossState => read(Setting::Audio(Audio::PacketLoss)),
        Mode::GlobalGetOpusFrameDurationState => read(Setting::Audio(Audio::FrameDuration)),
        Mode::GlobalGetOpusBitrateState => read(Setting::Audio(Audio::Bitrate)),
        Mode::GlobalGetHeadlessDisallowState => read(Setting::HeadlessDisallow),
        Mode::GlobalGetCrashReportState => read(Setting::CrashReporting),
        Mode::GlobalGetAudioRangeLimits => read(Setting::AudioRanges),
        Mode::GlobalGetAvatarScaleLimits => read(Setting::AvatarScale),
        Mode::GlobalGetResourceLimits => read(Setting::ResourceLimits),
        Mode::GlobalGetReductionSettings => read(Setting::Reduction),
        Mode::GlobalGetImageBandwidth => read(Setting::ImageBandwidth),
        Mode::GlobalGetPeerLimit => read(Setting::PeerLimit),
        Mode::GlobalGetLocomotionPolicy => read(Setting::Locomotion),

        Mode::UserOpusBitrateOverride
        | Mode::LogBundleBegin
        | Mode::LogBundleChunk
        | Mode::LogBundleEnd
        | Mode::ClearAllScenes
        | Mode::ForceAvatarApply
        | Mode::LocomotionOverrideApply
        | Mode::MuteStateApply
        | Mode::QueryPermissionResult
        | Mode::MuteStateResult
        | Mode::Unknown => unrestricted(Action::Reject),
    }
}
