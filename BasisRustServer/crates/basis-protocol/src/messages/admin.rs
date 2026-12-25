use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AdminRequestMode {
    Ban = 0,
    Kick = 1,
    IpAndBan = 2,
    Message = 3,
    MessageAll = 4,
    UnBanIP = 5,
    UnBan = 6,
    TeleportAll = 7,
    TeleportPlayer = 8,
    GetPermissions = 9,
    SetUserGroup = 10,
    SetUserNode = 11,
    SetGroupNode = 12,
    CreateGroup = 13,
    DeleteGroup = 14,
    SetGroupParent = 15,
    EnableAnnounceMode = 16,
    DisableAnnounceMode = 17,
    GlobalToggleAvatars = 18,
    GlobalToggleProps = 19,
    GlobalToggleWorlds = 20,
    GlobalGetLockState = 21,
    GlobalGetHeadlessAudioState = 22,
    SetGlobalHeadlessAudio = 23,
    GlobalGetHeadlessDisallowState = 24,
    SetGlobalHeadlessDisallow = 25,
    SetGlobalOpusPacketLoss = 26,
    GlobalGetOpusPacketLossState = 27,
    SetUserOpusBitrate = 28,
    UserOpusBitrateOverride = 29,
    SetGlobalOpusFrameDuration = 30,
    GlobalGetOpusFrameDurationState = 31,
    SetServerName = 32,
    SetServerMotd = 33,
    SetAllowlistMode = 34,
    AddAllowlist = 35,
    RemoveAllowlist = 36,
    GlobalToggleServers = 37,
    GlobalToggleThirdPerson = 38,
    AddDefaultLibraryItem = 39,
    RemoveDefaultLibraryItem = 40,
    GlobalToggleAdditionalAvatarDataLock = 41,
    SetGlobalCameraPolicy = 42,
    GlobalGetCrashReportState = 43,
    SetGlobalCrashReporting = 44,
    GlobalGetAudioRangeLimits = 45,
    SetGlobalAudioRangeLimits = 46,
    RequestAllLogs = 47,
    LogBundleBegin = 48,
    LogBundleChunk = 49,
    LogBundleEnd = 50,
    ClearAllScenes = 51,
    DeleteAllLogs = 52,
    GlobalTogglePlayspaceMover = 53,
    GlobalToggleDirectConnect = 54,
    GlobalGetAvatarScaleLimits = 55,
    SetGlobalAvatarScaleLimits = 56,
    GlobalGetResourceLimits = 57,
    SetGlobalResourceLimits = 58,
    GlobalToggleCilbox = 59,
    GlobalToggleImages = 60,
    SetFullQualityBroadcast = 61,
    SetGlobalReductionSettings = 62,
    GlobalGetReductionSettings = 63,
    SetGlobalOpusBitrate = 64,
    GlobalGetOpusBitrateState = 65,
    GlobalToggleEndEffectorIK = 66,
    GlobalToggleTextChat = 67,
    GlobalToggleVoiceChat = 68,
    GlobalToggleMediaPlayer = 69,
    GlobalToggleCameraCapture = 70,
    GlobalTogglePropGrabbing = 71,
    GlobalToggleSafeDisplayNames = 72,
    ForceAvatar = 73,
    ForceAvatarApply = 74,
    ForceAvatarAll = 75,
    SetLocomotionOverride = 76,
    LocomotionOverrideApply = 77,
    SetLocomotionOverrideAll = 78,
    SetGlobalImageBandwidth = 79,
    GlobalGetImageBandwidth = 80,
    SetGlobalPeerLimit = 81,
    GlobalGetPeerLimit = 82,
    SetVoiceMute = 83,
    SetTextMute = 84,
    MuteStateApply = 85,
    QueryPermission = 86,
    QueryPermissionResult = 87,
    EnableShoutMode = 88,
    DisableShoutMode = 89,
    SetGlobalLocomotionPolicy = 90,
    GlobalGetLocomotionPolicy = 91,
    GlobalToggleGifs = 92,
    RenamePlayer = 93,
    GetMuteState = 94,
    MuteStateResult = 95,
    GlobalToggleContentRemoval = 96,
    GlobalToggleExternalLinks = 97,
    Unknown = 255,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AdminPermissionQueryKind {
    Node = 0,
    Group = 1,
}

impl TryFrom<u8> for AdminPermissionQueryKind {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Node),
            1 => Ok(Self::Group),
            other => Err(other),
        }
    }
}

impl From<u8> for AdminRequestMode {
    fn from(value: u8) -> Self {
        match value {
            0 => Self::Ban,
            1 => Self::Kick,
            2 => Self::IpAndBan,
            3 => Self::Message,
            4 => Self::MessageAll,
            5 => Self::UnBanIP,
            6 => Self::UnBan,
            7 => Self::TeleportAll,
            8 => Self::TeleportPlayer,
            9 => Self::GetPermissions,
            10 => Self::SetUserGroup,
            11 => Self::SetUserNode,
            12 => Self::SetGroupNode,
            13 => Self::CreateGroup,
            14 => Self::DeleteGroup,
            15 => Self::SetGroupParent,
            16 => Self::EnableAnnounceMode,
            17 => Self::DisableAnnounceMode,
            18 => Self::GlobalToggleAvatars,
            19 => Self::GlobalToggleProps,
            20 => Self::GlobalToggleWorlds,
            21 => Self::GlobalGetLockState,
            22 => Self::GlobalGetHeadlessAudioState,
            23 => Self::SetGlobalHeadlessAudio,
            24 => Self::GlobalGetHeadlessDisallowState,
            25 => Self::SetGlobalHeadlessDisallow,
            26 => Self::SetGlobalOpusPacketLoss,
            27 => Self::GlobalGetOpusPacketLossState,
            28 => Self::SetUserOpusBitrate,
            29 => Self::UserOpusBitrateOverride,
            30 => Self::SetGlobalOpusFrameDuration,
            31 => Self::GlobalGetOpusFrameDurationState,
            32 => Self::SetServerName,
            33 => Self::SetServerMotd,
            34 => Self::SetAllowlistMode,
            35 => Self::AddAllowlist,
            36 => Self::RemoveAllowlist,
            37 => Self::GlobalToggleServers,
            38 => Self::GlobalToggleThirdPerson,
            39 => Self::AddDefaultLibraryItem,
            40 => Self::RemoveDefaultLibraryItem,
            41 => Self::GlobalToggleAdditionalAvatarDataLock,
            42 => Self::SetGlobalCameraPolicy,
            43 => Self::GlobalGetCrashReportState,
            44 => Self::SetGlobalCrashReporting,
            45 => Self::GlobalGetAudioRangeLimits,
            46 => Self::SetGlobalAudioRangeLimits,
            47 => Self::RequestAllLogs,
            48 => Self::LogBundleBegin,
            49 => Self::LogBundleChunk,
            50 => Self::LogBundleEnd,
            51 => Self::ClearAllScenes,
            52 => Self::DeleteAllLogs,
            53 => Self::GlobalTogglePlayspaceMover,
            54 => Self::GlobalToggleDirectConnect,
            55 => Self::GlobalGetAvatarScaleLimits,
            56 => Self::SetGlobalAvatarScaleLimits,
            57 => Self::GlobalGetResourceLimits,
            58 => Self::SetGlobalResourceLimits,
            59 => Self::GlobalToggleCilbox,
            60 => Self::GlobalToggleImages,
            61 => Self::SetFullQualityBroadcast,
            62 => Self::SetGlobalReductionSettings,
            63 => Self::GlobalGetReductionSettings,
            64 => Self::SetGlobalOpusBitrate,
            65 => Self::GlobalGetOpusBitrateState,
            66 => Self::GlobalToggleEndEffectorIK,
            67 => Self::GlobalToggleTextChat,
            68 => Self::GlobalToggleVoiceChat,
            69 => Self::GlobalToggleMediaPlayer,
            70 => Self::GlobalToggleCameraCapture,
            71 => Self::GlobalTogglePropGrabbing,
            72 => Self::GlobalToggleSafeDisplayNames,
            73 => Self::ForceAvatar,
            74 => Self::ForceAvatarApply,
            75 => Self::ForceAvatarAll,
            76 => Self::SetLocomotionOverride,
            77 => Self::LocomotionOverrideApply,
            78 => Self::SetLocomotionOverrideAll,
            79 => Self::SetGlobalImageBandwidth,
            80 => Self::GlobalGetImageBandwidth,
            81 => Self::SetGlobalPeerLimit,
            82 => Self::GlobalGetPeerLimit,
            83 => Self::SetVoiceMute,
            84 => Self::SetTextMute,
            85 => Self::MuteStateApply,
            86 => Self::QueryPermission,
            87 => Self::QueryPermissionResult,
            88 => Self::EnableShoutMode,
            89 => Self::DisableShoutMode,
            90 => Self::SetGlobalLocomotionPolicy,
            91 => Self::GlobalGetLocomotionPolicy,
            92 => Self::GlobalToggleGifs,
            93 => Self::RenamePlayer,
            94 => Self::GetMuteState,
            95 => Self::MuteStateResult,
            96 => Self::GlobalToggleContentRemoval,
            97 => Self::GlobalToggleExternalLinks,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdminRequest {
    pub mode: AdminRequestMode,
}

impl BasisSerialize for AdminRequest {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.mode as u8);
        Ok(())
    }
}

impl BasisDeserialize for AdminRequest {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            mode: AdminRequestMode::from(reader.get_u8()?),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerStatisticMessage {
    pub data: Vec<u8>,
}

impl BasisSerialize for ServerStatisticMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_bytes(&self.data);
        Ok(())
    }
}

impl BasisDeserialize for ServerStatisticMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            data: reader.remaining_slice().to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsoleData {
    pub message_index: u8,
    pub array: Vec<u8>,
}

impl BasisSerialize for ConsoleData {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.message_index);
        writer.put_bytes_with_length(&self.array)?;
        Ok(())
    }
}

impl BasisDeserialize for ConsoleData {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let message_index = reader.get_u8()?;
        let len = reader.get_u16()? as usize;
        Ok(Self {
            message_index,
            array: reader.get_bytes(len)?.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests;
