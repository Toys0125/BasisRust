use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};
use crate::wire::u8_enum;

u8_enum! {
    AdminRequestMode {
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
    } => Unknown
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
        Ok(Self {
            message_index,
            array: reader.get_bytes_with_length()?.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests;
