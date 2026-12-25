//! Basis message codecs. Domain modules share these traits and the public
//! message names remain available directly under this module.
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

pub trait BasisSerialize {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()>;
}

pub trait BasisDeserialize: Sized {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self>;
}

mod admin;
mod avatar;
mod camera;
mod communication;
mod compression;
mod content_share;
mod identity;
mod metadata;
mod net_id;
mod p2p;
mod ready;
mod registry;
mod rejection;
mod resources;
mod scene;

pub use admin::{
    AdminPermissionQueryKind, AdminRequest, AdminRequestMode, ConsoleData, ServerStatisticMessage,
};
pub use avatar::{
    AdditionalAvatarData, AvatarDataMessage, AvatarLoadDataMessage, ClientAvatarChangeMessage,
    ClientBodyFitMessage, LocalAvatarSyncMessage, RemoteAvatarDataMessage,
    ServerAvatarChangeMessage, ServerAvatarDataMessage, ServerBodyFitMessage,
};
pub use camera::{
    CameraCountdownMessage, CameraPipPositionMessage, CameraPipStateMessage,
    CameraShutterSoundMessage, ClientCameraCountdownMessage, ClientCameraPipPositionMessage,
    ClientCameraPipStateMessage,
};
pub use communication::{
    AudioSegmentDataMessage, ChatMessage, ServerAudioSegmentMessage, ServerChatMessage,
    VoiceReceiversMessage,
};
pub use content_share::{
    ContentShareCleanupMessage, ContentShareMessage, ContentShareType,
    ServerContentShareCleanupMessage, ServerContentShareMessage,
};
pub use identity::ClientMetaDataMessage;
pub use metadata::{decompress_permission_extras, ServerMetaDataMessage};
pub use net_id::{
    NetIdMessage, OwnershipTransferMessage, ServerNetIdMessage, ServerUniqueIdMessages,
    UshortUniqueIdMessage,
};
pub use p2p::BasisP2PSignalMessage;
pub use ready::{ReadyMessage, ServerReadyBatchMessage, ServerReadyMessage};
pub use registry::{
    core_message_supply, BasisMessageDescriptor, BasisMessageSubscribe, BasisMessageSupply,
};
pub use rejection::StructuredRejection;
pub use resources::{
    LocalLoadResource, ModifyResource, PreloadReadyMessage, ResourceManagementMessage,
    ServerLibraryItem, ServerLibraryMessage, SpawnPreloadedMessage, UnloadResource,
};
pub use scene::{RemoteSceneDataMessage, SceneDataMessage, ServerSceneDataMessage};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BytesMessage {
    pub data: Vec<u8>,
}

impl BasisSerialize for BytesMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_bytes_with_length(&self.data)?;
        Ok(())
    }
}

impl BasisDeserialize for BytesMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let len = reader.get_u16()? as usize;
        Ok(Self {
            data: reader.get_bytes(len)?.to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayerIdMessage {
    pub player_id: u16,
}

impl BasisSerialize for PlayerIdMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        Ok(())
    }
}

impl BasisDeserialize for PlayerIdMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
        })
    }
}

#[cfg(test)]
mod tests;
