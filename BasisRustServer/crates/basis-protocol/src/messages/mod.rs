//! Basis message codecs. Domain modules share these traits and the public
//! message names remain available directly under this module.
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

pub trait BasisSerialize {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()>;
}

pub trait BasisDeserialize: Sized {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self>;
}

// Straight-line records only. Conditional fields and nonstandard string
// encodings keep their explicit codecs in the corresponding domain module.
macro_rules! wire_struct {
    ($name:ident { $($field:ident: $ty:ident),+ $(,)? }) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name { $(pub $field: $ty,)+ }

        impl BasisSerialize for $name {
            fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
                $(wire_struct!(@put writer, self.$field, $ty);)+
                Ok(())
            }
        }

        impl BasisDeserialize for $name {
            fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
                Ok(Self { $($field: wire_struct!(@get reader, $ty)?,)+ })
            }
        }
    };
    (@put $w:ident, $v:expr, u8) => { $w.put_u8($v) };
    (@put $w:ident, $v:expr, u16) => { $w.put_u16($v) };
    (@put $w:ident, $v:expr, bool) => { $w.put_bool($v) };
    (@put $w:ident, $v:expr, String) => { $w.put_string(&$v)? };
    (@get $r:ident, u8) => { $r.get_u8() };
    (@get $r:ident, u16) => { $r.get_u16() };
    (@get $r:ident, bool) => { $r.get_bool() };
    (@get $r:ident, String) => { $r.get_string() };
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
    ClientCameraPipStateMessage, PipTransform,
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
        Ok(Self {
            data: reader.get_bytes_with_length()?.to_vec(),
        })
    }
}

wire_struct! { PlayerIdMessage { player_id: u16 } }

#[cfg(test)]
mod tests;
