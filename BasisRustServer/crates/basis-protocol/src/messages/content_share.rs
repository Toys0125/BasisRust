use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ContentShareType {
    Avatar = 0,
    Prop = 1,
    World = 2,
    Server = 3,
    DollyTrack = 4,
    Link = 5,
    Text = 6,
    Folder = 7,
    Setting = 8,
}

impl From<u8> for ContentShareType {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Prop,
            2 => Self::World,
            3 => Self::Server,
            4 => Self::DollyTrack,
            5 => Self::Link,
            6 => Self::Text,
            7 => Self::Folder,
            8 => Self::Setting,
            _ => Self::Avatar,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContentShareMessage {
    pub sphere_net_id: String,
    pub content_url: String,
    pub unlock_password: String,
    pub content_type: ContentShareType,
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
}

impl BasisSerialize for ContentShareMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_string(&self.sphere_net_id)?;
        writer.put_string(&self.content_url)?;
        writer.put_string(&self.unlock_password)?;
        writer.put_u8(self.content_type as u8);
        writer.put_f32(self.position_x);
        writer.put_f32(self.position_y);
        writer.put_f32(self.position_z);
        Ok(())
    }
}

impl BasisDeserialize for ContentShareMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            sphere_net_id: reader.get_string()?,
            content_url: reader.get_string()?,
            unlock_password: reader.get_string()?,
            content_type: ContentShareType::from(reader.get_u8()?),
            position_x: reader.get_f32()?,
            position_y: reader.get_f32()?,
            position_z: reader.get_f32()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerContentShareMessage {
    pub player_id: u16,
    pub sharer_uuid: String,
    pub sharer_display_name: String,
    pub content_share_message: ContentShareMessage,
    /// Added in protocol 56; older receivers treat its absence as false.
    pub sharer_protected: bool,
}

impl BasisSerialize for ServerContentShareMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_string(&self.sharer_uuid)?;
        writer.put_string(&self.sharer_display_name)?;
        self.content_share_message.serialize(writer)?;
        writer.put_bool(self.sharer_protected);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentShareCleanupMessage {
    pub sphere_net_id: String,
}

impl BasisSerialize for ContentShareCleanupMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_string(&self.sphere_net_id)?;
        Ok(())
    }
}

impl BasisDeserialize for ContentShareCleanupMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            sphere_net_id: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerContentShareCleanupMessage {
    pub player_id: u16,
    pub content_share_cleanup_message: ContentShareCleanupMessage,
}

impl BasisSerialize for ServerContentShareCleanupMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.content_share_cleanup_message.serialize(writer)?;
        Ok(())
    }
}
