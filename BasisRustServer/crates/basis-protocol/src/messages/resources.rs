use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq)]
pub struct LocalLoadResource {
    pub mode: u8,
    pub loaded_net_id: String,
    pub unlock_password: String,
    pub combined_url: String,
    pub uuid_of_creator: String,
    pub is_admin_locked: bool,
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub quaternion_x: f32,
    pub quaternion_y: f32,
    pub quaternion_z: f32,
    pub quaternion_w: f32,
    pub scale_x: f32,
    pub scale_y: f32,
    pub scale_z: f32,
    pub persist: bool,
    pub static_resource: bool,
    pub static_admin_locked: bool,
    pub modify_scale: bool,
    pub load_strategy: u8,
}

impl BasisSerialize for LocalLoadResource {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.mode);
        writer.put_string(&self.loaded_net_id)?;
        writer.put_string(&self.unlock_password)?;
        writer.put_string(&self.combined_url)?;
        writer.put_string(&self.uuid_of_creator)?;
        writer.put_bool(self.is_admin_locked);
        writer.put_bool(self.persist);
        writer.put_bool(self.static_resource);
        writer.put_bool(self.static_admin_locked);
        writer.put_bool(self.modify_scale);
        writer.put_u8(self.load_strategy);
        if self.mode == 0 {
            writer.put_f32(self.position_x);
            writer.put_f32(self.position_y);
            writer.put_f32(self.position_z);
            writer.put_f32(self.quaternion_x);
            writer.put_f32(self.quaternion_y);
            writer.put_f32(self.quaternion_z);
            writer.put_f32(self.quaternion_w);
            writer.put_f32(self.scale_x);
            writer.put_f32(self.scale_y);
            writer.put_f32(self.scale_z);
        }
        Ok(())
    }
}

impl BasisDeserialize for LocalLoadResource {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let mode = reader.get_u8()?;
        let loaded_net_id = reader.get_string()?;
        let unlock_password = reader.get_string()?;
        let combined_url = reader.get_string()?;
        let uuid_of_creator = reader.get_string()?;
        let is_admin_locked = reader.get_bool()?;
        let persist = reader.get_bool()?;
        let static_resource = reader.get_bool()?;
        let static_admin_locked = reader.get_bool()?;
        let modify_scale = reader.get_bool()?;
        let load_strategy = reader.get_u8()?;
        let mut value = Self {
            mode,
            loaded_net_id,
            unlock_password,
            combined_url,
            uuid_of_creator,
            is_admin_locked,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
            quaternion_x: 0.0,
            quaternion_y: 0.0,
            quaternion_z: 0.0,
            quaternion_w: 1.0,
            scale_x: 1.0,
            scale_y: 1.0,
            scale_z: 1.0,
            persist,
            static_resource,
            static_admin_locked,
            modify_scale,
            load_strategy,
        };
        value.mode = mode;
        if mode == 0 {
            value.position_x = reader.get_f32()?;
            value.position_y = reader.get_f32()?;
            value.position_z = reader.get_f32()?;
            value.quaternion_x = reader.get_f32()?;
            value.quaternion_y = reader.get_f32()?;
            value.quaternion_z = reader.get_f32()?;
            value.quaternion_w = reader.get_f32()?;
            value.scale_x = reader.get_f32()?;
            value.scale_y = reader.get_f32()?;
            value.scale_z = reader.get_f32()?;
        }
        Ok(value)
    }
}

pub type ResourceManagementMessage = LocalLoadResource;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModifyResource {
    pub loaded_net_id: String,
    pub mode: u8,
    pub static_resource: bool,
    pub static_admin_locked: bool,
}

impl BasisSerialize for ModifyResource {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_string(&self.loaded_net_id)?;
        writer.put_u8(self.mode);
        writer.put_bool(self.static_resource);
        writer.put_bool(self.static_admin_locked);
        Ok(())
    }
}

impl BasisDeserialize for ModifyResource {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            loaded_net_id: reader.get_string()?,
            mode: reader.get_u8()?,
            static_resource: reader.get_bool()?,
            static_admin_locked: reader.get_bool()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnloadResource {
    pub mode: u8,
    pub loaded_net_id: String,
}

impl BasisSerialize for UnloadResource {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.mode);
        writer.put_string(&self.loaded_net_id)?;
        Ok(())
    }
}

impl BasisDeserialize for UnloadResource {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            mode: reader.get_u8()?,
            loaded_net_id: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreloadReadyMessage {
    pub loaded_net_id: String,
    pub is_ready: bool,
}

impl BasisSerialize for PreloadReadyMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_string(&self.loaded_net_id)?;
        writer.put_bool(self.is_ready);
        Ok(())
    }
}

impl BasisDeserialize for PreloadReadyMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            loaded_net_id: reader.get_string()?,
            is_ready: reader.get_bool()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnPreloadedMessage {
    pub loaded_net_id: String,
}

impl BasisSerialize for SpawnPreloadedMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_string(&self.loaded_net_id)?;
        Ok(())
    }
}

impl BasisDeserialize for SpawnPreloadedMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            loaded_net_id: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerLibraryItem {
    pub mode: u8,
    pub url: String,
    pub password: String,
}

impl BasisSerialize for ServerLibraryItem {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.mode);
        writer.put_string(&self.url)?;
        writer.put_string(&self.password)?;
        Ok(())
    }
}

impl BasisDeserialize for ServerLibraryItem {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            mode: reader.get_u8()?,
            url: reader.get_string()?,
            password: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerLibraryMessage {
    pub items: Vec<ServerLibraryItem>,
}

impl BasisSerialize for ServerLibraryMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16_count(self.items.len())?;
        for item in &self.items {
            item.serialize(writer)?;
        }
        Ok(())
    }
}

impl BasisDeserialize for ServerLibraryMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let count = reader.get_u16()? as usize;
        // One mode byte plus two empty-string prefixes is the smallest item.
        if count > reader.remaining() / 5 {
            return Err(crate::io::NetReadError::Underflow {
                needed: count.saturating_mul(5),
                remaining: reader.remaining(),
            });
        }
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(ServerLibraryItem::deserialize(reader)?);
        }
        Ok(Self { items })
    }
}

#[cfg(test)]
mod tests;
