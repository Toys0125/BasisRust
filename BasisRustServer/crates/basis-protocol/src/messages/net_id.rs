use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetIdMessage {
    pub player_id: String,
}

impl BasisSerialize for NetIdMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        if !self.player_id.is_empty() {
            writer.put_string(&self.player_id)?;
        }
        Ok(())
    }
}

impl BasisDeserialize for NetIdMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        if reader.remaining() == 0 {
            return Ok(Self {
                player_id: String::new(),
            });
        }
        Ok(Self {
            player_id: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UshortUniqueIdMessage {
    pub unique_id_ushort: u16,
}

impl BasisSerialize for UshortUniqueIdMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.unique_id_ushort);
        Ok(())
    }
}

impl BasisDeserialize for UshortUniqueIdMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            unique_id_ushort: reader.get_u16()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerNetIdMessage {
    pub net_id_message: NetIdMessage,
    pub ushort_unique_id_message: UshortUniqueIdMessage,
}

impl BasisSerialize for ServerNetIdMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        self.net_id_message.serialize(writer)?;
        self.ushort_unique_id_message.serialize(writer)?;
        Ok(())
    }
}

impl BasisDeserialize for ServerNetIdMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            net_id_message: NetIdMessage::deserialize(reader)?,
            ushort_unique_id_message: UshortUniqueIdMessage::deserialize(reader)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerUniqueIdMessages {
    pub messages: Vec<ServerNetIdMessage>,
}

impl BasisSerialize for ServerUniqueIdMessages {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16_count(self.messages.len())?;
        for message in &self.messages {
            message.serialize(writer)?;
        }
        Ok(())
    }
}

impl BasisDeserialize for ServerUniqueIdMessages {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        // Every assignment has a string prefix followed by a u16 ID.
        Ok(Self {
            messages: reader.get_vec_u16(4, ServerNetIdMessage::deserialize)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnershipTransferMessage {
    pub player_id: u16,
    pub ownership_id: String,
}

impl BasisSerialize for OwnershipTransferMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_string(&self.ownership_id)?;
        Ok(())
    }
}

impl BasisDeserialize for OwnershipTransferMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            ownership_id: reader.get_string()?,
        })
    }
}

#[cfg(test)]
mod tests;
