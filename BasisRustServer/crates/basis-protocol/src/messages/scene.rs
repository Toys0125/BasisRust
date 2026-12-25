use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SceneDataMessage {
    pub message_index: u16,
    pub recipients: Vec<u16>,
    pub payload: Vec<u8>,
}

impl BasisSerialize for SceneDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.message_index);
        writer.put_u16_count(self.recipients.len())?;
        for recipient in &self.recipients {
            writer.put_u16(*recipient);
        }
        writer.put_bytes(&self.payload);
        Ok(())
    }
}

impl BasisDeserialize for SceneDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let message_index = reader.get_u16()?;
        let count = reader.get_u16()? as usize;
        if count > reader.remaining() / 2 {
            return Err(crate::io::NetReadError::Underflow {
                needed: count.saturating_mul(2),
                remaining: reader.remaining(),
            });
        }
        let mut recipients = Vec::with_capacity(count);
        for _ in 0..count {
            recipients.push(reader.get_u16()?);
        }
        Ok(Self {
            message_index,
            recipients,
            payload: reader.remaining_slice().to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSceneDataMessage {
    pub message_index: u16,
    pub payload: Vec<u8>,
}

impl BasisSerialize for RemoteSceneDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.message_index);
        writer.put_bytes(&self.payload);
        Ok(())
    }
}

impl BasisDeserialize for RemoteSceneDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            message_index: reader.get_u16()?,
            payload: reader.remaining_slice().to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSceneDataMessage {
    pub player_id: u16,
    pub scene_data_message: RemoteSceneDataMessage,
}

impl BasisSerialize for ServerSceneDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.scene_data_message.serialize(writer)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
