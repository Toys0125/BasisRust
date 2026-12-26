use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasisP2PSignalMessage {
    pub other_player_id: u16,
    pub session_token: String,
    pub ephemeral_public_key: Option<[u8; 32]>,
}

impl BasisSerialize for BasisP2PSignalMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.other_player_id);
        writer.put_string(&self.session_token)?;
        if let Some(key) = self.ephemeral_public_key {
            writer.put_u8(1);
            writer.put_bytes(&key);
        } else {
            writer.put_u8(0);
        }
        Ok(())
    }
}

impl BasisDeserialize for BasisP2PSignalMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let other_player_id = reader.get_u16()?;
        let session_token = reader.get_string()?;
        let has_key = reader.get_u8()?;
        let ephemeral_public_key = if has_key == 1 {
            let bytes = reader.get_bytes(32)?;
            let mut key = [0u8; 32];
            key.copy_from_slice(bytes);
            Some(key)
        } else {
            None
        };
        Ok(Self {
            other_player_id,
            session_token,
            ephemeral_public_key,
        })
    }
}

#[cfg(test)]
mod tests;
