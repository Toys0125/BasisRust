use super::{
    compression::decompress_deflate_bounded, ClientAvatarChangeMessage, ClientMetaDataMessage,
    LocalAvatarSyncMessage, PlayerIdMessage,
};
use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};
use flate2::{write::DeflateEncoder, Compression};
use std::io::Write;

#[derive(Debug, Clone, PartialEq)]
pub struct ReadyMessage {
    pub player_meta_data_message: ClientMetaDataMessage,
    pub client_avatar_change_message: ClientAvatarChangeMessage,
    pub local_avatar_sync_message: LocalAvatarSyncMessage,
}

impl BasisSerialize for ReadyMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        self.player_meta_data_message.serialize(writer)?;
        self.client_avatar_change_message.serialize(writer)?;
        self.local_avatar_sync_message.serialize(writer)?;
        Ok(())
    }
}

impl BasisDeserialize for ReadyMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_meta_data_message: ClientMetaDataMessage::deserialize(reader)?,
            client_avatar_change_message: ClientAvatarChangeMessage::deserialize(reader)?,
            local_avatar_sync_message: LocalAvatarSyncMessage::deserialize(reader)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerReadyBatchMessage {
    pub count: u16,
    pub payload: Vec<u8>,
}

impl ServerReadyBatchMessage {
    /// Target for combining records, not a limit on one complete READY record.
    pub const MAX_PAYLOAD_BYTES: usize = 32 * 1024;
    /// A READY record can contain three u16-length metadata strings, a
    /// u16-length avatar and 255 additional 255-byte avatar fields, plus fixed
    /// pose/header data. Keep room for all of those in a singleton batch while
    /// imposing the same hard bound on serialization and decompression.
    pub const MAX_DECODED_PAYLOAD_BYTES: usize = 512 * 1024;
    pub const MIN_COMPRESS_BYTES: usize = 256;
}

impl BasisSerialize for ServerReadyBatchMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        if self.payload.len() > Self::MAX_DECODED_PAYLOAD_BYTES {
            return Err(crate::io::NetWriteError::LengthOverflow {
                length: self.payload.len(),
                max: Self::MAX_DECODED_PAYLOAD_BYTES,
            });
        }
        let mut compressed_payload = None;
        if self.payload.len() >= Self::MIN_COMPRESS_BYTES {
            let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
            if encoder.write_all(&self.payload).is_ok() {
                if let Ok(deflated) = encoder.finish() {
                    if deflated.len() < self.payload.len() {
                        compressed_payload = Some(deflated);
                    }
                }
            }
        }

        writer.put_u16(self.count);
        writer.put_bool(compressed_payload.is_some());
        if let Some(compressed) = compressed_payload.as_ref() {
            writer.put_i32(compressed.len() as i32);
            writer.put_bytes(compressed);
        } else {
            writer.put_i32(self.payload.len() as i32);
            writer.put_bytes(&self.payload);
        }
        Ok(())
    }
}

impl BasisDeserialize for ServerReadyBatchMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let count = reader.get_u16()?;
        let compressed = reader.get_bool()?;
        let len = reader.get_i32()?;
        if len < 0 {
            return Err(crate::io::NetReadError::Underflow {
                needed: 1,
                remaining: 0,
            });
        }
        let framed = reader.get_bytes(len as usize)?;
        let payload = if compressed {
            decompress_deflate_bounded(framed, Self::MAX_DECODED_PAYLOAD_BYTES).ok_or(
                crate::io::NetReadError::Underflow {
                    needed: 1,
                    remaining: 0,
                },
            )?
        } else {
            if framed.len() > Self::MAX_DECODED_PAYLOAD_BYTES {
                return Err(crate::io::NetReadError::Underflow {
                    needed: 1,
                    remaining: 0,
                });
            }
            framed.to_vec()
        };
        Ok(Self { count, payload })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerReadyMessage {
    pub local_ready_message: ReadyMessage,
    pub player_id_message: PlayerIdMessage,
}

impl BasisSerialize for ServerReadyMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        self.player_id_message.serialize(writer)?;
        self.local_ready_message.serialize(writer)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
