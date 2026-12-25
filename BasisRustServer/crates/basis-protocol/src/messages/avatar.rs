use super::{BasisDeserialize, BasisSerialize};
use crate::avatar::BitQuality;
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq)]
pub struct ClientAvatarChangeMessage {
    pub load_mode: u8,
    pub byte_array: Vec<u8>,
    pub local_avatar_index: u8,
    pub arm_scale: f32,
    pub leg_scale: f32,
    pub torso_scale: f32,
}

impl BasisSerialize for ClientAvatarChangeMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.load_mode);
        writer.put_bytes_with_length(&self.byte_array)?;
        writer.put_u8(self.local_avatar_index);
        writer.put_u16(compress_fit_scale(self.arm_scale));
        writer.put_u16(compress_fit_scale(self.leg_scale));
        writer.put_u16(compress_fit_scale(self.torso_scale));
        Ok(())
    }
}

impl BasisDeserialize for ClientAvatarChangeMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let load_mode = reader.get_u8()?;
        let len = reader.get_u16()? as usize;
        let byte_array = reader.get_bytes(len)?.to_vec();
        let local_avatar_index = reader.get_u8()?;
        let arm_scale = decompress_fit_scale(reader.get_u16()?);
        let leg_scale = decompress_fit_scale(reader.get_u16()?);
        let torso_scale = decompress_fit_scale(reader.get_u16()?);
        Ok(Self {
            load_mode,
            byte_array,
            local_avatar_index,
            arm_scale,
            leg_scale,
            torso_scale,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClientBodyFitMessage {
    pub arm_scale: f32,
    pub leg_scale: f32,
    pub torso_scale: f32,
}

impl BasisSerialize for ClientBodyFitMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(compress_fit_scale(self.arm_scale));
        writer.put_u16(compress_fit_scale(self.leg_scale));
        writer.put_u16(compress_fit_scale(self.torso_scale));
        Ok(())
    }
}

impl BasisDeserialize for ClientBodyFitMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            arm_scale: decompress_fit_scale(reader.get_u16()?),
            leg_scale: decompress_fit_scale(reader.get_u16()?),
            torso_scale: decompress_fit_scale(reader.get_u16()?),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerBodyFitMessage {
    pub player_id: u16,
    pub body_fit: ClientBodyFitMessage,
}

impl BasisSerialize for ServerBodyFitMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.body_fit.serialize(writer)?;
        Ok(())
    }
}

impl BasisDeserialize for ServerBodyFitMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            body_fit: ClientBodyFitMessage::deserialize(reader)?,
        })
    }
}

fn sanitize_fit_scale(value: f32) -> f32 {
    if !value.is_finite() || value <= 0.0 {
        1.0
    } else {
        value.clamp(0.5, 1.5)
    }
}

fn compress_fit_scale(value: f32) -> u16 {
    (((sanitize_fit_scale(value) - 0.5) * 65535.0) + 0.5) as u16
}

fn decompress_fit_scale(value: u16) -> f32 {
    value as f32 / 65535.0 + 0.5
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdditionalAvatarData {
    pub message_index: u8,
    pub data: Vec<u8>,
}

impl BasisSerialize for AdditionalAvatarData {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        let len = u8::try_from(self.data.len()).map_err(|_| {
            crate::io::NetWriteError::LengthOverflow {
                length: self.data.len(),
                max: usize::from(u8::MAX),
            }
        })?;
        writer.put_u8(len);
        if len > 0 {
            writer.put_u8(self.message_index);
            writer.put_bytes(&self.data);
        }
        Ok(())
    }
}

impl BasisDeserialize for AdditionalAvatarData {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let len = reader.get_u8()? as usize;
        if len == 0 {
            return Ok(Self {
                message_index: 0,
                data: Vec::new(),
            });
        }
        let message_index = reader.get_u8()?;
        Ok(Self {
            message_index,
            data: reader.get_bytes(len)?.to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalAvatarSyncMessage {
    pub data_quality_level: u8,
    pub array: Vec<u8>,
    pub additional_avatar_datas: Vec<AdditionalAvatarData>,
    pub linked_avatar_index: u8,
}

impl LocalAvatarSyncMessage {
    pub fn empty_high() -> Self {
        Self {
            data_quality_level: BitQuality::High as u8,
            array: vec![0; BitQuality::High.payload_len()],
            additional_avatar_datas: Vec::new(),
            linked_avatar_index: 0,
        }
    }

    pub fn serialize_for_channel(
        &self,
        writer: &mut NetWriter,
        has_additional_data: bool,
    ) -> WriteResult<()> {
        writer.put_bytes(&self.array);
        if has_additional_data {
            let count = u8::try_from(self.additional_avatar_datas.len()).map_err(|_| {
                crate::io::NetWriteError::LengthOverflow {
                    length: self.additional_avatar_datas.len(),
                    max: usize::from(u8::MAX),
                }
            })?;
            writer.put_u8(count);
            writer.put_u8(self.linked_avatar_index);
            for item in &self.additional_avatar_datas {
                item.serialize(writer)?;
            }
        }
        Ok(())
    }
}

impl BasisSerialize for LocalAvatarSyncMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.data_quality_level);
        writer.put_bytes(&self.array);
        let count = u8::try_from(self.additional_avatar_datas.len()).map_err(|_| {
            crate::io::NetWriteError::LengthOverflow {
                length: self.additional_avatar_datas.len(),
                max: usize::from(u8::MAX),
            }
        })?;
        writer.put_u8(count);
        if !self.additional_avatar_datas.is_empty() {
            writer.put_u8(self.linked_avatar_index);
            for item in &self.additional_avatar_datas {
                item.serialize(writer)?;
            }
        }
        Ok(())
    }
}

impl BasisDeserialize for LocalAvatarSyncMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let data_quality_level = reader.get_u8()?;
        let payload_len = match data_quality_level {
            0 => BitQuality::VeryLow.payload_len(),
            1 => BitQuality::Low.payload_len(),
            2 => BitQuality::Medium.payload_len(),
            _ => BitQuality::High.payload_len(),
        };
        let array = reader.get_bytes(payload_len)?.to_vec();
        let count = reader.get_u8()? as usize;
        let minimum_bytes = count.saturating_add(usize::from(count > 0));
        if minimum_bytes > reader.remaining() {
            return Err(crate::io::NetReadError::Underflow {
                needed: minimum_bytes,
                remaining: reader.remaining(),
            });
        }
        let linked_avatar_index = if count > 0 { reader.get_u8()? } else { 0 };
        let mut additional_avatar_datas = Vec::with_capacity(count);
        for _ in 0..count {
            additional_avatar_datas.push(AdditionalAvatarData::deserialize(reader)?);
        }
        Ok(Self {
            data_quality_level,
            array,
            additional_avatar_datas,
            linked_avatar_index,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvatarDataMessage {
    pub player_id: u16,
    pub avatar_link_index: u8,
    pub message_index: u8,
    pub recipients: Vec<u16>,
    pub payload: Vec<u8>,
}

impl BasisSerialize for AvatarDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_u8(self.avatar_link_index);
        writer.put_u8(self.message_index);
        writer.put_u16_count(self.recipients.len())?;
        for recipient in &self.recipients {
            writer.put_u16(*recipient);
        }
        writer.put_bytes(&self.payload);
        Ok(())
    }
}

impl BasisDeserialize for AvatarDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let player_id = reader.get_u16()?;
        let avatar_link_index = reader.get_u8()?;
        let message_index = reader.get_u8()?;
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
            player_id,
            avatar_link_index,
            message_index,
            recipients,
            payload: reader.remaining_slice().to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteAvatarDataMessage {
    pub player_id: u16,
    pub avatar_link_index: u8,
    pub message_index: u8,
    pub payload: Vec<u8>,
}

impl BasisSerialize for RemoteAvatarDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_u8(self.avatar_link_index);
        writer.put_u8(self.message_index);
        writer.put_bytes(&self.payload);
        Ok(())
    }
}

impl BasisDeserialize for RemoteAvatarDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            avatar_link_index: reader.get_u8()?,
            message_index: reader.get_u8()?,
            payload: reader.remaining_slice().to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerAvatarChangeMessage {
    pub player_id: u16,
    pub client_avatar_change_message: ClientAvatarChangeMessage,
}

impl BasisSerialize for ServerAvatarChangeMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.client_avatar_change_message.serialize(writer)?;
        Ok(())
    }
}

impl BasisDeserialize for ServerAvatarChangeMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            client_avatar_change_message: ClientAvatarChangeMessage::deserialize(reader)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerAvatarDataMessage {
    pub player_id: u16,
    pub avatar_data_message: RemoteAvatarDataMessage,
}

impl BasisSerialize for ServerAvatarDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.avatar_data_message.serialize(writer)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvatarLoadDataMessage {
    pub message_index: u8,
    pub who_sent_us_this: u16,
    pub payload: Vec<u8>,
}

impl BasisSerialize for AvatarLoadDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.message_index);
        writer.put_u16(self.who_sent_us_this);
        writer.put_bytes_with_length(&self.payload)?;
        Ok(())
    }
}

impl BasisDeserialize for AvatarLoadDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let message_index = reader.get_u8()?;
        let who_sent_us_this = reader.get_u16()?;
        let len = reader.get_u16()? as usize;
        Ok(Self {
            message_index,
            who_sent_us_this,
            payload: reader.get_bytes(len)?.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests;
