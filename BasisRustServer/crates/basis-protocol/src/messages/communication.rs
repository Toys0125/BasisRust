use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub payload: Vec<u8>,
    pub play_notification_sound: bool,
}

impl BasisSerialize for ChatMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        let len = self.payload.len().min(512);
        writer.put_u16(len as u16);
        writer.put_bytes(&self.payload[..len]);
        writer.put_bool(self.play_notification_sound);
        Ok(())
    }
}

impl BasisDeserialize for ChatMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let wire_len = reader.get_u16()? as usize;
        let len = wire_len.min(512);
        let payload = reader.get_bytes(len)?.to_vec();
        reader.get_bytes((wire_len - len).min(reader.remaining()))?;
        Ok(Self {
            payload,
            play_notification_sound: reader.remaining() == 0 || reader.get_bool()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerChatMessage {
    pub player_id: u16,
    pub chat_message: ChatMessage,
}

impl BasisSerialize for ServerChatMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        self.chat_message.serialize(writer)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioSegmentDataMessage {
    pub audio_segment: Vec<u8>,
}

impl BasisDeserialize for AudioSegmentDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            audio_segment: reader.remaining_slice().to_vec(),
        })
    }
}

impl BasisSerialize for AudioSegmentDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_bytes(&self.audio_segment);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerAudioSegmentMessage {
    pub player_id: u16,
    pub audio_segment: Vec<u8>,
}

impl ServerAudioSegmentMessage {
    pub fn serialize_borrowed(
        writer: &mut NetWriter,
        player_id: u16,
        audio_segment: &[u8],
        large_id: bool,
    ) {
        if large_id {
            writer.put_u16(player_id);
        } else {
            writer.put_u8(player_id as u8);
        }
        writer.put_bytes(audio_segment);
    }

    pub fn serialize_with_id_size(&self, writer: &mut NetWriter, large_id: bool) {
        Self::serialize_borrowed(writer, self.player_id, &self.audio_segment, large_id);
    }
}

impl BasisSerialize for ServerAudioSegmentMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        Self::serialize_borrowed(writer, self.player_id, &self.audio_segment, true);
        Ok(())
    }
}

impl BasisDeserialize for ServerAudioSegmentMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            audio_segment: AudioSegmentDataMessage::deserialize(reader)?.audio_segment,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoiceReceiversMessage {
    pub users: Vec<u16>,
}

impl VoiceReceiversMessage {
    pub fn serialize(&self, writer: &mut NetWriter, large_count: bool) -> WriteResult<()> {
        Self::serialize_borrowed(writer, &self.users, large_count)
    }

    /// The small and large channels differ only in the width of the count.
    /// Preserve the client's cap at the largest count representable by the channel.
    pub fn serialize_borrowed(
        writer: &mut NetWriter,
        users: &[u16],
        large_count: bool,
    ) -> WriteResult<()> {
        let max = if large_count {
            u16::MAX as usize
        } else {
            u8::MAX as usize
        };
        let users = &users[..users.len().min(max)];
        if large_count {
            writer.put_u16_count(users.len())?;
        } else {
            writer.put_u8(users.len() as u8);
        }
        for &user in users {
            writer.put_u16(user);
        }
        Ok(())
    }

    pub fn deserialize(reader: &mut NetReader<'_>, large_count: bool) -> ReadResult<Self> {
        let users = if large_count {
            reader.get_vec_u16(2, NetReader::get_u16)?
        } else {
            let count = usize::from(reader.get_u8()?);
            reader.get_vec(count, 2, NetReader::get_u16)?
        };
        Ok(Self { users })
    }
}

#[cfg(test)]
mod tests;
