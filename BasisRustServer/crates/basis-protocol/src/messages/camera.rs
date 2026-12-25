use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq)]
pub struct CameraPipStateMessage {
    pub player_id: u16,
    pub is_active: bool,
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub rotation_x: f32,
    pub rotation_y: f32,
    pub rotation_z: f32,
    pub rotation_w: f32,
}

impl BasisSerialize for CameraPipStateMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_bool(self.is_active);
        if self.is_active {
            write_pip_transform(self, writer);
        }
        Ok(())
    }
}

impl BasisDeserialize for CameraPipStateMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let player_id = reader.get_u16()?;
        let is_active = reader.get_bool()?;
        let mut message = Self {
            player_id,
            is_active,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
            rotation_x: 0.0,
            rotation_y: 0.0,
            rotation_z: 0.0,
            rotation_w: 1.0,
        };
        if is_active {
            read_pip_transform(&mut message, reader)?;
        }
        Ok(message)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClientCameraPipStateMessage {
    pub is_active: bool,
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub rotation_x: f32,
    pub rotation_y: f32,
    pub rotation_z: f32,
    pub rotation_w: f32,
}

impl BasisDeserialize for ClientCameraPipStateMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let is_active = reader.get_bool()?;
        let mut message = Self {
            is_active,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
            rotation_x: 0.0,
            rotation_y: 0.0,
            rotation_z: 0.0,
            rotation_w: 1.0,
        };
        if is_active {
            message.position_x = reader.get_f32()?;
            message.position_y = reader.get_f32()?;
            message.position_z = reader.get_f32()?;
            message.rotation_x = reader.get_f32()?;
            message.rotation_y = reader.get_f32()?;
            message.rotation_z = reader.get_f32()?;
            message.rotation_w = reader.get_f32()?;
        }
        Ok(message)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CameraPipPositionMessage {
    pub player_id: u16,
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub rotation_x: f32,
    pub rotation_y: f32,
    pub rotation_z: f32,
    pub rotation_w: f32,
}

impl BasisSerialize for CameraPipPositionMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_f32(self.position_x);
        writer.put_f32(self.position_y);
        writer.put_f32(self.position_z);
        writer.put_f32(self.rotation_x);
        writer.put_f32(self.rotation_y);
        writer.put_f32(self.rotation_z);
        writer.put_f32(self.rotation_w);
        Ok(())
    }
}

impl BasisDeserialize for CameraPipPositionMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            position_x: reader.get_f32()?,
            position_y: reader.get_f32()?,
            position_z: reader.get_f32()?,
            rotation_x: reader.get_f32()?,
            rotation_y: reader.get_f32()?,
            rotation_z: reader.get_f32()?,
            rotation_w: reader.get_f32()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClientCameraPipPositionMessage {
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub rotation_x: f32,
    pub rotation_y: f32,
    pub rotation_z: f32,
    pub rotation_w: f32,
}

impl BasisDeserialize for ClientCameraPipPositionMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            position_x: reader.get_f32()?,
            position_y: reader.get_f32()?,
            position_z: reader.get_f32()?,
            rotation_x: reader.get_f32()?,
            rotation_y: reader.get_f32()?,
            rotation_z: reader.get_f32()?,
            rotation_w: reader.get_f32()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CameraShutterSoundMessage {
    pub player_id: u16,
}

impl BasisSerialize for CameraShutterSoundMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        Ok(())
    }
}

impl BasisDeserialize for CameraShutterSoundMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CameraCountdownMessage {
    pub player_id: u16,
    pub seconds: u8,
}

impl BasisSerialize for CameraCountdownMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.player_id);
        writer.put_u8(self.seconds);
        Ok(())
    }
}

impl BasisDeserialize for CameraCountdownMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_id: reader.get_u16()?,
            seconds: reader.get_u8()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientCameraCountdownMessage {
    pub seconds: u8,
}

impl BasisSerialize for ClientCameraCountdownMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u8(self.seconds);
        Ok(())
    }
}

impl BasisDeserialize for ClientCameraCountdownMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            seconds: reader.get_u8()?,
        })
    }
}

fn write_pip_transform(message: &CameraPipStateMessage, writer: &mut NetWriter) {
    writer.put_f32(message.position_x);
    writer.put_f32(message.position_y);
    writer.put_f32(message.position_z);
    writer.put_f32(message.rotation_x);
    writer.put_f32(message.rotation_y);
    writer.put_f32(message.rotation_z);
    writer.put_f32(message.rotation_w);
}

fn read_pip_transform(
    message: &mut CameraPipStateMessage,
    reader: &mut NetReader<'_>,
) -> ReadResult<()> {
    message.position_x = reader.get_f32()?;
    message.position_y = reader.get_f32()?;
    message.position_z = reader.get_f32()?;
    message.rotation_x = reader.get_f32()?;
    message.rotation_y = reader.get_f32()?;
    message.rotation_z = reader.get_f32()?;
    message.rotation_w = reader.get_f32()?;
    Ok(())
}

#[cfg(test)]
mod tests;
