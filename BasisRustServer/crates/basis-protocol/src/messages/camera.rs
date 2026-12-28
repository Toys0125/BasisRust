use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

/// The seven uncompressed floats shared by all camera picture-in-picture messages.
#[derive(Debug, Clone, PartialEq)]
pub struct PipTransform {
    pub position_x: f32,
    pub position_y: f32,
    pub position_z: f32,
    pub rotation_x: f32,
    pub rotation_y: f32,
    pub rotation_z: f32,
    pub rotation_w: f32,
}

impl Default for PipTransform {
    fn default() -> Self {
        Self {
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
            rotation_x: 0.0,
            rotation_y: 0.0,
            rotation_z: 0.0,
            rotation_w: 1.0,
        }
    }
}

impl BasisSerialize for PipTransform {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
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

impl BasisDeserialize for PipTransform {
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

pub use PipTransform as ClientCameraPipPositionMessage;

// The public messages have flat transform fields. Only their headers differ.
// State messages stop at the active flag when the camera is off.
macro_rules! pip_message {
    ($name:ident { $($field:ident: $ty:ident),+ } $(if $active:ident)?) => {
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name {
            $(pub $field: $ty,)+
            pub position_x: f32,
            pub position_y: f32,
            pub position_z: f32,
            pub rotation_x: f32,
            pub rotation_y: f32,
            pub rotation_z: f32,
            pub rotation_w: f32,
        }

        impl BasisSerialize for $name {
            fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
                $(wire_struct!(@put writer, self.$field, $ty);)+
                $(if !self.$active { return Ok(()); })?
                PipTransform {
                    position_x: self.position_x,
                    position_y: self.position_y,
                    position_z: self.position_z,
                    rotation_x: self.rotation_x,
                    rotation_y: self.rotation_y,
                    rotation_z: self.rotation_z,
                    rotation_w: self.rotation_w,
                }.serialize(writer)
            }
        }

        impl BasisDeserialize for $name {
            fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
                $(let $field = wire_struct!(@get reader, $ty)?;)+
                let transform = $(if !$active { PipTransform::default() } else)? {
                    PipTransform::deserialize(reader)?
                };
                Ok(Self {
                    $($field,)+
                    position_x: transform.position_x,
                    position_y: transform.position_y,
                    position_z: transform.position_z,
                    rotation_x: transform.rotation_x,
                    rotation_y: transform.rotation_y,
                    rotation_z: transform.rotation_z,
                    rotation_w: transform.rotation_w,
                })
            }
        }
    };
}

pip_message! { CameraPipStateMessage { player_id: u16, is_active: bool } if is_active }
pip_message! { ClientCameraPipStateMessage { is_active: bool } if is_active }
pip_message! { CameraPipPositionMessage { player_id: u16 } }

wire_struct! { CameraShutterSoundMessage { player_id: u16 } }

wire_struct! {
    CameraCountdownMessage {
        player_id: u16,
        seconds: u8,
    }
}

wire_struct! { ClientCameraCountdownMessage { seconds: u8 } }

#[cfg(test)]
mod tests;
