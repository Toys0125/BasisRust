use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasisMessageDescriptor {
    pub id: u16,
    pub version: u8,
    pub channel: u8,
    pub flags: u8,
    pub name: String,
}

impl BasisSerialize for BasisMessageDescriptor {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16(self.id);
        writer.put_u8(self.version);
        writer.put_u8(self.channel);
        writer.put_u8(self.flags);
        writer.put_string(&self.name)?;
        Ok(())
    }
}

impl BasisDeserialize for BasisMessageDescriptor {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            id: reader.get_u16()?,
            version: reader.get_u8()?,
            channel: reader.get_u8()?,
            flags: reader.get_u8()?,
            name: reader.get_string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasisMessageSupply {
    pub descriptors: Vec<BasisMessageDescriptor>,
}

impl BasisSerialize for BasisMessageSupply {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16_count(self.descriptors.len())?;
        for descriptor in &self.descriptors {
            descriptor.serialize(writer)?;
        }
        Ok(())
    }
}

impl BasisDeserialize for BasisMessageSupply {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let count = reader.get_u16()? as usize;
        // Each descriptor needs five fixed bytes and an empty string prefix.
        // Reject impossible counts before reserving memory.
        if count > reader.remaining() / 7 {
            return Err(crate::io::NetReadError::Underflow {
                needed: count.saturating_mul(7),
                remaining: reader.remaining(),
            });
        }
        let mut descriptors = Vec::with_capacity(count);
        for _ in 0..count {
            descriptors.push(BasisMessageDescriptor::deserialize(reader)?);
        }
        Ok(Self { descriptors })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasisMessageSubscribe {
    pub ids: Vec<u16>,
}

impl BasisSerialize for BasisMessageSubscribe {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u16_count(self.ids.len())?;
        for id in &self.ids {
            writer.put_u16(*id);
        }
        Ok(())
    }
}

impl BasisDeserialize for BasisMessageSubscribe {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let count = reader.get_u16()? as usize;
        if count.saturating_mul(2) > reader.remaining() {
            return Err(crate::io::NetReadError::Underflow {
                needed: count.saturating_mul(2),
                remaining: reader.remaining(),
            });
        }
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            ids.push(reader.get_u16()?);
        }
        Ok(Self { ids })
    }
}

pub fn core_message_supply() -> BasisMessageSupply {
    const CORE_VERSION: u8 = 1;
    const CORE: &[(u8, &str)] = &[
        (0, "basis.core.auth.identity"),
        (1, "basis.core.metadata"),
        (2, "basis.core.disconnection"),
        (3, "basis.core.voice"),
        (4, "basis.core.voice.announce"),
        (5, "basis.core.voice.recipients"),
        (6, "basis.core.avatar.verylow"),
        (7, "basis.core.avatar.verylow.additional"),
        (8, "basis.core.avatar.low"),
        (9, "basis.core.avatar.low.additional"),
        (10, "basis.core.avatar.medium"),
        (11, "basis.core.avatar.medium.additional"),
        (12, "basis.core.avatar.high"),
        (13, "basis.core.avatar.high.additional"),
        (14, "basis.core.avatar.change"),
        (15, "basis.core.avatar.data"),
        (16, "basis.core.player.create"),
        (17, "basis.core.player.create.bulk"),
        (18, "basis.core.chat"),
        (19, "basis.core.ownership.get"),
        (20, "basis.core.ownership.change"),
        (21, "basis.core.ownership.remove"),
        (22, "basis.core.netid.assign"),
        (23, "basis.core.netid.assigns"),
        (24, "basis.core.scene.data"),
        (25, "basis.core.resource.load"),
        (26, "basis.core.resource.unload"),
        (27, "basis.core.resource.preloadready"),
        (28, "basis.core.resource.spawnpreloaded"),
        (29, "basis.core.contentshare"),
        (30, "basis.core.avatar.delta"),
        (31, "basis.core.serverbound"),
        (32, "basis.core.storage"),
        (34, "basis.core.admin"),
        (35, "basis.core.statistics"),
        (36, "basis.core.camera.pip.state"),
        (37, "basis.core.camera.pip.position"),
        (38, "basis.core.events"),
        (39, "basis.core.voice.recipients.large"),
        (40, "basis.core.voice.large"),
        (41, "basis.core.avatar.verylow.large"),
        (42, "basis.core.avatar.verylow.additional.large"),
        (43, "basis.core.avatar.low.large"),
        (44, "basis.core.avatar.low.additional.large"),
        (45, "basis.core.avatar.medium.large"),
        (46, "basis.core.avatar.medium.additional.large"),
        (47, "basis.core.avatar.high.large"),
        (48, "basis.core.avatar.high.additional.large"),
        (49, "basis.core.voice.recipients.inverted"),
        (50, "basis.core.voice.recipients.inverted.large"),
        (51, "basis.core.voice.recipients.bitfield"),
        (52, "basis.core.avatar.bundle.compressed"),
        (53, "basis.core.library"),
        (54, "basis.core.p2p"),
        (55, "basis.core.resource.modify"),
        (56, "basis.core.scene.direct"),
        (57, "basis.core.scene.direct.server"),
        (58, "basis.core.avatar.direct"),
        (59, "basis.core.avatar.direct.server"),
        (60, "basis.core.registry.control"),
    ];
    BasisMessageSupply {
        descriptors: CORE
            .iter()
            .map(|(channel, name)| BasisMessageDescriptor {
                id: *channel as u16,
                version: CORE_VERSION,
                channel: *channel,
                flags: 0,
                name: (*name).to_owned(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests;
