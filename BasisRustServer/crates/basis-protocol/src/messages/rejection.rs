use super::{BasisDeserialize, BasisSerialize};
use crate::{
    channels::{REJECT_KIND_VERSION_MISMATCH, REJECT_MAGIC},
    io::{NetReadError, NetReader, NetWriter, Result as ReadResult, WriteResult},
};

/// The structured body of a connection rejection, after the transport header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructuredRejection {
    pub kind: u8,
    pub aux0: u16,
    pub aux1: u16,
    pub message: String,
}

impl StructuredRejection {
    fn read_header(reader: &mut NetReader<'_>) -> ReadResult<(u8, u16, u16)> {
        if reader.get_u32()? != REJECT_MAGIC {
            return Err(NetReadError::InvalidData("rejection magic"));
        }
        Ok((reader.get_u8()?, reader.get_u16()?, reader.get_u16()?))
    }

    /// Match only the fixed header, as in the v55 retry check. The human-readable
    /// reason is optional for this check and never controls version negotiation.
    pub fn is_version_mismatch(payload: &[u8], server_version: u16, client_version: u16) -> bool {
        Self::read_header(&mut NetReader::new(payload))
            == Ok((REJECT_KIND_VERSION_MISMATCH, server_version, client_version))
    }
}

impl BasisSerialize for StructuredRejection {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        writer.put_u32(REJECT_MAGIC);
        writer.put_u8(self.kind);
        writer.put_u16(self.aux0);
        writer.put_u16(self.aux1);
        writer.put_string(&self.message)
    }
}

impl BasisDeserialize for StructuredRejection {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let (kind, aux0, aux1) = Self::read_header(reader)?;
        Ok(Self {
            kind,
            aux0,
            aux1,
            message: reader.get_string()?,
        })
    }
}

#[cfg(test)]
mod tests;
