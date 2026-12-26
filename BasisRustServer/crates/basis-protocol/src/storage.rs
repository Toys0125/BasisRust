//! BasisVR server-storage channel 32 wire format.
//! These length prefixes are raw u16 byte lengths, not LiteNetLib strings.
use crate::{
    io::{NetReadError, NetWriteError, WriteResult},
    wire::u8_enum,
    NetReader, NetWriter,
};
use unicode_general_category::{get_general_category, GeneralCategory};

pub const MAX_NAME_BYTES: usize = 64;
pub const MAX_VALUE_BYTES: usize = u16::MAX as usize;
/// A successful Get adds the operation, request ID, status, usage, limit and value length.
pub const MAX_GET_REPLY_BYTES: usize = MAX_VALUE_BYTES + 1 + 2 + 1 + 4 + 4 + 2;
pub const DEFAULT_BYTES_PER_PLAYER: usize = 16_384;
pub const MAX_BYTES_PER_PLAYER: usize = 1_048_576;

u8_enum! {
    StorageOp {
        Get = 0,
        Set = 1,
        Delete = 2,
        Keys = 3,
        Usage = 4,
        Clear = 5,
    }
}

u8_enum! {
    StorageStatus {
        Ok = 0,
        NotFound = 1,
        Denied = 2,
        Full = 3,
        RateLimited = 4,
        Invalid = 5,
        Unavailable = 6,
        Busy = 7,
        TimedOut = 8,
        NotConnected = 9,
        NotAllowed = 10,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageRequest {
    pub op: StorageOp,
    pub id: u16,
    pub scope: String,
    pub key: String,
    pub value: Vec<u8>,
}

/// Replies own their values by default. A decoder can also borrow Get data
/// from the packet for callers that consume it before recycling the buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageReply<Value = Vec<u8>> {
    pub op: StorageOp,
    pub id: u16,
    pub status: StorageStatus,
    pub used: i32,
    pub limit: i32,
    pub value: Value,
    pub keys: Vec<String>,
}

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name.trim() == name
        && !name.chars().any(|c| {
            matches!(
                get_general_category(c),
                GeneralCategory::Control
                    | GeneralCategory::Format
                    | GeneralCategory::LineSeparator
                    | GeneralCategory::ParagraphSeparator
            )
        })
}

impl StorageOp {
    fn has_key(self) -> bool {
        matches!(self, Self::Get | Self::Set | Self::Delete)
    }
}

fn read_name(reader: &mut NetReader<'_>) -> crate::io::Result<String> {
    let bytes = reader.get_bytes_with_length()?;
    if bytes.len() > MAX_NAME_BYTES {
        return Err(NetReadError::InvalidData("storage name too long"));
    }
    let name = std::str::from_utf8(bytes).map_err(|_| NetReadError::Utf8)?;
    if !valid_name(name) {
        return Err(NetReadError::InvalidData("storage name"));
    }
    Ok(name.to_owned())
}

fn read_header(reader: &mut NetReader<'_>) -> Option<(StorageOp, u16)> {
    let op = StorageOp::try_from(reader.get_u8().ok()?).ok()?;
    let id = reader.get_u16().ok()?;
    (id != 0).then_some((op, id))
}

/// Recover a correlation header even when the request body is malformed.
/// Unknown operations, truncated headers and zero IDs cannot be answered.
pub fn read_request_header(data: &[u8]) -> Option<(StorageOp, u16)> {
    read_header(&mut NetReader::new(data))
}

pub fn write_request(request: &StorageRequest) -> WriteResult<Vec<u8>> {
    write_request_borrowed(
        request.op,
        request.id,
        &request.scope,
        &request.key,
        &request.value,
    )
}

/// Encode a request directly from caller-owned buffers, including large Set values.
pub fn write_request_borrowed(
    op: StorageOp,
    id: u16,
    scope: &str,
    key: &str,
    value: &[u8],
) -> WriteResult<Vec<u8>> {
    if id == 0 {
        return Err(NetWriteError::InvalidData("zero storage request ID"));
    }
    if !valid_name(scope) || (op.has_key() && !valid_name(key)) {
        return Err(NetWriteError::InvalidData("storage name"));
    }
    let key_len = if op.has_key() { 2 + key.len() } else { 0 };
    let value_len = if op == StorageOp::Set {
        2 + value.len().min(MAX_VALUE_BYTES)
    } else {
        0
    };
    let mut writer = NetWriter::with_capacity(5 + scope.len() + key_len + value_len);
    writer.put_u8(op as u8);
    writer.put_u16(id);
    writer.put_raw_len_string(scope)?;
    if op.has_key() {
        writer.put_raw_len_string(key)?;
    }
    if op == StorageOp::Set {
        writer.put_bytes_with_length(value)?;
    }
    Ok(writer.into_vec())
}

pub fn read_request(data: &[u8]) -> Option<StorageRequest> {
    let mut reader = NetReader::new(data);
    let (op, id) = read_header(&mut reader)?;
    let scope = read_name(&mut reader).ok()?;
    let key = if op.has_key() {
        read_name(&mut reader).ok()?
    } else {
        String::new()
    };
    let value = if op == StorageOp::Set {
        reader.get_bytes_with_length().ok()?.to_vec()
    } else {
        Vec::new()
    };
    (reader.remaining() == 0).then_some(StorageRequest {
        op,
        id,
        scope,
        key,
        value,
    })
}

pub fn write_reply(reply: &StorageReply) -> WriteResult<Vec<u8>> {
    let mut writer = NetWriter::new();
    writer.put_u8(reply.op as u8);
    writer.put_u16(reply.id);
    writer.put_u8(reply.status as u8);
    writer.put_i32(reply.used);
    writer.put_i32(reply.limit);
    if reply.status == StorageStatus::Ok {
        match reply.op {
            StorageOp::Get => writer.put_bytes_with_length(&reply.value)?,
            StorageOp::Keys => {
                writer.put_u16_count(reply.keys.len())?;
                for key in &reply.keys {
                    writer.put_raw_len_string(key)?;
                }
            }
            _ => {}
        }
    }
    Ok(writer.into_vec())
}

/// Decode one complete reply. Only successful Get and Keys replies carry a body.
pub fn read_reply(data: &[u8]) -> Option<StorageReply> {
    decode_reply(data)
}

/// Decode a reply without copying the Get value. Only Keys replies allocate.
pub fn read_reply_borrowed(data: &[u8]) -> Option<StorageReply<&[u8]>> {
    decode_reply(data)
}

fn decode_reply<'a, Value: From<&'a [u8]>>(data: &'a [u8]) -> Option<StorageReply<Value>> {
    let mut reader = NetReader::new(data);
    let (op, id) = read_header(&mut reader)?;
    let status = StorageStatus::try_from(reader.get_u8().ok()?).ok()?;
    let used = reader.get_i32().ok()?;
    let limit = reader.get_i32().ok()?;
    if used < 0 || limit < 0 {
        return None;
    }
    let mut value: &[u8] = &[];
    let mut keys = Vec::new();
    if status == StorageStatus::Ok {
        match op {
            StorageOp::Get => value = reader.get_bytes_with_length().ok()?,
            // A nonempty key needs a two-byte length and at least one UTF-8 byte.
            StorageOp::Keys => keys = reader.get_vec_u16(3, read_name).ok()?,
            _ => {}
        }
    }
    (reader.remaining() == 0).then(|| StorageReply {
        op,
        id,
        status,
        used,
        limit,
        value: Value::from(value),
        keys,
    })
}

#[cfg(test)]
mod tests;
