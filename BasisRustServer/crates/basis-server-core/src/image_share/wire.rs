//! The image manager uses a one-byte operation followed by a 16-byte image id.
pub(super) const HEADER_BYTES: usize = 17;
pub(super) const POSE_BYTES: usize = 28;
pub(super) const TRANSFORM_BYTES: usize = HEADER_BYTES + POSE_BYTES + 4;
const MAX_OWNER_NAME_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum Opcode {
    Spawn = 1,
    Chunk = 2,
    Transform = 3,
    Despawn = 4,
    AnimationSpawn = 6,
    AnimationChunk = 7,
    CacheState = 8,
    CacheOffer = 9,
    CacheRequest = 10,
    Handover = 11,
    Persistence = 12,
}

impl Opcode {
    pub(super) fn read(payload: &[u8]) -> Option<Self> {
        Some(match *payload.first()? {
            1 => Self::Spawn,
            2 => Self::Chunk,
            3 => Self::Transform,
            4 => Self::Despawn,
            6 => Self::AnimationSpawn,
            7 => Self::AnimationChunk,
            8 => Self::CacheState,
            9 => Self::CacheOffer,
            10 => Self::CacheRequest,
            11 => Self::Handover,
            12 => Self::Persistence,
            _ => return None,
        })
    }

    pub(super) fn is_animation(self) -> bool {
        matches!(self, Self::AnimationSpawn | Self::AnimationChunk)
    }

    pub(super) fn needs_animation_permission(self) -> bool {
        self.is_animation() || self == Self::CacheRequest
    }

    pub(super) fn updates_cache_when_throttled(self) -> bool {
        matches!(self, Self::Despawn | Self::CacheRequest)
    }
}

/// Return true only for a complete client image data frame. The image upload
/// allowance is reserved for the manager's known data opcodes; control and
/// malformed messages stay subject to ordinary upload admission.
pub(super) fn is_valid_image_upload(payload: &[u8]) -> bool {
    if payload.len() < HEADER_BYTES {
        return false;
    }
    match Opcode::read(payload) {
        Some(Opcode::Spawn) => {
            let Some((chunk_count, pose_offset)) = read_spawn_header(payload) else {
                return false;
            };
            chunk_count > 0 && pose_offset.checked_add(POSE_BYTES) == Some(payload.len())
        }
        Some(Opcode::Chunk | Opcode::AnimationChunk) => {
            const CHUNK_DATA_OFFSET: usize = HEADER_BYTES + 8;
            let Some(index) = read_i32(payload, HEADER_BYTES) else {
                return false;
            };
            let Some(size) = read_i32(payload, HEADER_BYTES + 4) else {
                return false;
            };
            index >= 0
                && size >= 0
                && usize::try_from(size)
                    .ok()
                    .and_then(|size| CHUNK_DATA_OFFSET.checked_add(size))
                    == Some(payload.len())
        }
        Some(Opcode::Transform) => payload.len() == TRANSFORM_BYTES,
        Some(Opcode::Despawn) => payload.len() == HEADER_BYTES,
        Some(Opcode::AnimationSpawn) => {
            // opcode + id + format + total bytes + chunk count + epoch
            const ANIMATION_SPAWN_BYTES: usize = HEADER_BYTES + 1 + 4 + 4 + 8;
            payload.len() == ANIMATION_SPAWN_BYTES
                && read_i32(payload, HEADER_BYTES + 1 + 4).is_some_and(|count| count > 0)
                && read_i32(payload, HEADER_BYTES + 1).is_some_and(|size| size >= 0)
        }
        _ => false,
    }
}

pub(super) fn read_id(payload: &[u8]) -> Option<[u8; 16]> {
    let raw = payload.get(1..HEADER_BYTES)?;
    let mut id = [0; 16];
    id.copy_from_slice(raw);
    Some(id)
}

pub(super) fn read_i32(payload: &[u8], offset: usize) -> Option<i32> {
    let end = offset.checked_add(4)?;
    Some(i32::from_le_bytes(
        payload.get(offset..end)?.try_into().ok()?,
    ))
}

pub(super) fn read_spawn_header(payload: &[u8]) -> Option<(i32, usize)> {
    let mut offset = HEADER_BYTES.checked_add(2)?;
    let mut length: usize = 0;
    let mut shift = 0;
    loop {
        let piece = *payload.get(offset)?;
        offset += 1;
        if shift > 28 {
            return None;
        }
        length |= ((piece & 0x7f) as usize).checked_shl(shift)?;
        if piece & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    if length > MAX_OWNER_NAME_BYTES || offset.checked_add(length)? > payload.len() {
        return None;
    }
    offset += length;
    let width = read_i32(payload, offset)?;
    let height = read_i32(payload, offset.checked_add(4)?)?;
    let total_bytes = read_i32(payload, offset.checked_add(8)?)?;
    if width <= 0 || height <= 0 || total_bytes < 0 {
        return None;
    }
    offset = offset.checked_add(12)?;
    let total_chunks = read_i32(payload, offset)?;
    Some((total_chunks, offset.checked_add(4)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opcode_values_and_permissions_match_the_image_wire_format() {
        assert_eq!(Opcode::read(&[]), None);
        for byte in 0..=u8::MAX {
            let opcode = Opcode::read(&[byte]);
            assert_eq!(opcode.is_some(), matches!(byte, 1..=4 | 6..=12));
            if let Some(opcode) = opcode {
                assert_eq!(opcode as u8, byte);
                assert_eq!(opcode.is_animation(), matches!(byte, 6 | 7));
                assert_eq!(
                    opcode.needs_animation_permission(),
                    matches!(byte, 6 | 7 | 10)
                );
                assert_eq!(
                    opcode.updates_cache_when_throttled(),
                    matches!(byte, 4 | 10)
                );
            }
        }
    }
}
