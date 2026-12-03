//! Content key exchange wire formats from BasisVR v58/v59.
//! The grant ciphertext is end-to-end authenticated by the holder and requester.
//! Relay state and grant custody are handled by basis-server-core.
use crate::io::{NetReader, NetWriter};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};

pub const MESSAGE_NAME: &str = "basis.contentkeys";
pub const MESSAGE_ID: u16 = 67;
pub const MAX_INFLIGHT_PER_HOLDER: usize = 8;
pub const MAX_PENDING_PER_REQUESTER: usize = 256;
pub const MAX_QUEUED_PER_CONTENT: usize = 8192;
pub const MAX_LIVE_REQUESTS: usize = 262144;
pub const MAX_OWNED_PER_PEER: usize = 1024;
pub const MAX_TRIES: usize = 4;
pub const REQUEST_TIMEOUT_MS: u64 = 30000;
pub const REQUEST_PREFIX: &str = "\u{1}basis-keyreq-v1:";
pub const GRANT_PREFIX: &str = "\u{1}basis-keys-v1:";
pub const SERVER_ORIGIN: u16 = u16::MAX;
pub const ID_BYTES: usize = 16;
pub const PUBLIC_KEY_BYTES: usize = 32;
pub const NONCE_BYTES: usize = 12;
pub const TAG_BYTES: usize = 16;
pub const GRANT_ENTRY_BYTES: usize = 48;
pub const MAX_GRANT_ENTRIES: usize = 64;
pub const MAX_GRANT_BYTES: usize = 2 + MAX_GRANT_ENTRIES * GRANT_ENTRY_BYTES;
pub const MAX_SEALED_BYTES: usize = MAX_GRANT_BYTES + TAG_BYTES;
pub const REASON_NONE: u8 = 0;
pub const REASON_UNKNOWN: u8 = 1;
pub const REASON_OWNER_LEFT: u8 = 2;
pub const REASON_BUSY: u8 = 3;
pub const REASON_UNAVAILABLE: u8 = 4;

pub type ContentId = [u8; ID_BYTES];
pub type PublicKey = [u8; PUBLIC_KEY_BYTES];
pub type Nonce = [u8; NONCE_BYTES];

fn hash16(label: &[u8], data: &[u8]) -> ContentId {
    let mut hash = Sha256::new();
    hash.update(label);
    hash.update(data);
    hash.finalize()[..ID_BYTES]
        .try_into()
        .expect("fixed digest")
}

pub fn content_id(url: &str, version_tag: &str) -> ContentId {
    hash16(
        b"basis-content-id-v1\n",
        format!("{url}\n{version_tag}").as_bytes(),
    )
}

pub fn commit(grant: &[u8]) -> ContentId {
    hash16(b"basis-content-commit-v1\n", grant)
}

pub fn valid_grant(grant: &[u8]) -> bool {
    let Some(count) = grant.get(..2) else {
        return false;
    };
    let count = u16::from_le_bytes([count[0], count[1]]) as usize;
    (1..=MAX_GRANT_ENTRIES).contains(&count) && grant.len() == 2 + count * GRANT_ENTRY_BYTES
}

pub fn grant_from_token(token: &str) -> Option<Vec<u8>> {
    let encoded = token.strip_prefix(GRANT_PREFIX)?;
    // Bound decoding before allocating. Upstream emits ordinary padded base64.
    if encoded.len() > MAX_GRANT_BYTES.div_ceil(3) * 4 {
        return None;
    }
    let grant = STANDARD.decode(encoded).ok()?;
    valid_grant(&grant).then_some(grant)
}

pub fn token(grant: &[u8]) -> Option<String> {
    valid_grant(grant).then(|| format!("{GRANT_PREFIX}{}", STANDARD.encode(grant)))
}

fn hex(id: &ContentId) -> String {
    id.iter().map(|byte| format!("{byte:02X}")).collect()
}

fn parse_hex(value: &str) -> Option<ContentId> {
    if value.len() != ID_BYTES * 2 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut id = [0; ID_BYTES];
    for (index, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(id)
}

pub fn marker(origin: Option<u16>, id: Option<&ContentId>) -> String {
    let mut value = REQUEST_PREFIX.to_owned();
    if let Some(origin) = origin {
        value.push_str(&origin.to_string());
    }
    if let Some(id) = id {
        value.push('/');
        value.push_str(&hex(id));
    }
    value
}

/// Parse a server-stamped reference. A bare marker must be stamped before it can
/// be resolved. The optional ID supports legacy marker forms.
pub fn parse_marker(value: &str) -> Option<(u16, Option<ContentId>)> {
    let rest = value.strip_prefix(REQUEST_PREFIX)?;
    let (origin, id) = match rest.split_once('/') {
        Some((origin, id)) => (origin, Some(parse_hex(id)?)),
        None => (rest, None),
    };
    if origin.is_empty() || !origin.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((origin.parse().ok()?, id))
}

/// Stamp a bare reference without rewriting a previously stamped origin.
pub fn with_origin(value: &str, origin: u16) -> String {
    if let Some(rest) = value.strip_prefix(REQUEST_PREFIX) {
        if rest.is_empty() || rest.starts_with('/') {
            return format!("{REQUEST_PREFIX}{origin}{rest}");
        }
    }
    value.to_owned()
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ClientMessage {
    Own {
        content_id: ContentId,
        commit: ContentId,
    },
    Have {
        commit: ContentId,
    },
    Drop {
        commit: ContentId,
    },
    Request {
        request_id: u32,
        origin: u16,
        content_id: ContentId,
        requester_public: PublicKey,
    },
    Grant {
        requester: u16,
        request_id: u32,
        holder_public: PublicKey,
        nonce: Nonce,
        sealed: Vec<u8>,
    },
    Deny {
        requester: u16,
        request_id: u32,
        reason: u8,
    },
    Bad {
        holder: u16,
        commit: ContentId,
    },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ServerMessage {
    Request {
        requester: u16,
        request_id: u32,
        commit: ContentId,
        requester_public: PublicKey,
    },
    Grant {
        holder: u16,
        request_id: u32,
        commit: ContentId,
        holder_public: PublicKey,
        nonce: Nonce,
        sealed: Vec<u8>,
    },
    Deny {
        request_id: u32,
        reason: u8,
    },
}

fn fixed<const N: usize>(r: &mut NetReader<'_>) -> Result<[u8; N]> {
    Ok(r.get_bytes(N)?.try_into().expect("fixed length"))
}

fn read_sealed(r: &mut NetReader<'_>) -> Result<Vec<u8>> {
    let count = usize::from(r.get_u16()?);
    ensure!(
        count > TAG_BYTES && count <= MAX_SEALED_BYTES,
        "invalid sealed grant length"
    );
    Ok(r.get_bytes(count)?.to_vec())
}

fn write_sealed(w: &mut NetWriter, sealed: &[u8]) -> Result<()> {
    ensure!(
        sealed.len() > TAG_BYTES && sealed.len() <= MAX_SEALED_BYTES,
        "invalid sealed grant length"
    );
    w.put_u16(sealed.len() as u16);
    w.put_bytes(sealed);
    Ok(())
}

impl ClientMessage {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = NetReader::new(bytes);
        let result = match r.get_u8()? {
            0 => Self::Own {
                content_id: fixed(&mut r)?,
                commit: fixed(&mut r)?,
            },
            1 => Self::Have {
                commit: fixed(&mut r)?,
            },
            2 => Self::Drop {
                commit: fixed(&mut r)?,
            },
            3 => Self::Request {
                request_id: r.get_u32()?,
                origin: r.get_u16()?,
                content_id: fixed(&mut r)?,
                requester_public: fixed(&mut r)?,
            },
            4 => Self::Grant {
                requester: r.get_u16()?,
                request_id: r.get_u32()?,
                holder_public: fixed(&mut r)?,
                nonce: fixed(&mut r)?,
                sealed: read_sealed(&mut r)?,
            },
            5 => Self::Deny {
                requester: r.get_u16()?,
                request_id: r.get_u32()?,
                reason: r.get_u8()?,
            },
            6 => Self::Bad {
                holder: r.get_u16()?,
                commit: fixed(&mut r)?,
            },
            _ => anyhow::bail!("unknown content-key client opcode"),
        };
        ensure!(r.remaining() == 0, "trailing content-key client data");
        Ok(result)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut w = NetWriter::new();
        match self {
            Self::Own { content_id, commit } => {
                w.put_u8(0);
                w.put_bytes(content_id);
                w.put_bytes(commit);
            }
            Self::Have { commit } => {
                w.put_u8(1);
                w.put_bytes(commit);
            }
            Self::Drop { commit } => {
                w.put_u8(2);
                w.put_bytes(commit);
            }
            Self::Request {
                request_id,
                origin,
                content_id,
                requester_public,
            } => {
                w.put_u8(3);
                w.put_u32(*request_id);
                w.put_u16(*origin);
                w.put_bytes(content_id);
                w.put_bytes(requester_public);
            }
            Self::Grant {
                requester,
                request_id,
                holder_public,
                nonce,
                sealed,
            } => {
                w.put_u8(4);
                w.put_u16(*requester);
                w.put_u32(*request_id);
                w.put_bytes(holder_public);
                w.put_bytes(nonce);
                write_sealed(&mut w, sealed)?;
            }
            Self::Deny {
                requester,
                request_id,
                reason,
            } => {
                w.put_u8(5);
                w.put_u16(*requester);
                w.put_u32(*request_id);
                w.put_u8(*reason);
            }
            Self::Bad { holder, commit } => {
                w.put_u8(6);
                w.put_u16(*holder);
                w.put_bytes(commit);
            }
        }
        Ok(w.into_vec())
    }
}

impl ServerMessage {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = NetReader::new(bytes);
        let result = match r.get_u8()? {
            3 => Self::Request {
                requester: r.get_u16()?,
                request_id: r.get_u32()?,
                commit: fixed(&mut r)?,
                requester_public: fixed(&mut r)?,
            },
            4 => Self::Grant {
                holder: r.get_u16()?,
                request_id: r.get_u32()?,
                commit: fixed(&mut r)?,
                holder_public: fixed(&mut r)?,
                nonce: fixed(&mut r)?,
                sealed: read_sealed(&mut r)?,
            },
            5 => Self::Deny {
                request_id: r.get_u32()?,
                reason: r.get_u8()?,
            },
            _ => anyhow::bail!("unknown content-key server opcode"),
        };
        ensure!(r.remaining() == 0, "trailing content-key server data");
        Ok(result)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut w = NetWriter::new();
        match self {
            Self::Request {
                requester,
                request_id,
                commit,
                requester_public,
            } => {
                w.put_u8(3);
                w.put_u16(*requester);
                w.put_u32(*request_id);
                w.put_bytes(commit);
                w.put_bytes(requester_public);
            }
            Self::Grant {
                holder,
                request_id,
                commit,
                holder_public,
                nonce,
                sealed,
            } => {
                w.put_u8(4);
                w.put_u16(*holder);
                w.put_u32(*request_id);
                w.put_bytes(commit);
                w.put_bytes(holder_public);
                w.put_bytes(nonce);
                write_sealed(&mut w, sealed)?;
            }
            Self::Deny { request_id, reason } => {
                w.put_u8(5);
                w.put_u32(*request_id);
                w.put_u8(*reason);
            }
        }
        Ok(w.into_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_preserve_existing_origin_and_reject_invalid_references() {
        let id = [0xab; ID_BYTES];
        let bare = marker(None, Some(&id));
        assert_eq!(bare, format!("{REQUEST_PREFIX}/{}", "AB".repeat(16)));
        assert_eq!(parse_marker(&bare), None);
        let stamped = with_origin(&bare, 7);
        assert_eq!(parse_marker(&stamped), Some((7, Some(id))));
        assert_eq!(with_origin(&stamped, 8), stamped);
        assert_eq!(
            parse_marker(&with_origin(REQUEST_PREFIX, 3)),
            Some((3, None))
        );
        for bad in ["-1", "+1", "65536", "1/", "1/XYZ", "1/é"] {
            assert_eq!(parse_marker(&format!("{REQUEST_PREFIX}{bad}")), None);
        }
    }

    #[test]
    fn content_id_and_commit_match_sha256_reference_vectors() {
        assert_eq!(
            hex(&content_id("https://example.invalid/avatar.bee", "v2")),
            "29FD2F14DFDCF4AB0377A9100609F03A"
        );
        let mut grant = vec![1, 0];
        grant.extend(0..48);
        assert_eq!(hex(&commit(&grant)), "EA625479A50EF63E7AAA277EEAD3D865");
    }

    #[test]
    fn grant_tokens_check_entry_count_and_size() {
        let mut grant = vec![0; 2 + GRANT_ENTRY_BYTES];
        grant[0] = 1;
        let encoded = token(&grant).unwrap();
        assert_eq!(grant_from_token(&encoded), Some(grant.clone()));
        grant[0] = 0;
        assert!(token(&grant).is_none());
        grant[0] = 65;
        assert!(token(&grant).is_none());
    }

    #[test]
    fn client_request_and_server_request_have_distinct_wire_layouts() {
        let client = ClientMessage::Request {
            request_id: 0x12345678,
            origin: 0x1234,
            content_id: [1; ID_BYTES],
            requester_public: [2; PUBLIC_KEY_BYTES],
        };
        let bytes = client.encode().unwrap();
        assert_eq!(&bytes[..7], &[3, 0x78, 0x56, 0x34, 0x12, 0x34, 0x12]);
        assert_eq!(ClientMessage::decode(&bytes).unwrap(), client);
        let server = ServerMessage::Request {
            requester: 0x1234,
            request_id: 0x12345678,
            commit: [1; ID_BYTES],
            requester_public: [2; PUBLIC_KEY_BYTES],
        };
        let bytes = server.encode().unwrap();
        assert_eq!(&bytes[..7], &[3, 0x34, 0x12, 0x78, 0x56, 0x34, 0x12]);
        assert_eq!(ServerMessage::decode(&bytes).unwrap(), server);
    }

    #[test]
    fn sealed_grant_bounds_and_truncation() {
        let grant = ClientMessage::Grant {
            requester: 7,
            request_id: 9,
            holder_public: [3; PUBLIC_KEY_BYTES],
            nonce: [4; NONCE_BYTES],
            sealed: vec![5; MAX_SEALED_BYTES],
        };
        let mut bytes = grant.encode().unwrap();
        assert_eq!(ClientMessage::decode(&bytes).unwrap(), grant);
        assert!(ClientMessage::decode(&bytes[..bytes.len() - 1]).is_err());
        bytes.push(0);
        assert!(ClientMessage::decode(&bytes).is_err());
        let server = ServerMessage::Grant {
            holder: 9,
            request_id: 3,
            commit: [1; ID_BYTES],
            holder_public: [3; PUBLIC_KEY_BYTES],
            nonce: [4; NONCE_BYTES],
            sealed: vec![0; TAG_BYTES],
        };
        assert!(server.encode().is_err());
    }
}
