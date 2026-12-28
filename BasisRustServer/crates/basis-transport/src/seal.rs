//! Protocol-56 uplink datagrams. The property byte is authenticated in the
//! clear. The encrypted payload is followed by a detached tag and LE counter.
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce, Tag,
};
use thiserror::Error;

const TAG_BYTES: usize = 16;
const OVERHEAD: usize = TAG_BYTES + size_of::<i64>();

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SealError {
    #[error("cannot seal an empty datagram")]
    Empty,
    #[error("client datagram encryption counter exhausted")]
    Exhausted,
    #[error("cannot encrypt client datagram")]
    Encryption,
}

/// The only production owner of an outgoing counter stream. Keep one instance
/// per negotiated key and serialize access across all send paths.
pub struct OutboundSeal {
    cipher: ChaCha20Poly1305,
    counter: i64,
}

impl std::fmt::Debug for OutboundSeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutboundSeal(<redacted>)")
    }
}

impl OutboundSeal {
    pub fn new(key: &[u8; 32]) -> Self {
        Self {
            cipher: ChaCha20Poly1305::new(key.into()),
            counter: 0,
        }
    }

    /// Reserve a fresh counter for every attempt, including retransmissions.
    pub fn seal_datagram(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, SealError> {
        if plaintext.is_empty() {
            return Err(SealError::Empty);
        }
        self.counter = self.counter.checked_add(1).ok_or(SealError::Exhausted)?;
        encrypt(&self.cipher, plaintext, self.counter)
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn test_with_counter(key: &[u8; 32], counter: i64) -> Self {
        assert!(counter >= 0);
        Self {
            counter,
            ..Self::new(key)
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn test_counter(&self) -> i64 {
        self.counter
    }
}

#[inline]
fn nonce(counter: i64) -> Nonce {
    let mut nonce = Nonce::default();
    nonce[..8].copy_from_slice(&counter.to_le_bytes());
    nonce
}

fn encrypt(
    cipher: &ChaCha20Poly1305,
    plaintext: &[u8],
    counter: i64,
) -> Result<Vec<u8>, SealError> {
    let mut packet = Vec::with_capacity(plaintext.len() + OVERHEAD);
    packet.extend_from_slice(plaintext);
    let tag = cipher
        .encrypt_in_place_detached(&nonce(counter), &plaintext[..1], &mut packet[1..])
        .map_err(|_| SealError::Encryption)?;
    packet.extend_from_slice(&tag);
    packet.extend_from_slice(&counter.to_le_bytes());
    Ok(packet)
}

/// Opening must leave a failed candidate untouched. The inbound state may
/// still need the original bytes for an unsealed control packet.
#[inline]
pub(crate) fn open_authenticated(
    cipher: &ChaCha20Poly1305,
    packet: &mut [u8],
    could_accept: impl FnOnce(u64) -> bool,
) -> Option<(usize, u64)> {
    if packet.len() <= OVERHEAD {
        return None;
    }
    let tag_start = packet.len() - OVERHEAD;
    let counter = i64::from_le_bytes(packet[tag_start + TAG_BYTES..].try_into().ok()?);
    if counter <= 0 || !could_accept(counter as u64) {
        return None;
    }
    let (data, trailer) = packet.split_at_mut(tag_start);
    let (header, payload) = data.split_at_mut(1);
    let tag = Tag::from_slice(&trailer[..TAG_BYTES]);
    cipher
        .decrypt_in_place_detached(&nonce(counter), header, payload, tag)
        .ok()?;
    Some((tag_start, counter as u64))
}

/// A detached copy for the in-process loopback capture fixtures. Reading a
/// capture must never advance the live transport's replay window.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub struct TestPacketCipher(pub(crate) ChaCha20Poly1305);

#[cfg(feature = "test-support")]
impl TestPacketCipher {
    pub fn new(key: &[u8; 32]) -> Self {
        Self(ChaCha20Poly1305::new(key.into()))
    }

    pub fn open(&self, packet: &[u8]) -> Option<Vec<u8>> {
        let mut bytes = packet.to_vec();
        let (len, _) = open_authenticated(&self.0, &mut bytes, |_| true)?;
        bytes.truncate(len);
        Some(bytes)
    }

    pub fn reseal_fixture(&self, packet: &[u8], counter: i64) -> Vec<u8> {
        assert!(!packet.is_empty() && counter > 0);
        encrypt(&self.0, packet, counter).expect("reseal test datagram")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{sealed_inbound::InboundSeal, PacketProperty};

    #[test]
    fn outbound_and_inbound_agree_on_header_only_and_payload_packets() {
        let key = [0x37; 32];
        let mut outbound = OutboundSeal::new(&key);
        let mut inbound = InboundSeal::AwaitingKey;
        assert!(inbound.activate(&key));
        assert_eq!(outbound.seal_datagram(&[]), Err(SealError::Empty));
        for (index, packet) in [
            &[PacketProperty::ShutdownOk as u8][..],
            &[PacketProperty::Unreliable as u8 | 0x40, 1, 2, 3],
        ]
        .into_iter()
        .enumerate()
        {
            let sealed = outbound.seal_datagram(packet).unwrap();
            assert_eq!(sealed[0], packet[0]);
            assert_eq!(sealed.len(), packet.len() + OVERHEAD);
            assert_eq!(
                &sealed[packet.len() + TAG_BYTES..],
                &(index as i64 + 1).to_le_bytes()
            );
            assert_eq!(inbound.open(&sealed).unwrap().as_ref(), packet);
        }
    }

    #[test]
    fn bytes_match_an_independent_v56_envelope() {
        // Python cryptography ChaCha20Poly1305 with LE counter 1, header 0x40 as
        // associated data, and the three payload bytes below.
        let expected = [
            0x40, 0x89, 0x71, 0xfb, 0x8f, 0x37, 0x2b, 0x48, 0xcb, 0x78, 0x18, 0xdb, 0x27, 0x8a,
            0xd1, 0xa9, 0x28, 0x22, 0x93, 0x31, 1, 0, 0, 0, 0, 0, 0, 0,
        ];
        let mut outbound = OutboundSeal::new(&[0x37; 32]);
        assert_eq!(outbound.seal_datagram(&[0x40, 1, 2, 3]).unwrap(), expected);
    }

    #[test]
    fn exhaustion_cannot_wrap_or_fall_back_to_cleartext() {
        let mut outbound = OutboundSeal::test_with_counter(&[1; 32], i64::MAX - 1);
        let data = [PacketProperty::Ping as u8, 0, 0];
        outbound.seal_datagram(&data).unwrap();
        for _ in 0..2 {
            assert_eq!(outbound.seal_datagram(&data), Err(SealError::Exhausted));
            assert_eq!(outbound.test_counter(), i64::MAX);
        }
    }
}
