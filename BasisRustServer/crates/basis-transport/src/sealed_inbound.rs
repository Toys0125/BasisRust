//! Protocol-56 client-to-server LiteNetLib packet layer. Only inbound traffic is
//! sealed; the server's challenge and subsequent outbound packets stay cleartext.
use crate::PacketProperty;
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce, Tag,
};
#[cfg(test)]
use std::borrow::Cow;

const OVERHEAD: usize = 24; // Poly1305 tag (16) + little-endian counter (8)
const WINDOW_SIZE: usize = 1024;

#[derive(Default)]
pub(crate) struct ReplayWindow {
    highest: u64,
    seen: [u64; WINDOW_SIZE / 64],
}

impl ReplayWindow {
    fn could_accept(&self, counter: u64) -> bool {
        counter > 0
            && (counter > self.highest
                || (self.highest - counter < WINDOW_SIZE as u64 && !self.is_set(counter)))
    }

    fn is_set(&self, counter: u64) -> bool {
        let index = (counter as usize) % WINDOW_SIZE;
        self.seen[index / 64] & (1u64 << (index % 64)) != 0
    }

    fn accept(&mut self, counter: u64) {
        if counter > self.highest {
            if counter - self.highest >= WINDOW_SIZE as u64 {
                self.seen.fill(0);
            } else {
                for n in (self.highest + 1)..counter {
                    let index = (n as usize) % WINDOW_SIZE;
                    self.seen[index / 64] &= !(1u64 << (index % 64));
                }
            }
            self.highest = counter;
        }
        let index = (counter as usize) % WINDOW_SIZE;
        self.seen[index / 64] |= 1u64 << (index % 64);
    }
}

#[derive(Default)]
pub(crate) enum InboundSeal {
    #[default]
    Plain,
    AwaitingKey,
    Active {
        cipher: ChaCha20Poly1305,
        window: ReplayWindow,
        proven: bool,
    },
}

impl std::fmt::Debug for InboundSeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain => f.write_str("Plain"),
            Self::AwaitingKey => f.write_str("AwaitingKey"),
            Self::Active { proven, .. } => {
                f.debug_struct("Active").field("proven", proven).finish()
            }
        }
    }
}

impl InboundSeal {
    pub(crate) fn activate(&mut self, key: &[u8; 32]) -> bool {
        if !matches!(self, Self::AwaitingKey) {
            return false;
        }
        *self = Self::Active {
            cipher: ChaCha20Poly1305::new(key.into()),
            window: ReplayWindow::default(),
            proven: false,
        };
        true
    }

    /// C#'s BasisPeerCipherLayer seals *every* outgoing property. Before a key is
    /// proven, non-user control datagrams can still be cleartext. After proof,
    /// only ShutdownOk may be cleartext. User packets always require a seal.
    #[cfg(test)]
    pub(crate) fn open<'a>(&mut self, packet: &'a [u8]) -> Option<Cow<'a, [u8]>> {
        let mut owned = packet.to_vec();
        let len = self.open_in_place(&mut owned)?.len();
        owned.truncate(len);
        Some(Cow::Owned(owned))
    }

    pub(crate) fn open_in_place<'a>(&mut self, packet: &'a mut [u8]) -> Option<&'a [u8]> {
        let property = PacketProperty::from_byte(*packet.first()?);
        let user_data = matches!(
            property,
            Some(
                PacketProperty::Unreliable
                    | PacketProperty::Channeled
                    | PacketProperty::Merged
                    | PacketProperty::CompactMerged
            )
        );
        match self {
            Self::Plain => Some(packet),
            Self::AwaitingKey => (!user_data).then_some(packet),
            Self::Active {
                cipher,
                window,
                proven,
            } => {
                if packet.len() > OVERHEAD {
                    let tag_start = packet.len() - OVERHEAD;
                    let counter = i64::from_le_bytes(packet[packet.len() - 8..].try_into().ok()?);
                    if counter > 0 && window.could_accept(counter as u64) {
                        let mut nonce = [0u8; 12];
                        nonce[..8].copy_from_slice(&counter.to_le_bytes());
                        let tag = *Tag::from_slice(&packet[tag_start..tag_start + 16]);
                        let header = [packet[0]];
                        if cipher
                            .decrypt_in_place_detached(
                                Nonce::from_slice(&nonce),
                                &header,
                                &mut packet[1..tag_start],
                                &tag,
                            )
                            .is_ok()
                        {
                            window.accept(counter as u64);
                            *proven = true;
                            return Some(&packet[..tag_start]);
                        }
                    }
                }
                (!user_data && (!*proven || property == Some(PacketProperty::ShutdownOk)))
                    .then_some(packet)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seal(key: &[u8; 32], packet: &[u8], counter: i64) -> Vec<u8> {
        let cipher = ChaCha20Poly1305::new(key.into());
        let mut data = packet.to_vec();
        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&counter.to_le_bytes());
        let header = [data[0]];
        let tag = cipher
            .encrypt_in_place_detached(Nonce::from_slice(&nonce), &header, &mut data[1..])
            .unwrap();
        data.extend_from_slice(&tag);
        data.extend_from_slice(&counter.to_le_bytes());
        data
    }

    #[test]
    fn rejects_cleartext_replay_tamper_and_wrong_header() {
        let key = [9; 32];
        let mut seal_state = InboundSeal::AwaitingKey;
        for property in [
            PacketProperty::Unreliable,
            PacketProperty::Channeled,
            PacketProperty::Merged,
            PacketProperty::CompactMerged,
        ] {
            assert!(seal_state.open(&[property as u8 | 0x60, 1, 2]).is_none());
        }
        assert!(seal_state.activate(&key));
        let datagram = seal(&key, &[PacketProperty::Channeled as u8, 5, 6, 7], 1);
        assert_eq!(
            seal_state.open(&datagram).unwrap().as_ref(),
            &[PacketProperty::Channeled as u8, 5, 6, 7]
        );
        assert!(seal_state.open(&datagram).is_none());
        assert!(seal_state
            .open(&[PacketProperty::Channeled as u8, 5, 6, 7])
            .is_none());
        let mut tampered = seal(&key, &[PacketProperty::Channeled as u8, 5, 6, 7], 2);
        tampered[0] = PacketProperty::Unreliable as u8;
        assert!(seal_state.open(&tampered).is_none());
        assert!(seal_state
            .open(&[PacketProperty::Ping as u8, 0, 0])
            .is_none());
        assert!(seal_state
            .open(&[PacketProperty::ShutdownOk as u8])
            .is_some());
    }

    #[test]
    fn replay_window_allows_reordering_not_replays() {
        let mut win = ReplayWindow::default();
        for counter in [1, 4, 2, 3, 2048] {
            assert!(win.could_accept(counter));
            win.accept(counter);
            assert!(!win.could_accept(counter));
        }
        assert!(!win.could_accept(1));
        assert!(!win.could_accept(0));
    }

    #[test]
    fn open_in_place_decrypts_and_preserves_unsealed_large_control_packets() {
        let key = [42; 32];
        let mut seal_state = InboundSeal::AwaitingKey;
        assert!(seal_state.activate(&key));

        // Before proof, a cleartext control packet larger than OVERHEAD
        // must pass through intact even if its trailing bytes look like a valid counter.
        let mut mtu_check = vec![PacketProperty::MtuCheck as u8; 64];
        for (i, b) in mtu_check.iter_mut().enumerate().skip(1) {
            *b = (i as u8).wrapping_mul(7);
        }
        mtu_check[56..64].copy_from_slice(&1i64.to_le_bytes());
        let expected_mtu = mtu_check.clone();
        assert_eq!(
            seal_state.open_in_place(&mut mtu_check),
            Some(expected_mtu.as_slice())
        );
        assert_eq!(mtu_check, expected_mtu);

        // Sealed user packet decrypts in place without allocating and proves the key.
        let mut datagram = seal(&key, &[PacketProperty::Unreliable as u8, 9, 10, 11, 12], 5);
        assert_eq!(
            seal_state.open_in_place(&mut datagram),
            Some(&[PacketProperty::Unreliable as u8, 9, 10, 11, 12][..])
        );
        // Once proven, cleartext control packets other than ShutdownOk are rejected.
        assert!(seal_state.open_in_place(&mut mtu_check).is_none());
    }
}
