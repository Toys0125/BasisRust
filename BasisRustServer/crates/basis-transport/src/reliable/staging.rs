//! Per-peer datagram staging and nonblocking socket retries.
use crate::peer::PeerState;
use crate::reliable::{MAX_PENDING_DATAGRAMS_PER_PEER, MAX_PENDING_DATAGRAM_BYTES_PER_PEER};
use crate::wire::PacketProperty;
use crate::{framing, Result, TransportHandle};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Instant;

#[derive(Debug)]
pub(crate) struct StagedDatagram {
    pub(crate) bytes: Vec<u8>,
    // ACKs and keepalives have no reliable admission to wait for.
    pub(crate) oldest_generation: u64,
}

impl StagedDatagram {
    // A socket refusal retained this datagram across send turns. Its reliable frames
    // now start a fresh ACK interval. Previously sent frames keep their own deadlines.
    fn record_socket_recovery(&self, peer: &PeerState) {
        if self.oldest_generation == u64::MAX {
            return;
        }
        let sent_at = Instant::now();
        let mut pending = peer.send.pending_reliable.lock();
        let mut mark = |frame: &[u8]| {
            let Some(([tag, lo, hi, channel], _)) = frame.split_first_chunk::<4>() else {
                return;
            };
            if PacketProperty::from_byte(*tag) == Some(PacketProperty::Channeled) {
                let sequence = u16::from_le_bytes([*lo, *hi]);
                if let Some(item) = pending
                    .get_mut(channel)
                    .and_then(|queue| queue.iter_mut().find(|item| item.sequence == sequence))
                {
                    item.last_sent = sent_at;
                }
            }
        };
        // The local reliable builder emits either one bare packet or classic Merged.
        if self
            .bytes
            .first()
            .and_then(|b| PacketProperty::from_byte(*b))
            == Some(PacketProperty::Merged)
        {
            let mut entries = &self.bytes[1..];
            while let Some((size, rest)) = entries.split_first_chunk::<2>() {
                let Some((frame, tail)) =
                    rest.split_at_checked(usize::from(u16::from_le_bytes(*size)))
                else {
                    break;
                };
                mark(frame);
                entries = tail;
            }
        } else {
            mark(&self.bytes);
        }
    }
}

/// Stage complete datagrams before the socket turn. The oldest generation
/// follows each datagram across MTU boundaries and WouldBlock retries.
pub(crate) struct MergedDatagramBuilder {
    packer: framing::Packer,
    pub(crate) datagrams: Vec<StagedDatagram>,
}

impl MergedDatagramBuilder {
    pub(crate) fn new() -> Self {
        Self {
            packer: framing::Packer::new(),
            datagrams: Vec::new(),
        }
    }

    pub(crate) fn reset(&mut self, connection_number: u8, mtu: usize) {
        self.packer.reset_classic(connection_number, mtu);
        self.datagrams.clear();
    }

    pub(crate) fn push(&mut self, packet: &[u8]) {
        self.push_with_generation(packet, u64::MAX);
    }

    pub(crate) fn push_with_generation(&mut self, packet: &[u8], generation: u64) {
        let staged = &mut self.datagrams;
        self.packer.push_packet(packet, generation, |datagram| {
            staged.push(StagedDatagram {
                oldest_generation: datagram.oldest_generation,
                bytes: datagram.into_bytes(),
            });
        });
    }

    pub(crate) fn seal_datagram(&mut self) {
        if let Some(datagram) = self.packer.finish() {
            self.datagrams.push(StagedDatagram {
                oldest_generation: datagram.oldest_generation,
                bytes: datagram.into_bytes(),
            });
        }
    }

    pub(crate) fn flush_for_peer(
        &mut self,
        peer: &PeerState,
        handle: &TransportHandle,
        addr: SocketAddr,
    ) -> bool {
        self.seal_datagram();
        if !self.datagrams.is_empty() {
            append_pending_datagrams(peer, self.datagrams.drain(..));
        }
        let sent_all = peer_send_turn(peer, |datagram| {
            handle.try_send_raw_to(&datagram.bytes, addr)
        });
        if !sent_all {
            peer.mark_reliable_active();
        }
        sent_all
    }

    #[cfg(test)]
    pub(crate) fn flush_with(
        &mut self,
        peer: &PeerState,
        mut try_send: impl FnMut(&[u8]) -> bool,
    ) -> bool {
        self.seal_datagram();
        append_pending_datagrams(peer, self.datagrams.drain(..));
        peer_send_turn(peer, |datagram| Ok(try_send(&datagram.bytes)))
    }
}

/// Attempt a peer's queued UDP datagrams without waiting for socket writability. A WouldBlock
/// leaves the entire unsent suffix queued for its next fair turn; permanent socket errors retain
/// the historical drop behavior because UDP cannot be partially sent.
pub(crate) fn retry_peer_datagrams(
    peer: &PeerState,
    handle: &TransportHandle,
    addr: SocketAddr,
) -> bool {
    peer_send_turn(peer, |datagram| {
        let sent = handle.try_send_raw_to(&datagram.bytes, addr)?;
        if sent {
            datagram.record_socket_recovery(peer);
        }
        Ok(sent)
    })
}

pub(crate) fn append_pending_datagrams(
    peer: &PeerState,
    datagrams: impl IntoIterator<Item = StagedDatagram>,
) {
    let mut pending = peer.send.pending_datagrams.lock();
    let mut bytes = peer.send.pending_datagram_bytes.load(Ordering::Relaxed);
    for datagram in datagrams {
        if pending.len() >= MAX_PENDING_DATAGRAMS_PER_PEER
            || bytes.saturating_add(datagram.bytes.len()) > MAX_PENDING_DATAGRAM_BYTES_PER_PEER
        {
            // Reliable payloads have a retransmit copy in pending_reliable. Preserve the
            // existing FIFO and shed only newly built transmissions under exceptional pressure.
            continue;
        }
        bytes += datagram.bytes.len();
        pending.push_back(datagram);
    }
    peer.send
        .pending_datagram_bytes
        .store(bytes, Ordering::Relaxed);
}

pub(crate) fn try_peer_send_turn(peer: &PeerState) -> Option<parking_lot::MutexGuard<'_, ()>> {
    peer.send.reliable_send_turn.try_lock()
}

pub(crate) fn peer_send_turn(
    peer: &PeerState,
    mut try_send: impl FnMut(&StagedDatagram) -> Result<bool>,
) -> bool {
    let mut pending = peer.send.pending_datagrams.lock();
    while let Some(datagram) = pending.front() {
        match try_send(datagram) {
            Ok(true) | Err(_) => {
                if let Some(datagram) = pending.pop_front() {
                    let _ = peer.send.pending_datagram_bytes.try_update(
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                        |bytes| Some(bytes.saturating_sub(datagram.bytes.len())),
                    );
                }
            }
            Ok(false) => return false,
        }
    }
    true
}
