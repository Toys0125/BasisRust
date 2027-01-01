//! Linux batching for a chunk of avatar receivers. Framing is shared with the
//! ordinary compact path. No datagrams are held past the end of the chunk.
use crate::{framing, PeerSession, Result, TransportError, TransportHandle, UnreliablePacket};
use rustix::net::{
    addr::SocketAddrArg, sendmmsg, MMsgHdr, SendAncillaryBuffer, SendFlags, SocketAddrAny,
};
use std::{cell::RefCell, io::IoSlice, ops::Range};

const LIMIT: usize = 64;

struct SendMmsgScratch {
    bytes: Vec<u8>,
    addrs: Vec<SocketAddrAny>,
}

impl Default for SendMmsgScratch {
    fn default() -> Self {
        Self {
            bytes: Vec::with_capacity(LIMIT * 1200),
            addrs: Vec::with_capacity(LIMIT),
        }
    }
}

thread_local! {
    static SENDMMSG_SCRATCH: RefCell<Option<SendMmsgScratch>> = const { RefCell::new(None) };
}

pub(crate) fn clear_current_thread_scratch() {
    SENDMMSG_SCRATCH.with(|cell| cell.take());
}

struct Batch<'a> {
    bytes: Vec<u8>,
    addrs: Vec<SocketAddrAny>,
    entries: Vec<(&'a PeerSession, Range<usize>)>,
    batched: usize,
    first_error: Option<TransportError>,
}

impl TransportHandle {
    pub(crate) fn try_send_linux_groups<'a, T: UnreliablePacket + 'a>(
        &self,
        groups: impl IntoIterator<Item = (&'a PeerSession, &'a [T])>,
        mut on_failure: impl FnMut(&PeerSession),
    ) -> (usize, Result<()>) {
        // Release the TLS borrow before emission and callbacks (which can re-enter).
        let SendMmsgScratch { bytes, addrs } = SENDMMSG_SCRATCH
            .with(|cell| cell.take())
            .unwrap_or_default();
        let mut batch = Batch {
            bytes,
            addrs,
            entries: Vec::with_capacity(LIMIT),
            batched: 0,
            first_error: None,
        };
        for (session, packets) in groups {
            if packets.is_empty() || !self.can_send_unreliable(session) {
                continue;
            }
            let mtu = session.mtu();
            let ordinary = super::gso_candidate(packets, mtu.saturating_mul(4))
                || (self.fixed_mtu
                    && !packets
                        .iter()
                        .all(|packet| self.fits_unreliable_mtu(packet)));
            #[cfg(test)]
            let ordinary = ordinary || self.send_blocked(session.state.addr);
            let result = if ordinary {
                batch.flush(self, &mut on_failure);
                self.try_send_session_many_unreliable_packets(session, packets)
                    .map(|_| ())
            } else {
                framing::emit_unreliable(
                    session.state.connection_number,
                    mtu,
                    true,
                    packets,
                    |packet| {
                        let start = batch.bytes.len();
                        batch.bytes.extend_from_slice(packet);
                        batch.entries.push((session, start..batch.bytes.len()));
                        if batch.entries.len() == LIMIT {
                            batch.flush(self, &mut on_failure);
                        }
                        Ok(())
                    },
                )
            };
            if let Err(err) = result {
                on_failure(session);
                batch.first_error.get_or_insert(err);
            }
        }
        batch.flush(self, &mut on_failure);
        batch.addrs.clear();
        if batch.bytes.capacity() <= 256 * 1024 {
            SENDMMSG_SCRATCH.with(|cell| {
                cell.replace(Some(SendMmsgScratch {
                    bytes: batch.bytes,
                    addrs: batch.addrs,
                }));
            });
        }
        (batch.batched, batch.first_error.map_or(Ok(()), Err))
    }
}

impl Batch<'_> {
    fn flush(&mut self, handle: &TransportHandle, on_failure: &mut impl FnMut(&PeerSession)) {
        if self.entries.is_empty() {
            return;
        }
        self.entries
            .retain(|(session, _)| handle.can_send_unreliable(session));
        let sent = if self.entries.len() > 1 {
            self.addrs.clear();
            let mut slices = [IoSlice::new(&[]); LIMIT];
            let mut controls: [SendAncillaryBuffer<'_, '_, '_>; LIMIT] =
                std::array::from_fn(|_| SendAncillaryBuffer::default());
            let count = self.entries.len();
            let slices = &mut slices[..count];
            for (slice, (session, range)) in slices.iter_mut().zip(&self.entries) {
                self.addrs.push(session.state.addr.as_any());
                *slice = IoSlice::new(&self.bytes[range.clone()]);
            }
            let mut messages = Vec::with_capacity(count);
            for ((addr, slice), control) in self
                .addrs
                .iter()
                .zip(slices.chunks_exact_mut(1))
                .zip(controls[..count].iter_mut())
            {
                messages.push(MMsgHdr::new_with_addr(addr, slice, control));
            }
            sendmmsg(
                handle.synchronous_sender.as_ref().unwrap().as_ref(),
                &mut messages,
                SendFlags::DONTWAIT,
            )
            .unwrap_or(0)
        } else {
            0
        };
        if sent > 0 {
            handle.record_raw_sent(sent, || {
                self.entries[..sent]
                    .iter()
                    .map(|(_, range)| range.len())
                    .sum()
            });
        }
        self.batched += sent;
        // Linux can return a short successful prefix. Never replay it. The
        // ordinary nonblocking path accounts for WouldBlock on the remainder.
        for (session, range) in &self.entries[sent..] {
            if !handle.can_send_unreliable(session) {
                continue;
            }
            if let Err(err) =
                handle.try_send_non_reliable_raw_to(&self.bytes[range.clone()], session.state.addr)
            {
                // A hard error for one destination must not discard the rest of the chunk.
                on_failure(session);
                self.first_error.get_or_insert(err);
            }
        }
        self.entries.clear();
        self.bytes.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_reclaim_drops_sendmmsg_capacity_without_reallocating() {
        SENDMMSG_SCRATCH.with(|cell| {
            cell.replace(Some(SendMmsgScratch::default()));
            assert!(cell.borrow().as_ref().unwrap().bytes.capacity() >= LIMIT * 1200);
        });
        crate::clear_current_thread_send_scratch();
        SENDMMSG_SCRATCH.with(|cell| assert!(cell.borrow().is_none()));
    }
}
