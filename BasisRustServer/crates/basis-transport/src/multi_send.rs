//! Linux batching for a chunk of avatar receivers. Framing is shared with the
//! ordinary compact path. No datagrams are held past the end of the chunk.
use super::{
    DeliveryMethod, PeerSession, Result, TransportError, TransportHandle, UnreliablePacket,
};
use rustix::net::{
    addr::SocketAddrArg, sendmmsg, MMsgHdr, SendAncillaryBuffer, SendFlags, SocketAddrAny,
};
use std::{cell::RefCell, io::IoSlice, ops::Range, sync::atomic::Ordering};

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
    static SENDMMSG_SCRATCH: RefCell<SendMmsgScratch> = RefCell::new(SendMmsgScratch::default());
}

struct Batch<'a> {
    bytes: Vec<u8>,
    addrs: Vec<SocketAddrAny>,
    entries: Vec<(&'a PeerSession, Range<usize>)>,
    batched: usize,
    first_error: Option<TransportError>,
}

impl TransportHandle {
    /// Returns the number of UDP datagrams accepted by sendmmsg, excluding
    /// ordinary sends and fallbacks. A group must stay within one flush job.
    pub fn try_send_unreliable_groups<'a, T: UnreliablePacket + 'a>(
        &self,
        groups: impl IntoIterator<Item = (&'a PeerSession, &'a [T])>,
    ) -> Result<usize> {
        let (batched, result) = self.try_send_unreliable_groups_with_failures(groups, |_| {});
        result.map(|()| batched)
    }

    /// Report hard failures per destination. Return the accepted sendmmsg
    /// count independently of the first error so a partial flush is measurable.
    pub fn try_send_unreliable_groups_with_failures<'a, T: UnreliablePacket + 'a>(
        &self,
        groups: impl IntoIterator<Item = (&'a PeerSession, &'a [T])>,
        mut on_failure: impl FnMut(&PeerSession),
    ) -> (usize, Result<()>) {
        let (bytes, addrs) = SENDMMSG_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            scratch.bytes.clear();
            scratch.addrs.clear();
            (
                std::mem::take(&mut scratch.bytes),
                std::mem::take(&mut scratch.addrs),
            )
        });
        let mut batch = Batch {
            bytes,
            addrs,
            entries: Vec::with_capacity(LIMIT),
            batched: 0,
            first_error: None,
        };
        let use_compact = self.synchronous_sender.is_some() && self.compact_merge_send();
        for (session, packets) in groups {
            if packets.is_empty() || !self.is_current_session(session) {
                continue;
            }
            // Preserve the existing GSO path only for genuinely large per-peer
            // bursts spanning multiple MTU datagrams, not small merged frames.
            let large_gso = packets.len() >= 16 && {
                let mtu = session.state.confirmed_mtu.load(Ordering::Relaxed);
                packets.iter().map(|p| p.payload().len()).sum::<usize>() >= mtu.saturating_mul(4)
            };
            let ordinary = !use_compact
                || large_gso
                || (self.fixed_mtu
                    && packets.iter().any(|p| {
                        self.validate_fixed_mtu(DeliveryMethod::Unreliable, p.payload().len())
                            .is_err()
                    }));
            #[cfg(test)]
            let ordinary = ordinary
                || self
                    .test_blocked_send_addrs
                    .read()
                    .contains(&session.state.addr);
            let result = if ordinary {
                batch.flush(self, &mut on_failure);
                self.try_send_session_many_unreliable_packets(session, packets)
                    .map(|_| ())
            } else {
                Self::emit_compact(&session.state, packets, |packet| {
                    let start = batch.bytes.len();
                    batch.bytes.extend_from_slice(packet);
                    batch.entries.push((session, start..batch.bytes.len()));
                    if batch.entries.len() == LIMIT {
                        batch.flush(self, &mut on_failure);
                    }
                    Ok(())
                })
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
                let mut scratch = cell.borrow_mut();
                scratch.bytes = batch.bytes;
                scratch.addrs = batch.addrs;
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
            .retain(|(session, _)| !session.state.read_gate.is_closed());
        let sent = if self.entries.len() > 1 {
            self.addrs.clear();
            let mut slices = [IoSlice::new(&[]); LIMIT];
            let mut controls: [SendAncillaryBuffer<'_, '_, '_>; LIMIT] =
                std::array::from_fn(|_| SendAncillaryBuffer::default());
            let count = self.entries.len();
            for (i, (session, range)) in self.entries.iter().enumerate() {
                self.addrs.push(session.state.addr.as_any());
                slices[i] = IoSlice::new(&self.bytes[range.clone()]);
            }
            let mut messages = Vec::with_capacity(count);
            for ((addr, slice), control) in self
                .addrs
                .iter()
                .zip(slices[..count].chunks_exact_mut(1))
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
        if sent > 0 && handle.statistics_enabled() {
            let bytes: usize = self.entries[..sent]
                .iter()
                .map(|(_, range)| range.len())
                .sum();
            handle
                .stats
                .raw_packets_sent
                .fetch_add(sent as u64, Ordering::Relaxed);
            handle
                .stats
                .raw_bytes_sent
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
        self.batched += sent;
        // Linux can return a short successful prefix. Never replay it. The
        // ordinary nonblocking path accounts for WouldBlock on the remainder.
        for (session, range) in &self.entries[sent..] {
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
