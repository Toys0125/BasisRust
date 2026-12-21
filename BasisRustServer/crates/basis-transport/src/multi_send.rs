//! Linux batching for a chunk of avatar receivers. Framing is shared with the
//! ordinary compact path. No datagrams are held past the end of the chunk.
use super::{DeliveryMethod, PeerSession, Result, TransportHandle, UnreliablePacket};
use rustix::net::{addr::SocketAddrArg, sendmmsg, MMsgHdr, SendAncillaryBuffer, SendFlags};
use std::{io::IoSlice, ops::Range, sync::atomic::Ordering};

const LIMIT: usize = 32;

#[derive(Default)]
struct Batch<'a> {
    bytes: Vec<u8>,
    entries: Vec<(&'a PeerSession, Range<usize>)>,
    batched: usize,
}

impl TransportHandle {
    /// Returns the number of UDP datagrams accepted by sendmmsg, excluding
    /// ordinary sends and fallbacks. A group must stay within one flush job.
    pub fn try_send_unreliable_groups<'a, T: UnreliablePacket + 'a>(
        &self,
        groups: impl IntoIterator<Item = (&'a PeerSession, &'a [T])>,
    ) -> Result<usize> {
        let mut batch = Batch::default();
        for (session, packets) in groups {
            if packets.is_empty() {
                continue;
            }
            // Preserve the existing GSO path for large per-peer groups, and
            // the original filtering and framing for non-compact sends.
            let ordinary = self.synchronous_sender.is_none()
                || !self.compact_merge_send()
                || packets.len() >= 16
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
            if ordinary {
                batch.flush(self)?;
                self.try_send_session_many_unreliable_packets(session, packets)?;
                continue;
            }
            Self::emit_compact(&session.state, packets, |packet| {
                let start = batch.bytes.len();
                batch.bytes.extend_from_slice(packet);
                batch.entries.push((session, start..batch.bytes.len()));
                if batch.entries.len() == LIMIT {
                    batch.flush(self)?;
                }
                Ok(())
            })?;
        }
        batch.flush(self)?;
        Ok(batch.batched)
    }
}

impl Batch<'_> {
    fn flush(&mut self, handle: &TransportHandle) -> Result<()> {
        self.entries
            .retain(|(session, _)| handle.is_current_session(session));
        let sent = if self.entries.len() > 1 {
            let mut inputs = self
                .entries
                .iter()
                .map(|(session, range)| {
                    (
                        session.state.addr.as_any(),
                        [IoSlice::new(&self.bytes[range.clone()])],
                        SendAncillaryBuffer::default(),
                    )
                })
                .collect::<Vec<_>>();
            let mut messages = inputs
                .iter_mut()
                .map(|(addr, slices, control)| MMsgHdr::new_with_addr(addr, slices, control))
                .collect::<Vec<_>>();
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
            handle.try_send_non_reliable_raw_to(&self.bytes[range.clone()], session.state.addr)?;
        }
        self.entries.clear();
        self.bytes.clear();
        Ok(())
    }
}
