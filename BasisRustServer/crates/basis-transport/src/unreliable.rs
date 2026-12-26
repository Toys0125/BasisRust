//! Session-scoped unreliable sends and portable group failure reporting.
use crate::{framing, DeliveryMethod, PeerSession, Result, TransportHandle};
use bytes::Bytes;

pub trait UnreliablePacket {
    fn channel(&self) -> u8;
    fn payload(&self) -> &[u8];
    fn interval_patch(&self) -> Option<(usize, u8)>;
}

impl<T: UnreliablePacket + ?Sized> UnreliablePacket for &T {
    fn channel(&self) -> u8 {
        (**self).channel()
    }
    fn payload(&self) -> &[u8] {
        (**self).payload()
    }
    fn interval_patch(&self) -> Option<(usize, u8)> {
        (**self).interval_patch()
    }
}

impl<P: AsRef<[u8]>> UnreliablePacket for (u8, P, Option<(usize, u8)>) {
    #[inline]
    fn channel(&self) -> u8 {
        self.0
    }

    #[inline]
    fn payload(&self) -> &[u8] {
        self.1.as_ref()
    }

    #[inline]
    fn interval_patch(&self) -> Option<(usize, u8)> {
        self.2
    }
}

impl UnreliablePacket for (u8, Bytes) {
    #[inline]
    fn channel(&self) -> u8 {
        self.0
    }

    #[inline]
    fn payload(&self) -> &[u8] {
        self.1.as_ref()
    }

    #[inline]
    fn interval_patch(&self) -> Option<(usize, u8)> {
        None
    }
}

/// Release idle packet buffers on the calling worker. Safe to call on all platforms.
pub fn clear_current_thread_send_scratch() {
    framing::clear_current_thread_scratch();
    #[cfg(target_os = "linux")]
    crate::linux_udp::clear_current_thread_scratch();
}

impl TransportHandle {
    #[inline]
    pub(crate) fn can_send_unreliable(&self, session: &PeerSession) -> bool {
        !session.state.read_gate.is_closed() && self.is_current_session(session)
    }

    #[inline]
    pub(crate) fn fits_unreliable_mtu(&self, packet: &impl UnreliablePacket) -> bool {
        self.validate_fixed_mtu(DeliveryMethod::Unreliable, packet.payload().len())
            .is_ok()
    }

    pub fn try_send_session_many_unreliable_packets<T: UnreliablePacket>(
        &self,
        session: &PeerSession,
        packets: &[T],
    ) -> Result<usize> {
        if packets.is_empty() || !self.can_send_unreliable(session) {
            return Ok(0);
        }
        if self.fixed_mtu
            && !packets
                .iter()
                .all(|packet| self.fits_unreliable_mtu(packet))
        {
            // Invalid payloads must not suppress the valid packets in a fixed-MTU batch.
            let valid: Vec<_> = packets
                .iter()
                .filter(|packet| self.fits_unreliable_mtu(packet))
                .collect();
            return self.send_unreliable_batch(session, &valid);
        }
        self.send_unreliable_batch(session, packets)
    }

    fn send_unreliable_batch<T: UnreliablePacket>(
        &self,
        session: &PeerSession,
        packets: &[T],
    ) -> Result<usize> {
        let state = &session.state;
        let compact = self.compact_merge_send();
        let mtu = session.mtu();
        #[cfg(target_os = "linux")]
        if compact
            && self.synchronous_sender.is_some()
            && crate::linux_udp::gso_candidate(packets, mtu)
        {
            return crate::linux_udp::send_segmented(self, session, packets);
        }
        let mut sent = 0;
        framing::emit_unreliable(state.connection_number, mtu, compact, packets, |packet| {
            sent += usize::from(self.try_send_non_reliable_raw_to(packet, state.addr)?);
            Ok(())
        })?;
        Ok(sent)
    }

    /// Report hard failures per destination and continue other groups. WouldBlock
    /// remains a lossy drop. Empty, closed and replaced sessions are skipped.
    /// The count includes only datagrams accepted by Linux sendmmsg, so it is
    /// zero on scalar paths even when every send succeeds.
    pub fn try_send_unreliable_groups_with_failures<'a, T: UnreliablePacket + 'a>(
        &self,
        groups: impl IntoIterator<Item = (&'a PeerSession, &'a [T])>,
        mut on_failure: impl FnMut(&PeerSession),
    ) -> (usize, Result<()>) {
        #[cfg(target_os = "linux")]
        if self.synchronous_sender.is_some() && self.compact_merge_send() {
            return self.try_send_linux_groups(groups, on_failure);
        }
        let mut first_error = None;
        for (session, packets) in groups {
            if let Err(err) = self.try_send_session_many_unreliable_packets(session, packets) {
                on_failure(session);
                first_error.get_or_insert(err);
            }
        }
        (0, first_error.map_or(Ok(()), Err))
    }
}
