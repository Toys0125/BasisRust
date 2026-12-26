//! Linux shares the blocking receive file description with dedicated senders.
//! Every send here uses per-call DONTWAIT. Never change O_NONBLOCK on that fd.
//! Rustix provides sendto and a sendmmsg prefix count. Only the segmented
//! path needs nix for its typed UDP_SEGMENT ancillary message.

mod groups;
mod segments;
pub(crate) use groups::clear_current_thread_scratch;
pub(crate) use segments::send_segmented;

use crate::UnreliablePacket;
use rustix::net::{addr::SocketAddrArg, sendto, SendFlags};
use std::net::{SocketAddr, UdpSocket};

pub(crate) fn send_raw_dontwait(
    socket: &UdpSocket,
    bytes: &[u8],
    addr: SocketAddr,
) -> std::io::Result<usize> {
    sendto(socket, bytes, SendFlags::DONTWAIT, &addr.as_any()).map_err(std::io::Error::from)
}

/// One MTU is enough for a single peer. Multi-peer batches reserve GSO
/// for larger bursts so small receivers can share a sendmmsg call.
#[inline]
pub(crate) fn gso_candidate<T: UnreliablePacket>(packets: &[T], threshold: usize) -> bool {
    packets.len() >= 16 && packets.iter().map(|p| p.payload().len()).sum::<usize>() >= threshold
}
