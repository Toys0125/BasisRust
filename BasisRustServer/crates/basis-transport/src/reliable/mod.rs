//! Reliable transport state, shared limits and dispatcher wakeups.
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

pub(crate) mod ack;
pub(crate) mod dispatch;
pub(crate) mod ordered;
pub(crate) mod receive;
pub(crate) mod send;
pub(crate) mod staging;

pub(crate) const MAX_PENDING_RELIABLE_PER_PEER: usize = 4096;
pub(crate) const MAX_QUEUED_RELIABLE_PACKETS_PER_PEER: usize = 8192;
pub(crate) const MAX_QUEUED_RELIABLE_BYTES_PER_PEER: usize = 8 * 1024 * 1024;
pub(crate) const MAX_PENDING_DATAGRAM_BYTES_PER_PEER: usize = 6 * 1024 * 1024;
pub(crate) const MAX_PENDING_DATAGRAMS_PER_PEER: usize = MAX_PENDING_RELIABLE_PER_PEER + 256;
pub(crate) const MAX_ORDERED_DRAIN_PER_PEER_PER_PASS: usize = 256;

#[derive(Debug, Default)]
pub(crate) struct ReliableDispatchWake {
    pub(crate) dirty: AtomicBool,
    pub(crate) notify: Notify,
}

impl ReliableDispatchWake {
    #[inline]
    pub(crate) fn wake(&self) {
        self.dirty.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}
