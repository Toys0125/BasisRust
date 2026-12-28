//! Traffic counters and nonblocking queue-depth sampling.
use crate::TransportHandle;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

// Each family is enabled, sampled and reset independently. Keep the storage,
// public snapshot fields and reset list in sync when introducing a counter.
macro_rules! transport_stats {
    (
        traffic { $( $(#[$traffic_doc:meta])* $traffic:ident, )* }
        extended { $( $(#[$extended_doc:meta])* $extended:ident, )* }
    ) => {
        #[derive(Debug, Clone, Default)]
        pub struct TransportStatsSnapshot {
            $( $(#[$traffic_doc])* pub $traffic: u64, )*
            $( $(#[$extended_doc])* pub $extended: u64, )*
        }

        #[derive(Debug, Default)]
        pub(crate) struct TransportStats {
            enabled: AtomicBool,
            pub(crate) extended_enabled: AtomicBool,
            $( pub(crate) $traffic: AtomicU64, )*
            $( pub(crate) $extended: AtomicU64, )*
        }

        impl TransportStats {
            pub(crate) fn new(enabled: bool, extended_enabled: bool) -> Self {
                Self {
                    enabled: AtomicBool::new(enabled),
                    extended_enabled: AtomicBool::new(extended_enabled),
                    ..Self::default()
                }
            }

            fn reset(&self) {
                $( self.$traffic.store(0, Ordering::Relaxed); )*
            }

            fn reset_extended(&self) {
                $( self.$extended.store(0, Ordering::Relaxed); )*
            }

            fn snapshot(&self) -> TransportStatsSnapshot {
                let mut snapshot = TransportStatsSnapshot::default();
                if self.enabled.load(Ordering::Relaxed) {
                    $( snapshot.$traffic = self.$traffic.load(Ordering::Relaxed); )*
                }
                if self.extended_enabled.load(Ordering::Relaxed) {
                    $( snapshot.$extended = self.$extended.load(Ordering::Relaxed); )*
                }
                snapshot
            }
        }
    };
}

transport_stats! {
    traffic {
        raw_packets_received,
        raw_packets_sent,
        raw_bytes_received,
        raw_bytes_sent,
        raw_send_would_block,
        /// Non-reliable datagrams discarded after a nonblocking send returned WouldBlock.
        non_reliable_dropped_datagrams,
    }
    extended {
        /// Reliable messages promoted from the outgoing queue into the send window.
        reliable_window_fills,
        reliable_retransmits,
        reliable_dispatch_passes,
        reliable_peers_visited,
        /// ACKs naming a channel this peer has in flight. Compare this with
        /// reliable_acks_released to detect disagreement on window encoding.
        reliable_acks_received,
        reliable_acks_released,
        reliable_acks_unknown_channel,
        /// Dispatch passes where a channel had queued payloads but no free window space.
        reliable_window_stalls,
        ordered_reorder_buffered,
        ordered_reorder_drained,
        ordered_reorder_duplicates,
        ordered_reorder_budget_rejections,
        unordered_duplicates,
    }
}

/// Instantaneous totals over currently connected transport peers. Payload/fragment counts
/// and datagram counts have different units and may overlap; do not sum them as a backlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportDepthSnapshot {
    pub peers: usize,
    pub reliable_pending: usize,
    /// None if any peer's outgoing queue is contended during sampling.
    pub reliable_queued: Option<usize>,
    /// None if any peer's retained datagram queue is contended during sampling.
    pub pending_datagrams: Option<usize>,
}

impl Default for TransportDepthSnapshot {
    fn default() -> Self {
        Self {
            peers: 0,
            reliable_pending: 0,
            reliable_queued: Some(0),
            pending_datagrams: Some(0),
        }
    }
}

impl TransportHandle {
    pub fn pending_reliable_count(&self) -> usize {
        self.peers.iter().map(|peer| peer.total_pending()).sum()
    }

    pub fn queued_reliable_count(&self) -> usize {
        self.peers.iter().map(|peer| peer.total_queued()).sum()
    }

    /// Copies peer references before sampling queues, without retaining peer-map guards.
    /// A contended queue makes its aggregate unavailable rather than waiting or reporting
    /// an incomplete total. Concurrent sends/ACKs can change depths during sampling.
    pub fn depths_snapshot(&self) -> TransportDepthSnapshot {
        let peers = self
            .peers
            .iter()
            .map(|peer| Arc::clone(peer.value()))
            .collect::<Vec<_>>();
        let mut snapshot = TransportDepthSnapshot {
            peers: peers.len(),
            ..TransportDepthSnapshot::default()
        };
        for peer in peers {
            snapshot.reliable_pending += peer.total_pending();
            snapshot.reliable_queued = snapshot.reliable_queued.and_then(|total| {
                peer.send
                    .outgoing_reliable
                    .try_lock()
                    .map(|queues| total + queues.values().map(VecDeque::len).sum::<usize>())
            });
            snapshot.pending_datagrams = snapshot.pending_datagrams.and_then(|total| {
                peer.send
                    .pending_datagrams
                    .try_lock()
                    .map(|queue| total + queue.len())
            });
        }
        snapshot
    }

    pub fn set_statistics_enabled(&self, enabled: bool) {
        let was_enabled = self.stats.enabled.load(Ordering::Relaxed);
        if enabled && !was_enabled {
            self.stats.reset();
        }
        self.stats.enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn statistics_enabled(&self) -> bool {
        self.stats.enabled.load(Ordering::Relaxed)
    }

    pub fn set_extended_statistics_enabled(&self, enabled: bool) {
        let was_enabled = self.stats.extended_enabled.load(Ordering::Relaxed);
        if enabled && !was_enabled {
            self.stats.reset_extended();
        }
        self.stats
            .extended_enabled
            .store(enabled, Ordering::Relaxed);
    }

    pub fn extended_statistics_enabled(&self) -> bool {
        self.stats.extended_enabled.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn record_raw_sent(&self, packets: usize, bytes: impl FnOnce() -> usize) {
        if self.statistics_enabled() {
            self.stats
                .raw_packets_sent
                .fetch_add(packets as u64, Ordering::Relaxed);
            self.stats
                .raw_bytes_sent
                .fetch_add(bytes() as u64, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn record_raw_received(&self, len: usize) {
        if self.statistics_enabled() {
            self.stats
                .raw_packets_received
                .fetch_add(1, Ordering::Relaxed);
            self.stats
                .raw_bytes_received
                .fetch_add(len as u64, Ordering::Relaxed);
        }
    }

    pub fn stats_snapshot(&self) -> TransportStatsSnapshot {
        self.stats.snapshot()
    }
}
