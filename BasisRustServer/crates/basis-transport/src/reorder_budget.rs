//! Bounded retention for reordered messages and incomplete fragments.
//! Tokens release both the global and the session charge on every exit path.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

pub(crate) const MAX_ORDERED_REORDER_BYTES_GLOBAL: usize = 64 * 1024 * 1024;
const MAX_ORDERED_REORDER_PACKETS_GLOBAL: usize = 65_536;
const MAX_ORDERED_REORDER_BYTES_PER_PEER: usize = 512 * 1024;
const MAX_ORDERED_REORDER_PACKETS_PER_PEER: usize = 4096;
pub(crate) const ORDERED_REORDER_ENTRY_OVERHEAD: usize = 128;

#[derive(Debug, Default)]
struct ReorderBudgetUsage {
    retained_packets: usize,
    retained_bytes: usize,
    high_water_packets: usize,
    high_water_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct ReorderBudget {
    usage: parking_lot::Mutex<ReorderBudgetUsage>,
    limits: ReorderBudgetLimits,
}

impl Default for ReorderBudget {
    fn default() -> Self {
        Self {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits: ReorderBudgetLimits::default(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ReorderBudgetLimits {
    pub(crate) packets: usize,
    pub(crate) bytes: usize,
    pub(crate) peer_packets: usize,
    pub(crate) peer_bytes: usize,
}

impl Default for ReorderBudgetLimits {
    fn default() -> Self {
        Self {
            packets: MAX_ORDERED_REORDER_PACKETS_GLOBAL,
            bytes: MAX_ORDERED_REORDER_BYTES_GLOBAL,
            peer_packets: MAX_ORDERED_REORDER_PACKETS_PER_PEER,
            peer_bytes: MAX_ORDERED_REORDER_BYTES_PER_PEER,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct PeerReorderUsage {
    pub(crate) retained_packets: AtomicUsize,
    pub(crate) retained_bytes: AtomicUsize,
}

#[derive(Debug)]
pub(crate) struct ReorderBudgetToken {
    budget: Arc<ReorderBudget>,
    peer: Arc<PeerReorderUsage>,
    charged_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReorderBudgetSnapshot {
    pub retained_packets: usize,
    pub retained_bytes: usize,
    pub high_water_packets: usize,
    pub high_water_bytes: usize,
    pub max_packets: usize,
    pub max_bytes: usize,
    pub max_packets_per_peer: usize,
    pub max_bytes_per_peer: usize,
}

impl ReorderBudget {
    #[cfg(test)]
    pub(crate) fn with_limits(limits: ReorderBudgetLimits) -> Arc<Self> {
        Arc::new(Self {
            usage: parking_lot::Mutex::new(ReorderBudgetUsage::default()),
            limits,
        })
    }

    pub(crate) fn try_reserve(
        self: &Arc<Self>,
        peer: &Arc<PeerReorderUsage>,
        payload_bytes: usize,
    ) -> Option<ReorderBudgetToken> {
        let charged_bytes = payload_bytes.checked_add(ORDERED_REORDER_ENTRY_OVERHEAD)?;
        let mut usage = self.usage.lock();
        let peer_packets = peer.retained_packets.load(Ordering::Relaxed);
        let peer_bytes = peer.retained_bytes.load(Ordering::Relaxed);
        if usage.retained_packets >= self.limits.packets
            || usage.retained_bytes.checked_add(charged_bytes)? > self.limits.bytes
            || peer_packets >= self.limits.peer_packets
            || peer_bytes.checked_add(charged_bytes)? > self.limits.peer_bytes
        {
            return None;
        }
        usage.retained_packets += 1;
        usage.retained_bytes += charged_bytes;
        usage.high_water_packets = usage.high_water_packets.max(usage.retained_packets);
        usage.high_water_bytes = usage.high_water_bytes.max(usage.retained_bytes);
        peer.retained_packets
            .store(peer_packets + 1, Ordering::Relaxed);
        peer.retained_bytes
            .store(peer_bytes + charged_bytes, Ordering::Relaxed);
        Some(ReorderBudgetToken {
            budget: self.clone(),
            peer: peer.clone(),
            charged_bytes,
        })
    }

    pub(crate) fn snapshot(&self) -> ReorderBudgetSnapshot {
        let usage = self.usage.lock();
        ReorderBudgetSnapshot {
            retained_packets: usage.retained_packets,
            retained_bytes: usage.retained_bytes,
            high_water_packets: usage.high_water_packets,
            high_water_bytes: usage.high_water_bytes,
            max_packets: self.limits.packets,
            max_bytes: self.limits.bytes,
            max_packets_per_peer: self.limits.peer_packets,
            max_bytes_per_peer: self.limits.peer_bytes,
        }
    }
}

impl ReorderBudgetToken {
    /// Charge related metadata and missing fragment parts to the exact same
    /// global and per-session limits as the original payload.
    pub(crate) fn try_reserve_related(&self, bytes: usize) -> Option<Self> {
        self.budget.try_reserve(&self.peer, bytes)
    }

    pub(crate) fn shrink_to_payload_bytes(&mut self, payload_bytes: usize) {
        let Some(target_bytes) = payload_bytes.checked_add(ORDERED_REORDER_ENTRY_OVERHEAD) else {
            return;
        };
        if target_bytes >= self.charged_bytes {
            return;
        }
        let released = self.charged_bytes - target_bytes;
        let mut usage = self.budget.usage.lock();
        usage.retained_bytes -= released;
        self.peer
            .retained_bytes
            .fetch_sub(released, Ordering::Relaxed);
        self.charged_bytes = target_bytes;
    }
}

impl Drop for ReorderBudgetToken {
    fn drop(&mut self) {
        let mut usage = self.budget.usage.lock();
        debug_assert!(usage.retained_packets > 0);
        debug_assert!(usage.retained_bytes >= self.charged_bytes);
        usage.retained_packets -= 1;
        usage.retained_bytes -= self.charged_bytes;
        self.peer.retained_packets.fetch_sub(1, Ordering::Relaxed);
        self.peer
            .retained_bytes
            .fetch_sub(self.charged_bytes, Ordering::Relaxed);
    }
}
