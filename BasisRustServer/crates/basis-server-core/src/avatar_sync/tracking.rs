//! Per-receiver sender history. The dense generation mirror is updated
//! together with the corresponding row, including resets and ID reuse.

use super::PeerIdMap;
use crate::gpu_distance::{ReductionDecision, ReductionPolicy};
use basis_transport::PeerId;
use std::sync::Arc;

pub(super) const DISTANCE_UPDATE_INTERVAL_MS: u64 = 500;

pub(super) type TrackingRow = Arc<parking_lot::Mutex<ReceiverTrackingState>>;

#[derive(Debug, Clone)]
pub(super) struct ReceiverTracking {
    pub(super) incarnation: u64,
    pub(super) last_seen_generation: u64,
    pub(super) last_sent_ms: u64,
    // Bounded lateness of the last visit, separate from the actual send timestamp.
    late_ms: u8,
    pub(super) cached_quality_index: u8,
    pub(super) cached_interval_byte: u8,
    pub(super) cached_interval_ms: u64,
    pub(super) baseline_keyframe_generation: u64,
    pub(super) baseline_quality: u8,
}

impl ReceiverTracking {
    #[inline]
    pub(super) fn due_lateness(
        &self,
        generation: u64,
        now_ms: u64,
        minimum_interval_ms: u64,
        bypass: bool,
    ) -> Option<u8> {
        if generation <= self.last_seen_generation {
            return None;
        }
        if bypass || self.last_seen_generation == 0 {
            return Some(0);
        }
        let interval = self.cached_interval_ms.max(minimum_interval_ms);
        let elapsed = now_ms.saturating_sub(self.last_sent_ms);
        let late = elapsed
            .saturating_add(u64::from(self.late_ms))
            .checked_sub(interval)?;
        // Carry visit rounding error, but discard idle debt and never catch up in bursts.
        Some(if late >= interval {
            0
        } else {
            late.min(interval / 2).min(u64::from(u8::MAX)) as u8
        })
    }

    fn new(incarnation: u64, decision: ReductionDecision) -> Self {
        Self {
            incarnation,
            last_seen_generation: 0,
            last_sent_ms: 0,
            late_ms: 0,
            cached_quality_index: decision.quality,
            cached_interval_byte: decision.interval_byte,
            cached_interval_ms: decision.interval_ms,
            baseline_keyframe_generation: 0,
            baseline_quality: u8::MAX,
        }
    }
}

/// Borrow the row and its fast-skip slot together. Sparse senders have no slot
/// until growth migrates their full tracking state into the dense table.
pub(super) struct SenderEntry<'a> {
    tracking: &'a mut ReceiverTracking,
    seen: Option<&'a mut u64>,
}

impl SenderEntry<'_> {
    #[inline]
    pub(super) fn tracking(&self) -> &ReceiverTracking {
        self.tracking
    }

    #[inline]
    pub(super) fn record_baseline(&mut self, generation: u64, quality: u8) {
        self.tracking.baseline_keyframe_generation = generation;
        self.tracking.baseline_quality = quality;
    }

    #[inline]
    pub(super) fn record_send(&mut self, generation: u64, now_ms: u64, late_ms: u8) {
        self.tracking.last_seen_generation = generation;
        self.tracking.last_sent_ms = now_ms;
        self.tracking.late_ms = late_ms;
        if let Some(seen) = &mut self.seen {
            **seen = generation;
        }
    }

    fn reset_incarnation(&mut self, incarnation: u64, decision: ReductionDecision) {
        *self.tracking = ReceiverTracking::new(incarnation, decision);
        // No packet may be available at the requested quality on the first visit.
        if let Some(seen) = &mut self.seen {
            **seen = 0;
        }
    }
}

/// Transport normally assigns IDs from zero upward. Index those senders directly;
/// keep isolated high IDs in the map so one such ID cannot allocate a 64K row.
#[derive(Debug, Default)]
pub(super) struct SenderTracking {
    dense: Vec<Option<ReceiverTracking>>,
    // Compact mirror of `dense[id].last_seen_generation` (0 if absent/reset) so
    // non-distance-refresh ticks skip unchanged senders without loading 56-byte rows.
    last_seen_dense: Vec<u64>,
    sparse: PeerIdMap<ReceiverTracking>,
}

impl SenderTracking {
    #[inline]
    pub(super) fn prepare_sender(
        &mut self,
        id: PeerId,
        population: usize,
        incarnation: u64,
        refresh: bool,
        decide: impl Fn() -> ReductionDecision,
    ) -> SenderEntry<'_> {
        let mut inserted = false;
        let mut entry = self.get_or_insert_with(id, population, || {
            inserted = true;
            ReceiverTracking::new(incarnation, decide())
        });
        if entry.tracking.incarnation != incarnation {
            entry.reset_incarnation(incarnation, decide());
        } else if refresh && !inserted {
            let decision = decide();
            let row = &mut *entry.tracking;
            if row.cached_interval_ms != decision.interval_ms {
                row.late_ms = 0;
            }
            row.cached_quality_index = decision.quality;
            row.cached_interval_byte = decision.interval_byte;
            row.cached_interval_ms = decision.interval_ms;
        }
        entry
    }

    #[inline]
    pub(super) fn fast_seen_up_to(&self, id: PeerId, generation: u64) -> bool {
        self.last_seen_dense
            .get(usize::from(id))
            .is_some_and(|&seen| seen != 0 && generation <= seen)
    }

    pub(super) fn reset_sender_baseline(&mut self, id: PeerId, incarnation: u64) {
        if let Some(tracking) = self.get_mut(&id) {
            if tracking.incarnation != incarnation {
                return;
            }
            tracking.baseline_keyframe_generation = 0;
            tracking.baseline_quality = u8::MAX;
            tracking.last_seen_generation = 0;
            tracking.last_sent_ms = 0;
            if let Some(slot) = self.last_seen_dense.get_mut(usize::from(id)) {
                *slot = 0;
            }
        }
    }

    // A partial send may have lost a keyframe. Send full poses on the next
    // update without replaying the successfully delivered prefix.
    pub(super) fn invalidate_delta_baselines(&mut self) {
        for sender in self.values_mut() {
            sender.baseline_keyframe_generation = 0;
            sender.baseline_quality = u8::MAX;
        }
    }

    pub(super) fn reset_all_baselines(&mut self) {
        self.last_seen_dense.fill(0);
        for sender in self.values_mut() {
            sender.last_seen_generation = 0;
            sender.last_sent_ms = 0;
            sender.baseline_keyframe_generation = 0;
            sender.baseline_quality = u8::MAX;
        }
    }

    pub(super) fn get(&self, id: &PeerId) -> Option<&ReceiverTracking> {
        match self.dense.get(usize::from(*id)) {
            Some(slot) => slot.as_ref(),
            None => self.sparse.get(id),
        }
    }

    fn get_mut(&mut self, id: &PeerId) -> Option<&mut ReceiverTracking> {
        match self.dense.get_mut(usize::from(*id)) {
            Some(slot) => slot.as_mut(),
            None => self.sparse.get_mut(id),
        }
    }

    fn get_or_insert_with(
        &mut self,
        id: PeerId,
        population: usize,
        init: impl FnOnce() -> ReceiverTracking,
    ) -> SenderEntry<'_> {
        let index = usize::from(id);
        if index >= self.dense.len() {
            if index >= population.saturating_mul(2) {
                return SenderEntry {
                    tracking: self.sparse.entry(id).or_insert_with(init),
                    seen: None,
                };
            }
            self.grow_dense((index + 1).next_power_of_two());
        }
        let seen = &mut self.last_seen_dense[index];
        let tracking = self.dense[index].get_or_insert_with(|| {
            let tracking = init();
            *seen = tracking.last_seen_generation;
            tracking
        });
        SenderEntry {
            tracking,
            seen: Some(seen),
        }
    }

    #[cold]
    fn grow_dense(&mut self, len: usize) {
        self.dense.resize_with(len, || None);
        self.last_seen_dense.resize(len, 0);
        for (id, tracking) in self.sparse.extract_if(|id, _| usize::from(*id) < len) {
            let idx = usize::from(id);
            self.last_seen_dense[idx] = tracking.last_seen_generation;
            self.dense[idx] = Some(tracking);
        }
    }

    pub(super) fn remove(&mut self, id: &PeerId) {
        let idx = usize::from(*id);
        if let Some(slot) = self.dense.get_mut(idx) {
            *slot = None;
            if let Some(seen) = self.last_seen_dense.get_mut(idx) {
                *seen = 0;
            }
        } else {
            self.sparse.remove(id);
        }
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut ReceiverTracking> {
        self.dense
            .iter_mut()
            .flatten()
            .chain(self.sparse.values_mut())
    }

    pub(super) fn shrink_to_fit(&mut self) {
        let live = self.dense.iter().flatten().count();
        let keep = live.saturating_mul(2).min(self.dense.len());
        for (i, slot) in self.dense.drain(keep..).enumerate() {
            if let Some(tracking) = slot {
                self.sparse.insert((keep + i) as PeerId, tracking);
            }
        }
        self.dense.shrink_to_fit();
        self.last_seen_dense.truncate(keep);
        self.last_seen_dense.shrink_to_fit();
        self.sparse.shrink_to_fit();
    }
}

#[derive(Debug, Default)]
pub(super) struct ReceiverTrackingState {
    pub(super) senders: SenderTracking,
    last_distance_update_ms: Option<u64>,
    last_gpu_epoch: Option<u64>,
    last_reduction_policy: Option<ReductionPolicy>,
}

impl ReceiverTrackingState {
    pub(super) fn refresh_due(
        &mut self,
        id: PeerId,
        peer_count: usize,
        policy: ReductionPolicy,
        gpu_epoch: Option<u64>,
        now_ms: u64,
    ) -> bool {
        if self.last_reduction_policy == Some(policy)
            && self.last_gpu_epoch == gpu_epoch
            && self
                .last_distance_update_ms
                .is_some_and(|last| now_ms.saturating_sub(last) < DISTANCE_UPDATE_INTERVAL_MS)
        {
            return false;
        }
        // Each receiver has its own deadline. Spread initial refreshes in
        // large rooms to avoid a synchronized O(N²) spike every 500 ms.
        let stamped_ms = if self.last_distance_update_ms.is_none() && peer_count >= 64 {
            now_ms.saturating_sub((u64::from(id).wrapping_mul(17)) % DISTANCE_UPDATE_INTERVAL_MS)
        } else {
            now_ms
        };
        self.last_distance_update_ms = Some(stamped_ms);
        self.last_gpu_epoch = gpu_epoch;
        self.last_reduction_policy = Some(policy);
        true
    }
}

#[cfg(test)]
mod tests;
