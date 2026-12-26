//! Mutable state that belongs to one authenticated connection. A peer ID can
//! be recycled while an old snapshot is still alive, so snapshots share this
//! state with clones of the same peer only.
use super::{ConnectedPeer, PeerId, ServerState};
use crate::rate_limit::{RateLimit, TokenBucket};
use parking_lot::Mutex;
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
pub(super) struct PeerRuntime {
    pub(super) uplink: Mutex<UplinkDeltaState>,
    subscriptions: Mutex<Option<Arc<HashSet<u16>>>>,
    scene: Mutex<Option<TokenBucket>>,
    jiggle: Mutex<Option<TokenBucket>>,
}

#[derive(Debug, Default)]
pub(super) struct UplinkDeltaState {
    pub(super) baseline: Vec<u8>,
    pub(super) baseline_sequence: u8,
    last_nack: Option<Instant>,
}

impl UplinkDeltaState {
    pub(super) fn capture(&mut self, sequence: u8, baseline: &[u8]) {
        self.baseline.clear();
        self.baseline.extend_from_slice(baseline);
        self.baseline_sequence = sequence;
    }

    pub(super) fn request_if_missing(&mut self, length: usize, sequence: u8, now: Instant) -> bool {
        if self.baseline.len() == length && self.baseline_sequence == sequence {
            return false;
        }
        if self
            .last_nack
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(1))
        {
            return false;
        }
        self.last_nack = Some(now);
        true
    }
}

impl PeerRuntime {
    pub(super) fn subscribe(&self, ids: Vec<u16>) {
        let subscriptions = ids.into_iter().collect();
        *self.subscriptions.lock() = Some(Arc::new(subscriptions));
    }

    fn allow_scene(&self, limit: RateLimit, bytes: u64, now: Instant) -> bool {
        self.scene
            .lock()
            .get_or_insert_with(|| limit.full_bucket(now))
            .consume_packet(limit, now, bytes)
    }

    fn allow_jiggle(&self, now: Instant) -> bool {
        const LIMIT: RateLimit = RateLimit::new(8.0, 16.0);
        self.jiggle
            .lock()
            .get_or_insert_with(|| LIMIT.full_bucket(now))
            .consume_one(LIMIT, now)
    }
}

impl ConnectedPeer {
    /// Current registry subscription, including an explicitly empty list.
    pub fn message_subscriptions(&self) -> Option<Arc<HashSet<u16>>> {
        self.runtime.subscriptions.lock().clone()
    }
}

impl ServerState {
    /// Always release the roster guard before taking a connection-local lock.
    pub(super) fn peer_runtime(&self, id: PeerId) -> Option<Arc<PeerRuntime>> {
        self.authenticated_peers
            .get(&id)
            .map(|peer| peer.runtime.clone())
    }

    pub(super) fn scene_egress_allowed(&self, peer_id: PeerId, bytes: u64) -> bool {
        let megabits = self
            .config
            .read()
            .max_scene_relay_megabits_per_second_per_player;
        if megabits <= 0 || bytes == 0 {
            return true;
        }
        let rate = RateLimit::bandwidth(megabits as f64);
        self.peer_runtime(peer_id)
            .is_some_and(|runtime| runtime.allow_scene(rate, bytes, Instant::now()))
    }

    pub(super) fn jiggle_token_allowed(&self, peer_id: PeerId) -> bool {
        self.peer_runtime(peer_id)
            .is_some_and(|runtime| runtime.allow_jiggle(Instant::now()))
    }

    /// Take a snapshot without copying registry contents or retaining a roster guard.
    pub fn subscriptions(&self, peer_id: PeerId) -> Option<Arc<HashSet<u16>>> {
        self.peer_runtime(peer_id)?.subscriptions.lock().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_isolated_from_inflight_peer_state() {
        let old = crate::test_support::test_connected_peer(7);
        let snapshot = old.clone();
        let now = Instant::now();
        old.runtime.subscribe(vec![5, 5, 42]);
        old.runtime.uplink.lock().capture(42, &[9, 8]);
        assert!(old
            .runtime
            .allow_scene(RateLimit::new(100.0, 200.0), 240, now));
        for _ in 0..16 {
            assert!(old.runtime.allow_jiggle(now));
        }
        drop(old);
        let next = crate::test_support::test_connected_peer(7);
        assert!(!snapshot.runtime.allow_jiggle(now));
        assert!(!snapshot
            .runtime
            .allow_scene(RateLimit::new(100.0, 200.0), 1, now));
        assert_eq!(
            snapshot.message_subscriptions().as_deref(),
            Some(&HashSet::from([5, 42]))
        );
        assert_eq!(snapshot.runtime.uplink.lock().baseline, [9, 8]);
        assert!(next.runtime.allow_jiggle(now));
        assert!(next
            .runtime
            .allow_scene(RateLimit::new(100.0, 200.0), 240, now));
        assert_eq!(next.message_subscriptions(), None);
        assert!(next.runtime.uplink.lock().baseline.is_empty());
        let weak = Arc::downgrade(&snapshot.runtime);
        drop(snapshot);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn concurrent_jiggle_admission_shares_one_burst_and_never_rewinds() {
        let peer = PeerRuntime::default();
        let now = Instant::now();
        let barrier = std::sync::Barrier::new(32);
        let accepted = std::thread::scope(|scope| {
            let jobs: Vec<_> = (0..32)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        peer.allow_jiggle(now)
                    })
                })
                .collect();
            jobs.into_iter()
                .map(|job| usize::from(job.join().unwrap()))
                .sum::<usize>()
        });
        assert_eq!(accepted, 16);
        assert!(!peer.allow_jiggle(now - Duration::from_secs(1)));
        assert!(!peer.allow_jiggle(now));
        assert!(peer.allow_jiggle(now + Duration::from_millis(125)));
        assert!(!peer.allow_jiggle(now + Duration::from_millis(125)));
    }

    #[test]
    fn missing_baseline_requests_are_throttled_and_invalidated_by_capture() {
        let mut uplink = UplinkDeltaState::default();
        let now = Instant::now();
        assert!(uplink.request_if_missing(3, 3, now));
        assert!(!uplink.request_if_missing(3, 3, now + Duration::from_millis(999)));
        assert!(uplink.request_if_missing(3, 3, now + Duration::from_secs(1)));
        uplink.capture(3, &[1, 2, 3]);
        assert!(!uplink.request_if_missing(3, 3, now + Duration::from_secs(2)));
        assert!(uplink.request_if_missing(3, 4, now + Duration::from_secs(2)));
    }
}
