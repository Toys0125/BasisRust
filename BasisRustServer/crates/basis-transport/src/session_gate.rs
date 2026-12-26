//! Per-incarnation reader leases, admission closure and cleanup ownership.
use crate::peer::PeerState;
use crate::{PeerId, PeerSession};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Debug, Default)]
pub(crate) struct SessionReadGate {
    state: parking_lot::Mutex<SessionReadGateState>,
    closed: AtomicBool,
    drained: Notify,
    pub(crate) ordered_cleanup_pending: AtomicBool,
    pub(crate) ordered_callback_active: AtomicBool,
    #[cfg(test)]
    pub(crate) before_ordered_commit: parking_lot::Mutex<Option<Arc<std::sync::Barrier>>>,
}

#[derive(Debug, Default)]
struct SessionReadGateState {
    closed: bool,
    cleanup_claimed: bool,
    readers: usize,
}

impl SessionReadGate {
    pub(crate) fn with_open<T>(
        &self,
        is_current: impl FnOnce() -> bool,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        let gate = self.state.lock();
        if gate.closed || !is_current() {
            return None;
        }
        Some(action())
    }

    #[cfg(test)]
    pub(crate) fn wait_before_ordered_commit(&self) {
        let barrier = self.before_ordered_commit.lock().clone();
        if let Some(barrier) = barrier {
            barrier.wait();
            barrier.wait();
        }
    }

    pub(crate) fn try_acquire(
        &self,
        peer: PeerId,
        state: &Arc<PeerState>,
    ) -> Option<PeerSessionReadLease> {
        let mut gate = self.state.lock();
        if gate.closed {
            return None;
        }
        gate.readers += 1;
        Some(PeerSessionReadLease {
            session: PeerSession {
                peer,
                state: state.clone(),
            },
        })
    }

    pub(crate) fn close_admission(&self) {
        let drained = {
            let mut gate = self.state.lock();
            gate.closed = true;
            self.closed.store(true, Ordering::Release);
            gate.readers == 0
        };
        if drained {
            self.drained.notify_waiters();
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn close_and_claim_cleanup(&self) -> bool {
        let drained = {
            let mut gate = self.state.lock();
            gate.closed = true;
            self.closed.store(true, Ordering::Release);
            if gate.cleanup_claimed {
                return false;
            }
            gate.cleanup_claimed = true;
            gate.readers == 0
        };
        if drained {
            self.drained.notify_waiters();
        }
        true
    }

    pub(crate) async fn wait_for_readers(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().readers == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// A lease protects one connection incarnation while asynchronous message handling runs.
/// Dropping it releases the session's read-side lifecycle count.
pub struct PeerSessionReadLease {
    session: PeerSession,
}

impl PeerSessionReadLease {
    pub fn session(&self) -> &PeerSession {
        &self.session
    }
}

impl Drop for PeerSessionReadLease {
    fn drop(&mut self) {
        let gate = &self.session.state.read_gate;
        let drained = {
            let mut state = gate.state.lock();
            debug_assert!(state.readers > 0);
            state.readers -= 1;
            state.closed && state.readers == 0
        };
        if drained {
            gate.drained.notify_waiters();
        }
    }
}
