//! Bounded ordered ingress and per-session admission leases.
use crate::peer::PeerState;
use crate::{Result, ServerEvent, TransportHandle};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Capacities and outstanding-admission quotas for opt-in ordered dispatch.
#[derive(Debug, Clone, Copy)]
pub struct OrderedAdmissionConfig {
    pub regular_capacity: usize,
    pub critical_capacity: usize,
    pub per_lane: usize,
    pub per_peer: usize,
    pub critical_per_lane: usize,
    pub critical_per_peer: usize,
    pub critical_channel: u8,
}

/// Ordered event with an admission lease covering ingress, queued, and running work.
pub struct OrderedEvent {
    pub event: ServerEvent,
    pub admission: Option<OrderedAdmissionPermit>,
}

impl std::fmt::Debug for OrderedEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderedEvent")
            .field("event", &self.event)
            .field("has_admission", &self.admission.is_some())
            .finish()
    }
}

impl From<ServerEvent> for OrderedEvent {
    fn from(event: ServerEvent) -> Self {
        Self {
            event,
            admission: None,
        }
    }
}

#[derive(Debug)]
pub struct OrderedAdmissionPermit {
    state: Arc<OrderedAdmissionState>,
    peer: Arc<PeerState>,
    channel: u8,
    critical: bool,
}

#[derive(Debug)]
pub(crate) struct OrderedPeerAdmissionCounts {
    pub(crate) regular: AtomicUsize,
    pub(crate) critical: AtomicUsize,
    pub(crate) regular_lanes: [AtomicUsize; 64],
}

impl Default for OrderedPeerAdmissionCounts {
    fn default() -> Self {
        Self {
            regular: AtomicUsize::new(0),
            critical: AtomicUsize::new(0),
            regular_lanes: std::array::from_fn(|_| AtomicUsize::new(0)),
        }
    }
}

#[derive(Debug)]
pub(crate) struct OrderedAdmissionState {
    pub(crate) limits: OrderedAdmissionConfig,
    pub(crate) regular_total: AtomicUsize,
    pub(crate) critical_total: AtomicUsize,
}

#[derive(Debug)]
pub(crate) struct OrderedAdmissionQueues {
    pub(crate) regular: mpsc::Sender<OrderedEvent>,
    pub(crate) critical: mpsc::Sender<OrderedEvent>,
    pub(crate) budget: Arc<OrderedAdmissionState>,
}

impl Drop for OrderedAdmissionPermit {
    fn drop(&mut self) {
        if self.critical {
            decrement_admission_counter(&self.peer.receive.ordered_admission.critical);
            decrement_admission_counter(&self.state.critical_total);
        } else {
            decrement_admission_counter(
                &self.peer.receive.ordered_admission.regular_lanes[self.channel as usize],
            );
            decrement_admission_counter(&self.peer.receive.ordered_admission.regular);
            decrement_admission_counter(&self.state.regular_total);
        }
    }
}

fn decrement_admission_counter(counter: &AtomicUsize) {
    let previous = counter.fetch_sub(1, Ordering::Relaxed);
    debug_assert!(previous > 0, "ordered admission counter underflow");
}

fn try_increment_admission_counter(counter: &AtomicUsize, limit: usize) -> bool {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        if current >= limit {
            return false;
        }
        match counter.compare_exchange_weak(
            current,
            current + 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

impl OrderedAdmissionState {
    pub(crate) fn reserve(
        self: &Arc<Self>,
        peer: &Arc<PeerState>,
        channel: u8,
    ) -> Option<OrderedAdmissionPermit> {
        let critical = channel == self.limits.critical_channel;
        if critical {
            let peer_limit = self
                .limits
                .critical_per_peer
                .min(self.limits.critical_per_lane);
            if !try_increment_admission_counter(
                &peer.receive.ordered_admission.critical,
                peer_limit,
            ) {
                return None;
            }
            if !try_increment_admission_counter(&self.critical_total, self.limits.critical_capacity)
            {
                decrement_admission_counter(&peer.receive.ordered_admission.critical);
                return None;
            }
        } else {
            let lane = &peer.receive.ordered_admission.regular_lanes[channel as usize];
            if !try_increment_admission_counter(lane, self.limits.per_lane) {
                return None;
            }
            if !try_increment_admission_counter(
                &peer.receive.ordered_admission.regular,
                self.limits.per_peer,
            ) {
                decrement_admission_counter(lane);
                return None;
            }
            if !try_increment_admission_counter(&self.regular_total, self.limits.regular_capacity) {
                decrement_admission_counter(&peer.receive.ordered_admission.regular);
                decrement_admission_counter(lane);
                return None;
            }
        }
        Some(OrderedAdmissionPermit {
            state: self.clone(),
            peer: peer.clone(),
            channel,
            critical,
        })
    }
}

impl TransportHandle {
    /// Install independent bounded regular and critical ordered queues with outstanding-work quotas.
    pub fn enable_ordered_admission(
        &self,
        config: OrderedAdmissionConfig,
    ) -> Result<(mpsc::Receiver<OrderedEvent>, mpsc::Receiver<OrderedEvent>)> {
        if config.regular_capacity == 0
            || config.critical_capacity == 0
            || config.per_lane == 0
            || config.per_peer == 0
            || config.critical_per_lane == 0
            || config.critical_per_peer == 0
            || config.critical_channel > 63
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "ordered admission limits must be positive",
            )
            .into());
        }
        let mut configured = self.ordered_admission.write();
        if configured.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "ordered event queue already installed",
            )
            .into());
        }
        let (regular_tx, regular_rx) = mpsc::channel(config.regular_capacity);
        let (critical_tx, critical_rx) = mpsc::channel(config.critical_capacity);
        let state = Arc::new(OrderedAdmissionState {
            limits: config,
            regular_total: AtomicUsize::new(0),
            critical_total: AtomicUsize::new(0),
        });
        *configured = Some(Arc::new(OrderedAdmissionQueues {
            regular: regular_tx,
            critical: critical_tx,
            budget: state,
        }));
        Ok((regular_rx, critical_rx))
    }
}
