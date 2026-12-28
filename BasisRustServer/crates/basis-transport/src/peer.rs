//! Identity and independent state for one connection incarnation.
//! Grouping fields never puts a lock around a group. The two send loops still
//! take a per-peer send turn, and receive cursors keep their own mutexes.
use crate::admission::OrderedPeerAdmissionCounts;
use crate::fragment::IncomingFragmentState;
use crate::mtu::MtuProbeState;
use crate::reliable::ack::AckState;
use crate::reliable::ordered::OrderedReceiveState;
use crate::reliable::receive::UnorderedReceiveState;
use crate::reliable::send::{OutgoingReliable, PendingReliable};
use crate::reliable::staging::StagedDatagram;
use crate::reliable::ReliableDispatchWake;
use crate::reorder_budget::PeerReorderUsage;
use crate::session_gate::SessionReadGate;
use crate::{sealed_inbound, PeerId, PeerSessionReadLease};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug)]
pub(crate) struct PeerState {
    pub(crate) id: PeerId,
    pub(crate) addr: SocketAddr,
    pub(crate) connection_number: u8,
    pub(crate) connect_time: i64,
    pub(crate) read_gate: SessionReadGate,
    /// Set whenever this peer has queued payloads, in-flight packets, or dirty ACKs. The
    /// dispatch loop skips peers without it, so a settled server stops paying per-peer polling cost.
    pub(crate) reliable_active: AtomicBool,
    pub(crate) dispatch_wake: Arc<ReliableDispatchWake>,
    pub(crate) send: PeerReliableSend,
    pub(crate) receive: PeerReliableReceive,
    pub(crate) control: PeerControl,
}

#[derive(Debug, Default)]
pub(crate) struct PeerReliableSend {
    pub(crate) next_reliable_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    pub(crate) next_sequenced_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    pub(crate) next_fragment_id: AtomicU16,
    /// In-flight reliable packets grouped by channel id. Each channel is an ordered deque so
    /// that (a) the number of unacknowledged packets is `len()` in O(1) instead of a
    /// per-pass HashMap build, and (b) an ACK only has to pop from the front, turning ACK
    /// processing from O(pending) into O(acked).
    pub(crate) pending_reliable: parking_lot::Mutex<HashMap<u8, VecDeque<PendingReliable>>>,
    /// Mirror of the total length of every `pending_reliable` queue. Kept as a counter so the
    /// overflow guard and the status line stay O(1) instead of walking every in-flight packet.
    pub(crate) pending_total: AtomicUsize,
    /// Datagrams not yet accepted by the kernel. Kept per peer so one full socket send queue
    /// cannot block dispatch to other peers or lose ACKs cleared while building the batch.
    /// Both producers share `reliable_send_turn`; a blocked retry skips batch construction, so
    /// this holds at most one batch, bounded by MAX_PENDING_RELIABLE_PER_PEER reliable packets
    /// plus dirty ACKs for at most 256 channel IDs.
    pub(crate) pending_datagrams: parking_lot::Mutex<VecDeque<StagedDatagram>>,
    pub(crate) pending_datagram_bytes: AtomicUsize,
    /// The dispatcher and retransmit loop share one peer send queue. A nonblocking try-lock
    /// gives one loop exclusive ownership for a peer turn without making either loop wait.
    pub(crate) reliable_send_turn: parking_lot::Mutex<()>,
    /// Serializes reliable admission with completion-fence snapshots.
    pub(crate) admitted_generation: AtomicU64,
    pub(crate) outgoing_reliable: parking_lot::Mutex<HashMap<u8, VecDeque<OutgoingReliable>>>,
    pub(crate) queued_reliable_bytes: AtomicUsize,
    pub(crate) queued_reliable_packets: AtomicUsize,
}

#[derive(Debug, Default)]
pub(crate) struct PeerReliableReceive {
    /// Fixed session-owned quota counters. The 64 regular lane counters are inline (~512 B).
    pub(crate) ordered_admission: OrderedPeerAdmissionCounts,
    pub(crate) remote_sequenced_sequence: parking_lot::Mutex<HashMap<u8, u16>>,
    pub(crate) remote_unordered_sequence: parking_lot::Mutex<HashMap<u8, UnorderedReceiveState>>,
    /// Per-channel ordered receive cursors. The fixed 128-entry history lets an
    /// already admitted duplicate be re-ACKed without ACKing an uncommitted old value.
    pub(crate) remote_ordered_sequence: parking_lot::Mutex<HashMap<u8, OrderedReceiveState>>,
    pub(crate) incoming_fragments: parking_lot::Mutex<IncomingFragmentState>,
    pub(crate) ordered_reorder_active: AtomicBool,
    pub(crate) reorder_usage: Arc<PeerReorderUsage>,
    pub(crate) outgoing_acks: parking_lot::Mutex<HashMap<u8, AckState>>,
}

#[derive(Debug)]
pub(crate) struct PeerControl {
    pub(crate) last_seen: parking_lot::Mutex<Instant>,
    pub(crate) inbound_seal: parking_lot::Mutex<sealed_inbound::InboundSeal>,
    pub(crate) next_ping_sequence: AtomicU16,
    pub(crate) confirmed_mtu: AtomicUsize,
    pub(crate) mtu_probe: parking_lot::Mutex<MtuProbeState>,
}

impl PeerState {
    pub(crate) fn new(
        id: PeerId,
        addr: SocketAddr,
        connection_number: u8,
        connect_time: i64,
        initial_mtu: usize,
        inbound_seal: sealed_inbound::InboundSeal,
        dispatch_wake: Arc<ReliableDispatchWake>,
    ) -> Self {
        let now = Instant::now();
        Self {
            id,
            addr,
            connection_number,
            connect_time,
            read_gate: SessionReadGate::default(),
            reliable_active: AtomicBool::new(false),
            dispatch_wake,
            send: PeerReliableSend::default(),
            receive: PeerReliableReceive::default(),
            control: PeerControl {
                last_seen: parking_lot::Mutex::new(now),
                inbound_seal: parking_lot::Mutex::new(inbound_seal),
                next_ping_sequence: AtomicU16::new(0),
                confirmed_mtu: AtomicUsize::new(initial_mtu),
                mtu_probe: parking_lot::Mutex::new(MtuProbeState::new(now)),
            },
        }
    }

    #[inline]
    pub(crate) fn mark_reliable_active(&self) {
        self.reliable_active.store(true, Ordering::Release);
        self.dispatch_wake.wake();
    }

    #[inline]
    pub(crate) fn mark_ordered_reorder_active(&self) {
        self.receive
            .ordered_reorder_active
            .store(true, Ordering::Release);
        self.dispatch_wake.wake();
    }

    pub(crate) fn total_pending(&self) -> usize {
        self.send.pending_total.load(Ordering::Relaxed)
    }

    pub(crate) fn total_queued(&self) -> usize {
        self.send
            .outgoing_reliable
            .lock()
            .values()
            .map(VecDeque::len)
            .sum()
    }

    /// Clear `reliable_active` once nothing is queued, in flight, or waiting to be ACKed.
    /// Keep all producer locks held through the clear so a concurrent producer either becomes
    /// visible here or sets the flag again after publishing its work.
    pub(crate) fn refresh_reliable_active(&self) {
        let datagrams = self.send.pending_datagrams.lock();
        if !datagrams.is_empty() {
            return;
        }
        let pending = self.send.pending_reliable.lock();
        if pending.values().any(|queue| !queue.is_empty()) {
            return;
        }
        let outgoing = self.send.outgoing_reliable.lock();
        if outgoing.values().any(|queue| !queue.is_empty()) {
            return;
        }
        let acks = self.receive.outgoing_acks.lock();
        if acks.values().any(|ack| ack.dirty) {
            return;
        }
        self.reliable_active.store(false, Ordering::Release);
    }

    pub(crate) fn clear_ordered_reorder(&self) {
        self.read_gate.close_admission();
        self.read_gate
            .ordered_cleanup_pending
            .store(true, Ordering::Release);
        self.flush_ordered_reorder_cleanup();
    }

    pub(crate) fn flush_ordered_reorder_cleanup(&self) {
        loop {
            if !self
                .read_gate
                .ordered_cleanup_pending
                .load(Ordering::Acquire)
            {
                return;
            }
            let Some(mut receive) = self.receive.remote_ordered_sequence.try_lock() else {
                // The ordered receive guard flushes this flag after dropping its cursor.
                return;
            };
            if !self
                .read_gate
                .ordered_cleanup_pending
                .swap(false, Ordering::AcqRel)
            {
                return;
            }
            receive.clear();
            *self.receive.incoming_fragments.lock() = IncomingFragmentState::default();
            self.receive
                .ordered_reorder_active
                .store(false, Ordering::Release);
            drop(receive);
            // A concurrent close can set the flag while the cursor is held. Loop once more
            // so that a request cannot be stranded between the final check and unlock.
        }
    }
}

/// An incarnation of a connection, so queued work cannot target a reused peer ID.
#[derive(Debug, Clone)]
pub struct PeerSession {
    pub(crate) peer: PeerId,
    pub(crate) state: Arc<PeerState>,
}

impl PeerSession {
    /// Configured or negotiated datagram size for this connection.
    pub fn mtu(&self) -> usize {
        self.state.control.confirmed_mtu.load(Ordering::Relaxed)
    }

    pub fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer
    }

    pub fn try_read_lease(&self) -> Option<PeerSessionReadLease> {
        self.state.read_gate.try_acquire(self.peer, &self.state)
    }

    pub async fn wait_for_read_leases(&self) {
        self.state.read_gate.close_admission();
        self.state.read_gate.wait_for_readers().await;
    }
}
