//! Ordered receive cursors, retryable admission and bounded backlog draining.
use crate::fragment::{FragmentInsertError, IncomingFragment};
use crate::peer::PeerState;
use crate::reliable::ack::queue_ack;
use crate::reliable::MAX_ORDERED_DRAIN_PER_PEER_PER_PASS;
use crate::reorder_budget::ReorderBudgetToken;
use crate::wire::{
    relative_sequence, DeliveryMethod, DEFAULT_WINDOW_SIZE, MAX_RELIABLE_FRAGMENT_PARTS,
    MAX_SEQUENCE,
};
use crate::{OrderedEvent, PeerSession, Result, ServerEvent, TransportError, TransportHandle};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

const MAX_ORDERED_REORDER_AHEAD: usize = DEFAULT_WINDOW_SIZE - 1;

/// Owns the ordered receive cursor and services cleanup requested reentrantly by a callback
/// after releasing the cursor. Cleanup never waits for a callback or spawns a background task.
struct OrderedReceiveGuard<'a> {
    peer: &'a PeerState,
    receive: Option<parking_lot::MutexGuard<'a, HashMap<u8, OrderedReceiveState>>>,
}

impl<'a> OrderedReceiveGuard<'a> {
    fn for_current(handle: &TransportHandle, peer: &'a Arc<PeerState>) -> Option<Self> {
        let available = || {
            !peer
                .read_gate
                .ordered_callback_active
                .load(Ordering::Acquire)
                && !peer.read_gate.is_closed()
                && handle.is_current_peer_state(peer.id, peer)
        };
        if !available() {
            return None;
        }
        let guard = Self {
            peer,
            receive: Some(peer.receive.remote_ordered_sequence.lock()),
        };
        // A concurrent callback or retirement can win while we wait for the cursor.
        available().then_some(guard)
    }

    fn refresh_active(&self) {
        let has_buffered = self.values().any(|state| !state.future.is_empty());
        self.peer
            .receive
            .ordered_reorder_active
            .store(has_buffered, Ordering::Release);
    }

    fn route_realtime(
        &mut self,
        handle: &TransportHandle,
        event: &ServerEvent,
        expected: &'a Arc<PeerState>,
    ) -> bool {
        let ServerEvent::Message { peer, .. } = event else {
            return false;
        };
        if *peer != expected.id
            || expected.read_gate.is_closed()
            || !handle.is_current_peer_state(*peer, expected)
        {
            return false;
        }
        let Some(handler) = handle.realtime_handler.read().clone() else {
            return false;
        };

        expected
            .read_gate
            .ordered_callback_active
            .store(true, Ordering::Release);
        let callback_guard = OrderedCallbackGuard(&expected.read_gate.ordered_callback_active);
        drop(self.receive.take());
        let consumed = handler(
            event,
            PeerSession {
                peer: *peer,
                state: expected.clone(),
            },
        );
        self.receive = Some(expected.receive.remote_ordered_sequence.lock());
        drop(callback_guard);
        consumed
    }
}

struct OrderedCallbackGuard<'a>(&'a AtomicBool);

impl Drop for OrderedCallbackGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl std::ops::Deref for OrderedReceiveGuard<'_> {
    type Target = HashMap<u8, OrderedReceiveState>;

    fn deref(&self) -> &Self::Target {
        self.receive
            .as_deref()
            .expect("ordered receive guard is held")
    }
}

impl std::ops::DerefMut for OrderedReceiveGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.receive
            .as_deref_mut()
            .expect("ordered receive guard is held")
    }
}

impl Drop for OrderedReceiveGuard<'_> {
    fn drop(&mut self) {
        drop(self.receive.take());
        self.peer.flush_ordered_reorder_cleanup();
    }
}

#[derive(Debug)]
pub(crate) struct OrderedReceiveState {
    pub(crate) expected: u16,
    pub(crate) committed: [Option<u16>; DEFAULT_WINDOW_SIZE],
    pub(crate) future: HashMap<u16, RetainedOrderedMessage>,
}

#[derive(Debug)]
pub(crate) struct RetainedOrderedMessage {
    pub(crate) payload: Bytes,
    pub(crate) fragment: Option<IncomingFragment>,
    pub(crate) budgets: Vec<ReorderBudgetToken>,
}

fn buffered_fragment_parts(
    receive: &OrderedReceiveGuard<'_>,
    channel_id: u8,
    fragment: IncomingFragment,
) -> [bool; MAX_RELIABLE_FRAGMENT_PARTS] {
    let mut present = [false; MAX_RELIABLE_FRAGMENT_PARTS];
    if let Some(state) = receive.get(&channel_id) {
        for retained in state.future.values() {
            if let Some(buffered) = retained.fragment {
                if buffered.id == fragment.id && buffered.total == fragment.total {
                    present[buffered.part as usize] = true;
                }
            }
        }
    }
    present
}

impl Default for OrderedReceiveState {
    fn default() -> Self {
        Self {
            expected: 0,
            committed: [None; DEFAULT_WINDOW_SIZE],
            future: HashMap::new(),
        }
    }
}

impl OrderedReceiveState {
    pub(crate) fn is_committed(&self, sequence: u16) -> bool {
        self.committed[sequence as usize % DEFAULT_WINDOW_SIZE] == Some(sequence)
    }

    fn commit(&mut self, sequence: u16) {
        debug_assert_eq!(sequence, self.expected);
        self.committed[sequence as usize % DEFAULT_WINDOW_SIZE] = Some(sequence);
        self.expected = sequence.wrapping_add(1) % MAX_SEQUENCE;
    }
}

/// A single peer and LiteNetLib channel. Direct receive and deferred draining
/// share the same cursor, fragment assembly and commit path.
pub(crate) struct OrderedChannel<'a> {
    pub(crate) handle: &'a TransportHandle,
    pub(crate) tx: &'a mpsc::Sender<ServerEvent>,
    pub(crate) peer: &'a Arc<PeerState>,
    pub(crate) channel_id: u8,
}

impl<'a> OrderedChannel<'a> {
    fn is_current(&self) -> bool {
        self.handle.is_current_peer_state(self.peer.id, self.peer)
    }

    fn with_open(&self, action: impl FnOnce()) -> bool {
        self.peer
            .read_gate
            .with_open(|| self.is_current(), action)
            .is_some()
    }

    fn reject_budget(&self) {
        if self.handle.extended_statistics_enabled() {
            self.handle
                .stats
                .ordered_reorder_budget_rejections
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn admit(
        &self,
        sequence: u16,
        payload: &[u8],
        fragment: Option<IncomingFragment>,
    ) -> Result<()> {
        let Some(mut receive) = OrderedReceiveGuard::for_current(self.handle, self.peer) else {
            return Ok(());
        };
        let state = receive.entry(self.channel_id).or_default();
        if state.is_committed(sequence) || state.future.contains_key(&sequence) {
            // Only re-ACK committed history or an already budgeted future entry.
            // At initial sequence zero, MAX_SEQUENCE - 1 has never been received.
            if self.with_open(|| queue_ack(self.peer, self.channel_id, sequence)) {
                #[cfg(test)]
                self.handle
                    .hooks
                    .ordered_duplicate_count
                    .fetch_add(1, Ordering::Relaxed);
                if self.handle.extended_statistics_enabled() {
                    self.handle
                        .stats
                        .ordered_reorder_duplicates
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            return Ok(());
        }

        let distance = relative_sequence(sequence, state.expected);
        if distance == 0 {
            if self.advance(
                &mut receive,
                sequence,
                Bytes::copy_from_slice(payload),
                fragment,
                None,
            )? {
                self.drain(&mut receive, MAX_ORDERED_DRAIN_PER_PEER_PER_PASS)?;
                receive.refresh_active();
            }
        } else if distance > 0 && distance as usize <= MAX_ORDERED_REORDER_AHEAD {
            self.buffer_future(state, sequence, payload, fragment);
        } else {
            #[cfg(test)]
            self.handle
                .hooks
                .ordered_rejected_count
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn buffer_future(
        &self,
        state: &mut OrderedReceiveState,
        sequence: u16,
        payload: &[u8],
        fragment: Option<IncomingFragment>,
    ) {
        let budget = if state.future.len() < MAX_ORDERED_REORDER_AHEAD {
            self.handle
                .reorder_budget
                .try_reserve(&self.peer.receive.reorder_usage, payload.len())
        } else {
            None
        };
        let Some(budget) = budget else {
            #[cfg(test)]
            self.handle
                .hooks
                .ordered_rejected_count
                .fetch_add(1, Ordering::Relaxed);
            self.reject_budget();
            return;
        };
        let retained = RetainedOrderedMessage {
            payload: Bytes::copy_from_slice(payload),
            fragment,
            budgets: vec![budget],
        };
        if self.retain_and_ack(state, sequence, retained)
            && self.handle.extended_statistics_enabled()
        {
            self.handle
                .stats
                .ordered_reorder_buffered
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn retain_and_ack(
        &self,
        state: &mut OrderedReceiveState,
        sequence: u16,
        retained: RetainedOrderedMessage,
    ) -> bool {
        self.with_open(|| {
            state.future.insert(sequence, retained);
            self.peer.mark_ordered_reorder_active();
            queue_ack(self.peer, self.channel_id, sequence);
        })
    }

    fn drain(&self, receive: &mut OrderedReceiveGuard<'a>, limit: usize) -> Result<usize> {
        let mut drained = 0;
        while drained < limit {
            let state = receive.entry(self.channel_id).or_default();
            let sequence = state.expected;
            let Some(retained) = state.future.remove(&sequence) else {
                break;
            };
            if !self.advance(
                receive,
                sequence,
                retained.payload,
                retained.fragment,
                Some(retained.budgets),
            )? {
                break;
            }
            drained += 1;
            if self.handle.extended_statistics_enabled() {
                self.handle
                    .stats
                    .ordered_reorder_drained
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(drained)
    }

    /// Advance exactly one expected sequence. A direct packet can be retried by
    /// the sender until ACK. A buffered packet was already ACKed and must retain
    /// its budget if assembly or event admission needs to retry.
    fn advance(
        &self,
        receive: &mut OrderedReceiveGuard<'a>,
        sequence: u16,
        payload: Bytes,
        fragment: Option<IncomingFragment>,
        budgets: Option<Vec<ReorderBudgetToken>>,
    ) -> Result<bool> {
        let buffered = budgets.is_some();
        let (payload, budgets) = if let Some(fragment) = fragment {
            let mut incoming = self.peer.receive.incoming_fragments.lock();
            let budget = match budgets {
                Some(mut tokens) => tokens.pop().expect("retained fragment owns a reservation"),
                None => {
                    let Some(token) = incoming.reserve_part(
                        self.channel_id,
                        fragment,
                        payload.len(),
                        &self.handle.reorder_budget,
                        &self.peer.receive.reorder_usage,
                    ) else {
                        self.reject_budget();
                        return Ok(false);
                    };
                    token
                }
            };
            let present = buffered_fragment_parts(receive, self.channel_id, fragment);
            let inserted = incoming.insert(self.channel_id, fragment, payload, budget, &present);
            drop(incoming);
            match inserted {
                Ok(None) => {
                    let state = receive.entry(self.channel_id).or_default();
                    return Ok(self.with_open(|| {
                        state.commit(sequence);
                        if !buffered {
                            queue_ack(self.peer, self.channel_id, sequence);
                        }
                    }));
                }
                Ok(Some((assembled, reservations))) => (assembled, Some(reservations)),
                Err(error) => {
                    let invalid = matches!(error, FragmentInsertError::Invalid(..));
                    if buffered {
                        let (FragmentInsertError::Invalid(payload, token)
                        | FragmentInsertError::Limit(payload, token)
                        | FragmentInsertError::Budget(payload, token)) = error;
                        receive.entry(self.channel_id).or_default().future.insert(
                            sequence,
                            RetainedOrderedMessage {
                                payload,
                                fragment: Some(fragment),
                                budgets: vec![token],
                            },
                        );
                    }
                    if invalid {
                        return Err(TransportError::InvalidFragment(self.peer.id));
                    }
                    return Ok(false);
                }
            }
        } else {
            (payload, budgets)
        };

        // A completed assembly cannot be reconstructed from a retry of its
        // final part alone. Keep the joined bytes and all part charges together.
        let retry = budgets.map(|budgets| RetainedOrderedMessage {
            payload: payload.clone(),
            fragment: None,
            budgets,
        });
        let event = ServerEvent::Message {
            peer: self.peer.id,
            session: PeerSession {
                peer: self.peer.id,
                state: self.peer.clone(),
            },
            channel: self.channel_id / 4,
            delivery: DeliveryMethod::ReliableOrdered,
            payload,
        };
        let consumed = receive.route_realtime(self.handle, &event, self.peer);
        if self.peer.read_gate.is_closed() || !self.is_current() {
            return Ok(false);
        }
        let state = receive.entry(self.channel_id).or_default();
        let result = self.deliver(state, sequence, event, consumed);
        if !matches!(result, Ok(true)) {
            if let Some(retained) = retry {
                if buffered {
                    self.with_open(|| {
                        state.future.insert(sequence, retained);
                    });
                } else {
                    self.retain_and_ack(state, sequence, retained);
                    // A closed ordered route must not evict a live session or
                    // discard a just-completed, now retained assembly.
                    if matches!(result, Err(TransportError::EventChannelClosed)) {
                        return Ok(false);
                    }
                }
            }
        }
        result
    }

    fn deliver(
        &self,
        state: &mut OrderedReceiveState,
        sequence: u16,
        event: ServerEvent,
        realtime_consumed: bool,
    ) -> Result<bool> {
        let admission = self.handle.ordered_admission.read().clone();
        if let Some(queues) = admission {
            if self.peer.read_gate.is_closed() || !self.is_current() {
                return Ok(false);
            }
            if realtime_consumed {
                return Ok(self.commit(state, sequence, || {}));
            }
            let ServerEvent::Message { channel, .. } = &event else {
                return Ok(false);
            };
            let Some(lease) = queues.budget.reserve(self.peer, *channel) else {
                return Ok(false);
            };
            let sender = if *channel == queues.budget.limits.critical_channel {
                &queues.critical
            } else {
                &queues.regular
            };
            let permit = match sender.try_reserve() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Full(())) => return Ok(false),
                Err(mpsc::error::TrySendError::Closed(())) => {
                    return Err(TransportError::EventChannelClosed);
                }
            };
            return Ok(self.commit(state, sequence, || {
                permit.send(OrderedEvent {
                    event,
                    admission: Some(lease),
                });
            }));
        }

        let permit = match self.tx.try_reserve() {
            Ok(permit) => Some(permit),
            Err(mpsc::error::TrySendError::Full(())) => {
                #[cfg(test)]
                self.handle
                    .hooks
                    .event_full_count
                    .fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(TransportError::EventChannelClosed);
            }
        };
        if permit.is_none() && !realtime_consumed {
            return Ok(false);
        }
        Ok(self.commit(state, sequence, || {
            if let Some(permit) = permit.filter(|_| !realtime_consumed) {
                permit.send(event);
            }
        }))
    }

    fn commit(
        &self,
        state: &mut OrderedReceiveState,
        sequence: u16,
        publish: impl FnOnce(),
    ) -> bool {
        #[cfg(test)]
        self.peer.read_gate.wait_before_ordered_commit();
        self.with_open(|| {
            state.commit(sequence);
            queue_ack(self.peer, self.channel_id, sequence);
            publish();
        })
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn deliver_ordered_event(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: crate::PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    state: &mut OrderedReceiveState,
    event: ServerEvent,
) -> Result<bool> {
    assert_eq!(peer_id, peer.id);
    let consumed = handle.route_realtime(&event, peer);
    OrderedChannel {
        handle,
        tx,
        peer,
        channel_id,
    }
    .deliver(state, sequence, event, consumed)
}

pub(crate) fn drain_ordered_peer(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer: &Arc<PeerState>,
    max_messages: usize,
) -> Result<usize> {
    if !peer.receive.ordered_reorder_active.load(Ordering::Acquire) {
        return Ok(0);
    }
    let Some(mut receive) = OrderedReceiveGuard::for_current(handle, peer) else {
        return Ok(0);
    };
    let mut drained = 0;
    let channels = receive.keys().copied().collect::<Vec<_>>();
    for channel_id in channels {
        if drained == max_messages {
            break;
        }
        let channel = OrderedChannel {
            handle,
            tx,
            peer,
            channel_id,
        };
        match channel.drain(&mut receive, max_messages - drained) {
            Ok(count) => drained += count,
            Err(TransportError::EventChannelClosed) => continue,
            Err(err) => return Err(err),
        };
    }
    receive.refresh_active();
    Ok(drained)
}
