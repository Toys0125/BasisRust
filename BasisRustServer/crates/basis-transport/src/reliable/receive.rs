//! Sequenced and unordered reliable message admission.
use crate::fragment::{FragmentInsertError, IncomingFragment};
use crate::peer::PeerState;
use crate::reliable::ack::{queue_ack, queue_reliable_sequenced_ack};
use crate::wire::{
    build_reliable_sequenced_ack, relative_sequence, DeliveryMethod, DEFAULT_WINDOW_SIZE,
    MAX_SEQUENCE,
};
use crate::{PeerId, PeerSession, Result, ServerEvent, TransportError, TransportHandle};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Debug)]
pub(crate) struct UnorderedReceiveState {
    pub(crate) expected: u16,
    pub(crate) received: [Option<u16>; DEFAULT_WINDOW_SIZE],
}

impl Default for UnorderedReceiveState {
    fn default() -> Self {
        Self {
            expected: 0,
            received: [None; DEFAULT_WINDOW_SIZE],
        }
    }
}

impl UnorderedReceiveState {
    fn contains(&self, sequence: u16) -> bool {
        self.received[sequence as usize % DEFAULT_WINDOW_SIZE] == Some(sequence)
    }

    fn commit(&mut self, sequence: u16) {
        self.received[sequence as usize % DEFAULT_WINDOW_SIZE] = Some(sequence);
        while self.contains(self.expected) {
            self.expected = self.expected.wrapping_add(1) % MAX_SEQUENCE;
        }
    }
}

pub(crate) async fn dispatch_reliable_sequenced(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    make_event: impl FnOnce() -> ServerEvent,
) -> Result<()> {
    if !handle.is_current_peer_state(peer.id, peer) {
        return Ok(());
    }
    match tx.try_reserve() {
        Ok(permit) => {
            let Some((ack_sequence, is_new)) =
                queue_reliable_sequenced_ack(peer, channel_id, sequence)
            else {
                return Ok(());
            };
            // The sequence is already committed. Publish the reserved event
            // even if its ACK fails, since a duplicate only retries the ACK.
            if is_new && handle.is_current_peer_state(peer.id, peer) {
                let event = make_event();
                if !handle.route_realtime(&event, peer) {
                    permit.send(event);
                }
            }
            let ack =
                build_reliable_sequenced_ack(peer.connection_number, channel_id, ack_sequence);
            handle.send_control_reply(&ack, peer.addr).await?;
        }
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle
                .hooks
                .event_full_count
                .fetch_add(1, Ordering::Relaxed);
            let ack_sequence = {
                let mut sequences = peer.receive.remote_sequenced_sequence.lock();
                let current = sequences.get(&channel_id).copied().unwrap_or_default();
                if relative_sequence(sequence, current) <= 0 {
                    current
                } else if handle.route_realtime(&make_event(), peer) {
                    sequences.insert(channel_id, sequence);
                    sequence
                } else {
                    // No ordinary event slot and no realtime consumer. Leave it unACKed.
                    return Ok(());
                }
            };
            let ack =
                build_reliable_sequenced_ack(peer.connection_number, channel_id, ack_sequence);
            handle.send_control_reply(&ack, peer.addr).await?;
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return Err(TransportError::EventChannelClosed)
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn admit_reliable_unordered(
    handle: &TransportHandle,
    tx: &mpsc::Sender<ServerEvent>,
    peer_id: PeerId,
    peer: &Arc<PeerState>,
    channel_id: u8,
    sequence: u16,
    make_event: impl FnOnce() -> ServerEvent,
    fragment: Option<IncomingFragment>,
) -> Result<()> {
    if !handle.is_current_peer_state(peer_id, peer) {
        return Ok(());
    }
    let mut receive = peer.receive.remote_unordered_sequence.lock();
    if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
        return Ok(());
    }
    let state = receive.entry(channel_id).or_default();
    if state.contains(sequence) {
        queue_ack(peer, channel_id, sequence);
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .unordered_duplicates
                .fetch_add(1, Ordering::Relaxed);
        }
        return Ok(());
    }
    let distance = relative_sequence(sequence, state.expected);
    if distance < 0 || distance as usize >= DEFAULT_WINDOW_SIZE {
        return Ok(());
    }
    if let Some(fragment) = fragment {
        // Fragment assemblies reserve their full completion capacity before ACK. Keep
        // fragmented ReliableUnordered admission at the channel's contiguous receive edge:
        // otherwise a later message can reserve scarce bytes first and pin an earlier
        // unACKed packet at the sender's window base. The wire delivery mode stays unordered;
        // this only delays fragment ACKs until prior channel sequences are admitted.
        if distance != 0 {
            return Ok(());
        }
        // A full consumer queue leaves this datagram unACKed; the sender retries it.
        let permit = match tx.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => return Ok(()),
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(TransportError::EventChannelClosed);
            }
        };
        let ServerEvent::Message {
            channel, payload, ..
        } = make_event()
        else {
            return Ok(());
        };
        let mut incoming = peer.receive.incoming_fragments.lock();
        let Some(budget) = incoming.reserve_part(
            channel_id,
            fragment,
            payload.len(),
            &handle.reorder_budget,
            &peer.receive.reorder_usage,
        ) else {
            return Ok(());
        };
        let inserted = incoming.insert(channel_id, fragment, payload, budget, &[]);
        drop(incoming);
        match inserted {
            Err(FragmentInsertError::Invalid(_, _)) => {
                return Err(TransportError::InvalidFragment(peer_id));
            }
            Err(FragmentInsertError::Limit(_, _)) => {
                // Keep the receive cursor and ACK unchanged while current assemblies use
                // the peer's bounded budget. The sender will retry after capacity frees.
                return Ok(());
            }
            Err(FragmentInsertError::Budget(_, _)) => return Ok(()),
            Ok(None) => {
                state.commit(sequence);
                queue_ack(peer, channel_id, sequence);
            }
            Ok(Some((payload, budgets))) => {
                let event = ServerEvent::Message {
                    peer: peer_id,
                    session: PeerSession {
                        peer: peer_id,
                        state: peer.clone(),
                    },
                    channel,
                    delivery: DeliveryMethod::ReliableUnordered,
                    payload,
                };
                let consumed = handle.route_realtime(&event, peer);
                if peer.read_gate.is_closed() || !handle.is_current_peer_state(peer_id, peer) {
                    return Ok(());
                }
                state.commit(sequence);
                queue_ack(peer, channel_id, sequence);
                if !consumed {
                    permit.send(event);
                }
                drop(budgets);
            }
        }
        return Ok(());
    }
    let permit = match tx.try_reserve() {
        Ok(permit) => Some(permit),
        Err(mpsc::error::TrySendError::Full(())) => {
            #[cfg(test)]
            handle
                .hooks
                .event_full_count
                .fetch_add(1, Ordering::Relaxed);
            None
        }
        Err(mpsc::error::TrySendError::Closed(())) => {
            return Err(TransportError::EventChannelClosed);
        }
    };
    let event = make_event();
    let consumed = handle.route_realtime(&event, peer);
    if peer.read_gate.is_closed()
        || !handle.is_current_peer_state(peer_id, peer)
        || (permit.is_none() && !consumed)
    {
        return Ok(());
    }
    state.commit(sequence);
    queue_ack(peer, channel_id, sequence);
    if let Some(permit) = permit.filter(|_| !consumed) {
        permit.send(event);
    }
    Ok(())
}
