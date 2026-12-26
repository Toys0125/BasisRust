//! Order departure delivery and peer-ID reuse against concurrent join fanout.
use super::{request_disconnect, ServerState};
use basis_protocol::{channels, io::NetWriter};
use basis_transport::{PeerId, PeerSession};
use std::{
    collections::HashSet,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use tracing::warn;

const LEAVE_BROADCAST_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const LEAVE_BARRIER_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn spawn_leave_broadcast_loop(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(LEAVE_BROADCAST_INTERVAL).await;
            if state.shutdown.load(Ordering::Relaxed) {
                break;
            }
            flush_pending_leaves(&state).await;
        }
    })
}

fn serialize_leave_batch(leaves: &[PeerId]) -> Vec<u8> {
    let mut writer = NetWriter::with_capacity(std::mem::size_of_val(leaves));
    for peer in leaves {
        writer.put_u16(*peer);
    }
    writer.into_vec()
}

async fn wait_reliable_barrier(state: &ServerState, mut pending: Vec<(PeerSession, u64)>) -> bool {
    let deadline = Instant::now() + LEAVE_BARRIER_TIMEOUT;
    loop {
        if state.shutdown.load(Ordering::Relaxed) {
            return false;
        }
        pending.retain(|(session, generation)| {
            !state.transport.reliable_idle_through(session, *generation)
        });
        if pending.is_empty() {
            return true;
        }
        if Instant::now() >= deadline {
            // A large departure can find many stalled recipients. Sample once per
            // barrier so diagnostics explain the outstanding work without logging payloads.
            if let Some((session, generation)) = pending.first() {
                warn!(
                    recipients = pending.len(),
                    sample_peer = session.peer_id(),
                    unacked_by_channel_method = ?state.transport.unacknowledged_through(session, *generation),
                    "reliable departure fence timed out"
                );
            }
            for (session, generation) in &pending {
                if state.transport.reliable_idle_through(session, *generation) {
                    continue;
                }
                warn!(
                    peer = session.peer_id(),
                    "disconnecting stalled reliable recipient"
                );
                if let Err(error) =
                    request_disconnect(state, session, "Reliable delivery stalled").await
                {
                    warn!(
                        peer = session.peer_id(),
                        "failed to disconnect stalled recipient: {error:#}"
                    );
                }
            }
            // Never release IDs merely because the deadline elapsed. Only ACKed,
            // closed or replaced recipient sessions satisfy the retirement barrier.
            return pending.iter().all(|(session, generation)| {
                state.transport.reliable_idle_through(session, *generation)
            });
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn flush_pending_leaves(state: &ServerState) {
    let mut leaves = {
        let mut pending = state.pending_leaves.lock();
        if pending.is_empty() {
            return;
        }
        std::mem::take(&mut *pending)
    };
    leaves.sort_unstable();
    leaves.dedup();

    // Serialize join producers with retirement: no locally captured old join
    // record may be enqueued after its leave has been acknowledged.
    let _join_delivery = state.join_delivery.lock().await;
    let payload = serialize_leave_batch(&leaves);
    let leavers = leaves.iter().copied().collect::<HashSet<_>>();
    let recipients = state
        .authenticated_peers
        .iter()
        .filter(|entry| !leavers.contains(entry.key()))
        .filter_map(|entry| entry.session.clone())
        .filter(|session| state.transport.is_current_session(session))
        .collect::<Vec<_>>();
    let before_leave = recipients
        .iter()
        .filter_map(|session| {
            state
                .transport
                .reliable_fence(session)
                .map(|generation| (session.clone(), generation))
        })
        .collect::<Vec<_>>();

    // History and ownership cleanup use other channels. Drain their earlier
    // delivery before the leave, so a delayed join cannot recreate a ghost.
    if !wait_reliable_barrier(state, before_leave).await {
        state.pending_leaves.lock().extend(leaves);
        return;
    }
    let mut awaiting_admission = recipients;
    let mut leave_fences = Vec::with_capacity(awaiting_admission.len());
    let deadline = Instant::now() + LEAVE_BARRIER_TIMEOUT;
    loop {
        awaiting_admission.retain(|session| {
            if !state.transport.is_current_session(session) {
                return false;
            }
            if let Some(generation) = state.transport.queue_reliable_ordered_fenced(
                session,
                channels::DISCONNECTION,
                &payload,
            ) {
                leave_fences.push((session.clone(), generation));
                state
                    .statistics
                    .outbound_packets
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
            true
        });
        if awaiting_admission.is_empty() {
            break;
        }
        if state.shutdown.load(Ordering::Relaxed) {
            state.pending_leaves.lock().extend(leaves);
            return;
        }
        if Instant::now() >= deadline {
            // Transient queue pressure gets the same grace period as an outstanding ACK.
            for session in &awaiting_admission {
                if let Err(error) =
                    request_disconnect(state, session, "Unable to queue departure update").await
                {
                    warn!(
                        peer = session.peer_id(),
                        "failed to disconnect full leave recipient: {error:#}"
                    );
                }
            }
            if awaiting_admission
                .iter()
                .any(|session| state.transport.is_current_session(session))
            {
                state.pending_leaves.lock().extend(leaves);
                return;
            }
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Keep IDs reserved until all earlier cleanup and leave packets are ACKed.
    // Newly admitted incarnations cannot have old join history: membership was
    // removed before this batch, and their initial fanout waits on join_delivery.
    // Later leave batches reference disjoint IDs; this is not a general producer fence.
    if !wait_reliable_barrier(state, leave_fences).await {
        state.pending_leaves.lock().extend(leaves);
        return;
    }
    if !state.shutdown.load(Ordering::Relaxed) {
        for peer in leaves {
            state.transport.recycle_peer_id(peer);
            #[cfg(test)]
            state.retiring_peer_ids.remove(&peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leave_batch_matches_current_basis_disconnect_wire() {
        let leaves = [1u16, 2, 513, u16::MAX];
        assert_eq!(
            serialize_leave_batch(&leaves),
            vec![1, 0, 2, 0, 1, 2, 255, 255]
        );

        let mass_leave = serialize_leave_batch(&(0..1500u16).collect::<Vec<_>>());
        assert_eq!(mass_leave.len(), 3000);
    }
}
