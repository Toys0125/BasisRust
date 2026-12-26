//! Transfer complete image cards to the longest-connected remaining player.
use super::*;
use basis_transport::PeerSessionReadLease;

fn remaining_players(state: &ServerState, leaver: PeerId) -> Vec<PeerSessionReadLease> {
    let mut peers: Vec<_> = state
        .join_broadcast
        .lock()
        .peers
        .values()
        .filter(|p| p.peer.id != leaver)
        .filter_map(|p| {
            let session = p.peer.session.as_ref()?;
            let lease = session.try_read_lease()?;
            state
                .transport
                .is_current_session(session)
                .then_some((p.sequence, lease))
        })
        .collect();
    peers.sort_unstable_by_key(|(sequence, lease)| (*sequence, lease.session().peer_id()));
    peers.into_iter().map(|(_, lease)| lease).collect()
}

pub(super) async fn on_departure(state: &ServerState, leaver: PeerId) {
    // Hold the recipients' incarnations through publication. Concurrent departures
    // cannot hand the same cards on again before this notice is queued.
    let recipients =
        if !state.shutdown.load(Ordering::Relaxed) && state.image_cache.lock().has_shared(leaver) {
            remaining_players(state, leaver)
        } else {
            Vec::new()
        };
    let oldest = recipients
        .iter()
        .map(|lease| lease.session().peer_id())
        .find(|id| *id != u16::MAX);
    let keep = state.config.read().keep_shared_media_on_leave;
    let (successor, handed) = state.image_cache.lock().remove_player(leaver, oldest, keep);
    if recipients.is_empty() {
        return;
    }

    announce(
        state,
        &recipients,
        leaver,
        successor,
        Instant::now() + departures::LEAVE_BARRIER_TIMEOUT,
    )
    .await;
    let Some(successor) = successor else { return };
    if handed.is_empty() || !state.config.read().image_cache_enabled {
        return;
    }
    // Build offers one recipient at a time to avoid holding a room-sized
    // cross-product of image headers in memory.
    for lease in &recipients {
        let session = lease.session();
        if !state.transport.is_current_session(session) {
            continue;
        }
        let sends = state
            .image_cache
            .lock()
            .handover_sends(session.peer_id(), successor, &handed);
        deliver_image_cache_sends(state, sends).await;
    }
}

pub(super) async fn announce(
    state: &ServerState,
    recipients: &[PeerSessionReadLease],
    leaver: PeerId,
    successor: Option<PeerId>,
    mut deadline: Instant,
) {
    let mut notice = NetWriter::new();
    notice.put_u8(image_cache::OP_SERVER_HANDOVER);
    notice.put_u16(leaver);
    notice.put_u16(successor.unwrap_or(u16::MAX));
    let payload = image_cache::ReplayPayload::new(Bytes::from(notice.into_vec()));

    // Queue the small ownership notice before the departure fence, independently
    // of download credit. Never leave a reference to a recycled ID in a paced job.
    let mut pending: Vec<_> = recipients.iter().map(|lease| lease.session()).collect();
    loop {
        pending.retain(|session| {
            let notice = image_governor::PendingPayload {
                owner: session.peer_id(),
                payload: payload.clone(),
            };
            send_image_payload(state, session, notice).is_some()
        });
        if pending.is_empty() || state.shutdown.load(Ordering::Relaxed) {
            break;
        }
        if Instant::now() >= deadline {
            // The departure fence can only cover messages that were admitted.
            // A still-connected peer must never see the leave without the notice.
            for session in &pending {
                if let Err(error) =
                    request_disconnect(state, session, "Image handover delivery stalled").await
                {
                    warn!(leaver, peer = session.peer_id(), %error, "failed to retire blocked image recipient");
                }
            }
            pending.retain(|session| state.transport.is_current_session(session));
            if pending.is_empty() {
                break;
            }
            deadline = Instant::now() + departures::LEAVE_BARRIER_TIMEOUT;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
