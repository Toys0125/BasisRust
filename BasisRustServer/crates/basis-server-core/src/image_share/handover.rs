//! Transfer complete image cards to the longest-connected remaining player.
use super::*;
use crate::{departures, request_disconnect, session_lifecycle::remaining_image_recipients};
use basis_transport::PeerSessionReadLease;
use bytes::Bytes;
use std::sync::atomic::Ordering;

pub(crate) async fn on_departure(state: &ServerState, leaver: PeerId, deadline: Instant) {
    // Hold the recipients' incarnations through publication. Concurrent departures
    // cannot hand the same cards on again before this notice is queued.
    let recipients =
        if !state.shutdown.load(Ordering::Relaxed) && state.image_cache.lock().has_shared(leaver) {
            remaining_image_recipients(state, leaver)
        } else {
            Vec::new()
        };
    let keep = state.config.read().keep_shared_media_on_leave;
    let pending = state.image_cache.lock().remove_player(leaver, keep);
    let mut successor = None;
    if let Some(ids) = &pending {
        // Only the candidate may see its proposed ID. Give the oldest session
        // the usual grace period, then try the others against the same deadline.
        for lease in &recipients {
            let session = lease.session();
            let id = session.peer_id();
            if id == u16::MAX || !state.transport.is_current_session(session) {
                continue;
            }
            announce(state, vec![session], leaver, Some(id), deadline).await;
            if state.shutdown.load(Ordering::Relaxed) {
                break;
            }
            if state.transport.is_current_session(session) {
                successor = Some(id);
                break;
            }
        }
        state
            .image_cache
            .lock()
            .finish_handover(leaver, successor, ids);
    }

    if recipients.is_empty() {
        return;
    }
    let others = recipients
        .iter()
        .map(PeerSessionReadLease::session)
        .filter(|session| Some(session.peer_id()) != successor)
        .collect();
    announce(state, others, leaver, successor, deadline).await;
    let (Some(successor), Some(handed)) = (successor, pending) else {
        return;
    };
    if handed.is_empty() || !state.config.read().image_cache_enabled {
        return;
    }
    // A join during selection could not get these cards from its initial
    // history. Refresh the roster and build offers one recipient at a time.
    for lease in remaining_image_recipients(state, leaver) {
        let session = lease.session();
        if !state.transport.is_current_session(session) {
            continue;
        }
        let sends = state
            .image_cache
            .lock()
            .handover_sends(session.peer_id(), successor, &handed);
        deliver(state, sends);
    }
}

async fn announce(
    state: &ServerState,
    mut pending: Vec<&PeerSession>,
    leaver: PeerId,
    successor: Option<PeerId>,
    mut deadline: Instant,
) {
    let mut notice = NetWriter::new();
    notice.put_u8(Opcode::Handover as u8);
    notice.put_u16(leaver);
    notice.put_u16(successor.unwrap_or(u16::MAX));
    let payload = cache::ReplayPayload::new(Bytes::from(notice.into_vec()));

    // Queue the small ownership notice before the departure fence, independently
    // of download credit. Never leave a reference to a recycled ID in a paced job.
    while !pending.is_empty() && !state.shutdown.load(Ordering::Relaxed) {
        pending.retain(|session| {
            let notice = governor::PendingPayload {
                owner: session.peer_id(),
                payload: payload.clone(),
            };
            send_image_payload(state, session, &notice) != ImageSend::Queued
                && state.transport.is_current_session(session)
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
