//! v58/v59 resource predownload tracking and progress messages.
use super::*;
use basis_server_resources::PreloadProgress;
pub(crate) const ID: u16 = 68;
pub(crate) const NAME: &str = "basis.core.resource.predownload";

#[derive(Default)]
pub(crate) struct Ledger {
    sessions: HashMap<String, Session>,
    closed: Vec<(String, u8)>,
}
struct Session {
    resource: LocalLoadResource,
    requester: PeerId,
    started: Instant,
    waiting: HashSet<PeerId>,
    ready: HashSet<PeerId>,
    failed: HashSet<PeerId>,
    dirty: bool,
}
fn supports(state: &ServerState, peer: PeerId) -> bool {
    state
        .message_subscriptions
        .get(&peer)
        .is_some_and(|ids| ids.contains(&ID))
}
pub(crate) fn start(state: &ServerState, peer: PeerId, resource: &LocalLoadResource) -> bool {
    if resource.loaded_net_id.is_empty() {
        return false;
    }
    let mut ledger = state.predownload.lock();
    let duplicates: Vec<_> = ledger
        .sessions
        .iter()
        .filter(|(id, s)| {
            *id == &resource.loaded_net_id
                || (s.resource.mode == resource.mode
                    && s.resource.combined_url == resource.combined_url)
        })
        .map(|(id, _)| id.clone())
        .collect();
    for id in duplicates {
        ledger.sessions.remove(&id);
        ledger.closed.push((id, 2));
    }
    if ledger.sessions.len() >= 16 {
        if let Some(id) = ledger
            .sessions
            .iter()
            .min_by_key(|(_, s)| s.started)
            .map(|(id, _)| id.clone())
        {
            ledger.sessions.remove(&id);
            ledger.closed.push((id, 2));
        }
    }
    ledger.sessions.insert(
        resource.loaded_net_id.clone(),
        Session {
            resource: resource.clone(),
            requester: peer,
            started: Instant::now(),
            waiting: state
                .authenticated_peers
                .iter()
                .filter(|p| supports(state, *p.key()))
                .map(|p| *p.key())
                .collect(),
            ready: HashSet::new(),
            failed: HashSet::new(),
            dirty: true,
        },
    );
    true
}
pub(crate) fn fulfil(state: &ServerState, resource: &LocalLoadResource) {
    let mut ledger = state.predownload.lock();
    let ids: Vec<_> = ledger
        .sessions
        .iter()
        .filter(|(_, s)| {
            s.resource.mode == resource.mode && s.resource.combined_url == resource.combined_url
        })
        .map(|(id, _)| id.clone())
        .collect();
    for id in ids {
        ledger.sessions.remove(&id);
        ledger.closed.push((id, 2));
    }
}
pub(crate) fn remove_peer(state: &ServerState, peer: PeerId) {
    for s in state.predownload.lock().sessions.values_mut() {
        s.dirty |= s.waiting.remove(&peer) | s.ready.remove(&peer) | s.failed.remove(&peer);
    }
}
fn snapshot(id: &str, s: &Session) -> PreloadProgress {
    PreloadProgress {
        id: id.to_owned(),
        requester: s.requester,
        ready: s.ready.len() as u16,
        failed: s.failed.len() as u16,
        total: (s.ready.len() + s.failed.len() + s.waiting.len()) as u16,
        skipped: 0,
        waiting_peers: s.waiting.iter().copied().take(16).collect(),
        failed_peers: s.failed.iter().copied().take(16).collect(),
        skipped_peers: Vec::new(),
    }
}
fn progress_payload(p: &PreloadProgress) -> Result<Vec<u8>> {
    let mut w = NetWriter::new();
    w.put_u16(ID);
    w.put_u8(1);
    w.put_string(&p.id)?;
    for n in [p.requester, p.ready, p.failed, p.total, p.skipped] {
        w.put_u16(n);
    }
    for list in [&p.waiting_peers, &p.failed_peers, &p.skipped_peers] {
        w.put_u8(list.len().min(16) as u8);
        for &peer in list.iter().take(16) {
            w.put_u16(peer);
        }
    }
    Ok(w.as_slice().to_vec())
}
async fn send(state: &ServerState, payload: &[u8], only: Option<PeerId>) {
    let sessions: Vec<_> = state
        .authenticated_peers
        .iter()
        .filter(|p| only.is_none_or(|id| id == *p.key()) && supports(state, *p.key()))
        .filter_map(|p| p.session.clone())
        .collect();
    for session in sessions {
        let _ = state
            .transport
            .send_session(
                &session,
                channels::PLUGIN_RELIABLE,
                DeliveryMethod::ReliableOrdered,
                payload,
            )
            .await;
    }
}
pub(crate) async fn closed(state: &ServerState, id: &str, op: u8) {
    let mut w = NetWriter::new();
    w.put_u16(ID);
    w.put_u8(op);
    if w.put_string(id).is_ok() {
        send(state, w.as_slice(), None).await;
    }
}
pub(crate) async fn subscribed(state: &ServerState, peer: PeerId) {
    if !supports(state, peer) {
        return;
    }
    let mut progress = state.resources.preload_progress(false);
    progress.extend(
        state
            .predownload
            .lock()
            .sessions
            .iter()
            .map(|(id, s)| snapshot(id, s)),
    );
    for p in progress {
        if let Ok(payload) = progress_payload(&p) {
            send(state, &payload, Some(peer)).await;
        }
    }
}
pub(crate) async fn handle(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut r = NetReader::new(payload);
    let op = r.get_u8()?;
    let id = r.get_string()?;
    match op {
        0 => {
            let ready = r.get_bool()?;
            let mut ledger = state.predownload.lock();
            if let Some(s) = ledger.sessions.get_mut(&id) {
                if s.waiting.remove(&peer) | s.ready.remove(&peer) | s.failed.remove(&peer) {
                    if ready {
                        s.ready.insert(peer);
                    } else {
                        s.failed.insert(peer);
                    }
                    s.dirty = true;
                }
            }
        }
        3 => state.resources.preload_status(&id, peer),
        4 => {
            let uuid = state
                .authenticated_peers
                .get(&peer)
                .map(|p| p.metadata.player_uuid.clone())
                .unwrap_or_default();
            if uuid.is_empty() {
                return Ok(());
            }
            let moderator = has_protection_permission(state, peer);
            let is_sync = state
                .resources
                .preload_progress(false)
                .iter()
                .any(|p| p.id == id);
            if is_sync {
                if let Some(resource) = state
                    .resources
                    .unload_resource_if(&id, |r| moderator || r.uuid_of_creator == uuid)
                {
                    let mut w = NetWriter::new();
                    UnloadResource {
                        mode: resource.mode,
                        loaded_net_id: id.clone(),
                    }
                    .serialize(&mut w)?;
                    state
                        .broadcast(
                            channels::UNLOAD_RESOURCE,
                            DeliveryMethod::ReliableOrdered,
                            w.as_slice(),
                            None,
                        )
                        .await;
                    closed(state, &id, 4).await;
                    closed(state, &id, 2).await;
                }
            } else {
                let mut ledger = state.predownload.lock();
                if ledger
                    .sessions
                    .get(&id)
                    .is_some_and(|s| moderator || s.resource.uuid_of_creator == uuid)
                {
                    ledger.sessions.remove(&id);
                    ledger.closed.push((id.clone(), 4));
                    ledger.closed.push((id, 2));
                }
            }
        }
        _ => {}
    }
    Ok(())
}
pub(crate) fn spawn_pump(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        loop {
            interval.tick().await;
            if state.shutdown.load(Ordering::Relaxed) {
                break;
            }
            let mut completed = state
                .resources
                .skip_silent_preloads(|peer| supports(&state, peer));
            completed.extend(state.resources.timed_out_preloads());
            for spawn in completed {
                broadcast_spawn_preloaded(&state, spawn).await;
            }
            let mut progress = state.resources.preload_progress(true);
            let closed_events = {
                let mut ledger = state.predownload.lock();
                let expired: Vec<_> = ledger
                    .sessions
                    .iter()
                    .filter(|(_, s)| s.started.elapsed() >= Duration::from_secs(900))
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in expired {
                    ledger.sessions.remove(&id);
                    ledger.closed.push((id, 2));
                }
                progress.extend(ledger.sessions.iter_mut().filter_map(|(id, s)| {
                    if !s.dirty {
                        return None;
                    }
                    s.dirty = false;
                    Some(snapshot(id, s))
                }));
                std::mem::take(&mut ledger.closed)
            };
            for (id, op) in closed_events {
                closed(&state, &id, op).await;
            }
            for p in progress {
                if let Ok(payload) = progress_payload(&p) {
                    send(&state, &payload, None).await;
                }
            }
        }
    })
}
