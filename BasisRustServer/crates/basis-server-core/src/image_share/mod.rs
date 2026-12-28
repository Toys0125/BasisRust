//! Image scene admission, cache lifetime and per-session replay delivery.
mod cache;
mod governor;
mod handover;
pub(super) use handover::on_departure;
mod wire;

use super::{
    channels, peer_has_permission, BasisSerialize, Instant, NetReader, NetWriter, PeerId,
    PeerSession, RemoteSceneDataMessage, SceneDataMessage, ServerSceneDataMessage, ServerState,
};
use std::time::Duration;
use tracing::warn;
use wire::Opcode;

pub(super) use cache::ImageCache;
pub(super) use governor::ImageBandwidthGovernor;

pub(super) const IMAGE_MANAGER_IDENTIFIER: &str = "BasisImagePickupManager";

// Match a fully valid Scene envelope before granting the image exemption. Image
// uploads use the separate image fanout governor and cached replay allowance.
pub(super) fn is_image_scene_upload(state: &ServerState, payload: &[u8]) -> bool {
    let Some(image_index) = state.net_ids.find(IMAGE_MANAGER_IDENTIFIER) else {
        return false;
    };
    let mut reader = NetReader::new(payload);
    if reader.get_u16().ok() != Some(image_index) {
        return false;
    }
    let Ok(count) = reader.get_u16() else {
        return false;
    };
    for _ in 0..count {
        if reader.get_u16().is_err() {
            return false;
        }
    }
    wire::is_valid_image_upload(reader.remaining_slice())
}

/// Read the publisher preference before deduplicating explicit targets.
pub(super) fn consume_preference(
    state: &ServerState,
    peer: PeerId,
    scene: &SceneDataMessage,
) -> bool {
    if Opcode::read(&scene.payload) != Some(Opcode::Persistence) {
        return false;
    }
    state
        .image_cache
        .lock()
        .set_persistence(peer, &scene.recipients, &scene.payload);
    true
}

/// Requests may retrieve still frames while animations are locked. The two
/// animation data operations must be rejected before charging any egress.
pub(super) fn admit_relay(
    state: &ServerState,
    peer: PeerId,
    scene: &SceneDataMessage,
    egress_bytes: u64,
) -> bool {
    let config = state.config.read();
    let opcode = Opcode::read(&scene.payload);
    let locked = opcode.is_some_and(Opcode::needs_animation_permission) && config.gifs_locked;
    let animation_allowed = |candidate| {
        !locked
            || peer_has_permission(
                state,
                candidate,
                basis_server_permissions::nodes::MODERATION_GLOBAL_LOCK,
            )
    };
    let allow_animation = animation_allowed(peer);
    if !allow_animation && opcode.is_some_and(Opcode::is_animation) {
        return false;
    }

    let allowed =
        state
            .image_governor
            .try_consume_egress(peer, egress_bytes, &config, Instant::now());
    // A rejected spawn or chunk must never populate the cache or mark a peer
    // as delivered. Requests and despawns still update it while throttled.
    if (config.image_cache_enabled
        && (allowed || opcode.is_some_and(Opcode::updates_cache_when_throttled)))
        || (allowed && opcode == Some(Opcode::Spawn))
    {
        let effects = state.image_cache.lock().observe(
            peer,
            &scene.payload,
            &scene.recipients,
            cache::CachePeers {
                connected: &|| {
                    state
                        .authenticated_peers
                        .iter()
                        .map(|entry| *entry.key())
                        .collect()
                },
                animation_allowed: &|candidate| {
                    state.authenticated_peers.contains_key(&candidate)
                        && animation_allowed(candidate)
                },
            },
            allow_animation,
            &config,
        );
        drop(config);
        deliver(state, effects.sends);
    }
    allowed
}

pub(super) fn offer_peer(state: &ServerState, peer: PeerId) {
    let offers = {
        let config = state.config.read();
        state.image_cache.lock().offer_peer(peer, &config)
    };
    deliver(state, offers);
}

pub(super) fn resume_animations(state: &ServerState) {
    let allowed = state
        .authenticated_peers
        .iter()
        .map(|peer| *peer.key())
        .collect::<Vec<_>>();
    let sends = {
        let config = state.config.read();
        state
            .image_cache
            .lock()
            .resume_animations(&allowed, &config)
    };
    deliver(state, sends);
}

#[derive(PartialEq, Eq)]
enum ImageSend {
    Queued,
    Full,
    Discarded,
}

fn send_image_payload(
    state: &ServerState,
    session: &PeerSession,
    pending: &governor::PendingPayload,
) -> ImageSend {
    let Some(message_index) = state.net_ids.find(IMAGE_MANAGER_IDENTIFIER) else {
        return ImageSend::Discarded;
    };
    // An owner may leave while another peer's replay is queued. Clients already
    // removed that owner's cards; do not recreate them after the disconnect.
    if !state.authenticated_peers.contains_key(&pending.owner) {
        return ImageSend::Discarded;
    }
    // Removal cancels the original image's payload handles before relaying its
    // despawn or recycling its owner ID. Hold the read guard through transport
    // admission so a previously drained pump batch cannot resurrect that image.
    let guard = pending.payload.read();
    let Some(payload) = guard.as_ref() else {
        return ImageSend::Discarded;
    };
    let message = ServerSceneDataMessage {
        player_id: pending.owner,
        scene_data_message: RemoteSceneDataMessage {
            message_index,
            payload: payload.to_vec(),
        },
    };
    let mut writer = NetWriter::new();
    if let Err(err) = message.serialize(&mut writer) {
        warn!("failed to serialize image cache replay: {err}");
        return ImageSend::Discarded;
    }
    if state.transport.queue_reliable_ordered_session(
        session,
        channels::DIRECT_SCENE_SERVER,
        writer.as_slice(),
    ) {
        state.statistics.record_outbound_packets(1);
        ImageSend::Queued
    } else if state.transport.is_current_session(session) {
        ImageSend::Full
    } else {
        ImageSend::Discarded
    }
}

fn send_image_payloads(
    state: &ServerState,
    session: &PeerSession,
    payloads: Vec<governor::PendingPayload>,
) {
    let mut pending = payloads.into_iter();
    let mut rejected = Vec::new();
    while let Some(payload) = pending.next() {
        if send_image_payload(state, session, &payload) == ImageSend::Full {
            rejected.push(payload);
            rejected.extend(pending);
            break;
        }
    }
    state
        .image_governor
        .finish_replay_batch(session.peer_id(), session, rejected);
}

fn deliver(state: &ServerState, sends: Vec<cache::CacheSend>) {
    // Cache observations commonly produce a run of spawn/chunk payloads for the
    // same recipient. Enqueue them together so the governor takes one lock and
    // reads config once per recipient instead of once per payload.
    let mut sends = sends.into_iter().peekable();
    while let Some(first) = sends.next() {
        let recipient = first.recipient;
        let paced = first.paced;
        let session = state
            .authenticated_peers
            .get(&recipient)
            .and_then(|peer| peer.session.clone());
        let mut payloads = vec![governor::PendingPayload {
            owner: first.owner,
            payload: first.payload,
        }];
        while let Some(next) =
            sends.next_if(|send| send.recipient == recipient && send.paced == paced)
        {
            payloads.push(governor::PendingPayload {
                owner: next.owner,
                payload: next.payload,
            });
        }
        let Some(session) = session else {
            continue;
        };
        let Some(_lease) = session.try_read_lease() else {
            continue;
        };
        if !state.transport.is_current_session(&session) {
            continue;
        }
        let config = state.config.read();
        let now = Instant::now();
        let ready = if paced {
            state
                .image_governor
                .enqueue_replay(recipient, session.clone(), payloads, &config, now)
        } else {
            state
                .image_governor
                .enqueue_inline(recipient, session.clone(), payloads, &config, now)
        };
        drop(config);
        drop(_lease);
        if !ready.is_empty() {
            send_image_payloads(state, &session, ready);
        }
    }
}

pub(super) fn spawn_image_replay_loop(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(25));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = state.shutdown_signal();
        while shutdown.wait_for_timer(interval.tick()).await {
            let batches = state
                .image_governor
                .pump(&state.config.read(), Instant::now());
            for (session, payloads) in batches {
                send_image_payloads(&state, &session, payloads);
            }
        }
    })
}
