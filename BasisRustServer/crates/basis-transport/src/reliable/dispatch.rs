//! Fair active-peer dispatch, retransmission, keepalives and MTU probes.
use crate::mtu::try_send_mtu_probe;
use crate::peer::PeerState;
use crate::reliable::ack::build_ack_packet;
use crate::reliable::ordered::drain_ordered_peer;
use crate::reliable::send::{
    build_queued_reliable_packet, record_pending_reliable_at_generation, OutgoingReliable,
};
use crate::reliable::staging::{retry_peer_datagrams, try_peer_send_turn, MergedDatagramBuilder};
use crate::reliable::{MAX_ORDERED_DRAIN_PER_PEER_PER_PASS, MAX_PENDING_RELIABLE_PER_PEER};
use crate::wire::{build_ping_packet, reliable_window_capacity};
use crate::{PeerId, PeerSession, ServerEvent, TransportError, TransportHandle};
use dashmap::DashMap;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::time;
use tracing::warn;

/// Reliable window refill cadence. This is the throughput ceiling: a peer can move at most
/// `DEFAULT_WINDOW_SIZE` messages per channel per pass, so the aggregate reliable rate is
/// `DEFAULT_WINDOW_SIZE / RELIABLE_DISPATCH_INTERVAL` per peer per channel. The previous
/// 15 ms pass capped every peer at ~8.5k messages/s and, because the loop also had to walk
/// every peer's pending map twice, it could not even sustain that under load.
const RELIABLE_DISPATCH_INTERVAL: Duration = Duration::from_millis(2);

/// Retransmit and keepalive cadence. Nothing here needs millisecond resolution: a lost
/// reliable packet is only declared late after 150 ms anyway, and pings go out every 1500 ms.
const RELIABLE_MAINTENANCE_INTERVAL: Duration = Duration::from_millis(150);

pub(crate) const RELIABLE_RETRANSMIT_AFTER: Duration = Duration::from_millis(150);

/// Fill reliable send windows and flush pending ACKs.
///
/// This is the only reliable path that has to run fast: a peer can move at most
/// `DEFAULT_WINDOW_SIZE` messages per channel per pass, so the pass interval *is* the
/// reliable throughput ceiling. Everything that does not need millisecond resolution
/// (retransmits, keepalive pings) lives in `reliable_maintenance_loop` instead, so this loop
/// no longer has to touch peers that have nothing to send.
pub(crate) async fn reliable_dispatch_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let mut tick = time::interval(RELIABLE_DISPATCH_INTERVAL);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut builder = MergedDatagramBuilder::new();
    // Reuse the snapshot and per-peer scratch allocations across passes. Only retain strong peer
    // references for peers that currently have work; the map scan itself keeps its guards short-lived.
    let mut peers: Vec<(PeerId, Arc<PeerState>)> = Vec::new();
    let mut built_acks: Vec<Vec<u8>> = Vec::new();
    let mut newly_queued: Vec<(u8, OutgoingReliable)> = Vec::new();
    let mut active_last_pass = true;
    while !handle.shutdown.load(Ordering::Relaxed) {
        if active_last_pass
            || handle
                .reliable_dispatch_wake
                .dirty
                .swap(false, Ordering::AcqRel)
        {
            tick.tick().await;
        } else {
            let notified = handle.reliable_dispatch_wake.notify.notified();
            if handle
                .reliable_dispatch_wake
                .dirty
                .swap(false, Ordering::AcqRel)
            {
                tick.reset();
            } else {
                tokio::select! {
                    _ = notified => {
                        handle.reliable_dispatch_wake.dirty.store(false, Ordering::Release);
                        tick.reset();
                    }
                    _ = time::sleep(Duration::from_millis(50)) => {}
                }
            }
        }
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        if handle.extended_statistics_enabled() {
            handle
                .stats
                .reliable_dispatch_passes
                .fetch_add(1, Ordering::Relaxed);
        }

        // Do not retain DashMap references while invoking realtime callbacks or looking the
        // peer up again: a pending removal writer could otherwise deadlock on the same shard.
        snapshot_active_peers(&handle.peers, &mut peers);
        active_last_pass = !peers.is_empty();
        for (peer_id, peer_state) in peers.iter() {
            let peer_id = *peer_id;
            if peer_state
                .receive
                .ordered_reorder_active
                .load(Ordering::Acquire)
            {
                match drain_ordered_peer(
                    &handle,
                    &tx,
                    peer_state,
                    MAX_ORDERED_DRAIN_PER_PEER_PER_PASS,
                ) {
                    Ok(_) => {}
                    Err(TransportError::EventChannelClosed) => {
                        // Preserve this live session and its bounded ordered backlog. Closing
                        // one route must not invalidate read leases and sends for other routes.
                    }
                    Err(TransportError::InvalidFragment(_)) => {
                        let session = PeerSession {
                            peer: peer_id,
                            state: peer_state.clone(),
                        };
                        if let Err(err) = handle.reject_fragment_session(&tx, &session).await {
                            warn!("ordered receive drain rejection failed: {err}");
                        }
                    }
                    Err(err) => warn!("ordered receive drain failed: {err}"),
                }
            }
            if !peer_state.reliable_active.load(Ordering::Acquire) {
                continue;
            }
            let Some(_send_turn) = try_peer_send_turn(peer_state) else {
                continue;
            };
            if handle.extended_statistics_enabled() {
                handle
                    .stats
                    .reliable_peers_visited
                    .fetch_add(1, Ordering::Relaxed);
            }
            let addr = peer_state.addr;
            let connection_number = peer_state.connection_number;
            builder.reset(
                connection_number,
                peer_state.control.confirmed_mtu.load(Ordering::Relaxed),
            );
            if !retry_peer_datagrams(peer_state, &handle, addr) {
                continue;
            }

            // 1. Release ACKs that have new bits. Unchanged windows are skipped entirely, so a
            //    quiet channel costs one bool check instead of a packet rebuild.
            {
                built_acks.clear();
                let mut acks = peer_state.receive.outgoing_acks.lock();
                acks.retain(|channel_id, ack| {
                    if !ack.dirty {
                        return true;
                    }
                    ack.dirty = false;
                    built_acks.push(build_ack_packet(
                        connection_number,
                        *channel_id,
                        ack.window_start,
                        &ack.bits,
                    ));
                    true
                });
                drop(acks);
                for packet in built_acks.drain(..) {
                    builder.push(&packet);
                }
            }

            // 2. Move queued payloads into the free part of each channel's send window. Window
            // occupancy is a deque length, so this is O(channels) rather than a per-pass
            // HashMap built by walking every in-flight packet of the peer.
            newly_queued.clear();
            {
                let pending = peer_state.send.pending_reliable.lock();
                let mut outgoing = peer_state.send.outgoing_reliable.lock();
                // Keep the datagram batch in one-to-one correspondence with tracked in-flight
                // packets. Without an aggregate budget, 128 slots from every channel could be
                // moved here before record_pending_reliable evicts past its per-peer cap.
                let mut remaining = MAX_PENDING_RELIABLE_PER_PEER
                    .saturating_sub(peer_state.send.pending_total.load(Ordering::Relaxed));
                for (channel_id, queue) in outgoing.iter_mut() {
                    if remaining == 0 {
                        break;
                    }
                    let next_sequence = peer_state
                        .send
                        .next_reliable_sequence
                        .lock()
                        .get(channel_id)
                        .copied()
                        .unwrap_or(0);
                    let empty = VecDeque::new();
                    let in_flight = pending.get(channel_id).unwrap_or(&empty);
                    let capacity = reliable_window_capacity(
                        next_sequence,
                        in_flight.front().map(|item| item.sequence),
                    );
                    if capacity == 0 && !queue.is_empty() && handle.extended_statistics_enabled() {
                        handle
                            .stats
                            .reliable_window_stalls
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    let count = capacity.min(queue.len()).min(remaining);
                    remaining = remaining.saturating_sub(count);
                    newly_queued.extend(queue.drain(..count).map(|payload| (*channel_id, payload)));
                }
            }

            if !newly_queued.is_empty() {
                let released_bytes = newly_queued
                    .iter()
                    .map(|(_, payload)| payload.payload.len())
                    .sum::<usize>();
                peer_state
                    .send
                    .queued_reliable_bytes
                    .fetch_sub(released_bytes, Ordering::Relaxed);
                peer_state
                    .send
                    .queued_reliable_packets
                    .fetch_sub(newly_queued.len(), Ordering::Relaxed);
                for (channel_id, payload) in newly_queued.drain(..) {
                    let built = build_queued_reliable_packet(peer_state, channel_id, payload);
                    let completion_generation = built.completion_generation;
                    record_pending_reliable_at_generation(
                        peer_state,
                        channel_id,
                        built.sequence,
                        built.bytes,
                        completion_generation,
                        Some(&handle.stats),
                        |bytes| builder.push_with_generation(bytes, completion_generation),
                    );
                }
            }

            // 3. Nothing queued and nothing in flight: stop being visited.
            if peer_state
                .send
                .outgoing_reliable
                .lock()
                .values()
                .all(|queue| queue.is_empty())
                && peer_state.send.pending_total.load(Ordering::Relaxed) == 0
            {
                peer_state.refresh_reliable_active();
            }

            // A single UDP send must not park the global dispatcher. Preserve unsent datagrams
            // on this peer and let later peers progress; the next pass retries this peer first.
            builder.flush_for_peer(peer_state, &handle, addr);
        }
    }
}

/// Copy only peers with dispatchable work. DashMap guards are dropped before this returns,
/// so callers can safely invoke callbacks and perform further peer-map lookups.
pub(crate) fn snapshot_active_peers(
    peers: &DashMap<PeerId, Arc<PeerState>>,
    snapshot: &mut Vec<(PeerId, Arc<PeerState>)>,
) {
    snapshot.clear();
    for peer in peers.iter() {
        let state = peer.value();
        if state.receive.ordered_reorder_active.load(Ordering::Acquire)
            || state.reliable_active.load(Ordering::Acquire)
        {
            snapshot.push((*peer.key(), Arc::clone(state)));
        }
    }
}

/// Retransmit overdue reliable packets and emit keepalive pings. Both are coarse-grained by
/// nature (150 ms and 1500 ms), so keeping them out of the dispatch loop is what allows that
/// loop to run at 2 ms without also re-walking every in-flight packet 500 times a second.
pub(crate) async fn reliable_maintenance_loop(handle: TransportHandle) {
    let mut retransmit_tick = time::interval(RELIABLE_MAINTENANCE_INTERVAL);
    retransmit_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut ping_tick = time::interval_at(
        time::Instant::now() + handle.ping_interval,
        handle.ping_interval,
    );
    ping_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut builder = MergedDatagramBuilder::new();
    let mut retransmits: Vec<(Vec<u8>, u64)> = Vec::new();
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        let ping_due = tokio::select! {
            _ = &mut stopping => break,
            _ = ping_tick.tick() => true,
            _ = retransmit_tick.tick() => false,
        };
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        if ping_due {
            send_keepalive_pings(&handle, &mut builder);
            continue;
        }
        let now = Instant::now();

        for peer in handle.peers.iter() {
            let addr = peer.addr;
            let connection_number = peer.connection_number;
            // Hold the state lock through the nonblocking send so a response cannot replace the
            // pending token between preparation and send bookkeeping.
            if handle.discover_mtu {
                let _ = try_send_mtu_probe(
                    &mut peer.control.mtu_probe.lock(),
                    now,
                    connection_number,
                    |probe| handle.try_send_raw_to(probe, addr),
                );
            }
            builder.reset(
                connection_number,
                peer.control.confirmed_mtu.load(Ordering::Relaxed),
            );
            let Some(_send_turn) = try_peer_send_turn(&peer) else {
                continue;
            };
            if !retry_peer_datagrams(&peer, &handle, addr) {
                continue;
            }

            if peer.reliable_active.load(Ordering::Acquire) {
                retransmits.clear();
                let mut pending = peer.send.pending_reliable.lock();
                for queue in pending.values_mut() {
                    for item in queue.iter_mut() {
                        if now.duration_since(item.last_sent) >= RELIABLE_RETRANSMIT_AFTER {
                            item.last_sent = now;
                            retransmits.push((item.bytes.clone(), item.completion_generation));
                        }
                    }
                }
                drop(pending);
                if !retransmits.is_empty() {
                    if handle.extended_statistics_enabled() {
                        handle
                            .stats
                            .reliable_retransmits
                            .fetch_add(retransmits.len() as u64, Ordering::Relaxed);
                    }
                    for (bytes, generation) in retransmits.drain(..) {
                        builder.push_with_generation(&bytes, generation);
                    }
                }
            }

            builder.flush_for_peer(&peer, &handle, addr);
        }
    }
}

pub(crate) fn send_keepalive_pings(handle: &TransportHandle, builder: &mut MergedDatagramBuilder) {
    for peer in handle.peers.iter() {
        let addr = peer.addr;
        let Some(_send_turn) = try_peer_send_turn(&peer) else {
            continue;
        };
        if !retry_peer_datagrams(&peer, handle, addr) {
            continue;
        }
        let sequence = peer
            .control
            .next_ping_sequence
            .fetch_add(1, Ordering::Relaxed);
        let packet = build_ping_packet(peer.connection_number, sequence);
        builder.reset(
            peer.connection_number,
            peer.control.confirmed_mtu.load(Ordering::Relaxed),
        );
        builder.push(&packet);
        builder.flush_for_peer(&peer, handle, addr);
    }
}
