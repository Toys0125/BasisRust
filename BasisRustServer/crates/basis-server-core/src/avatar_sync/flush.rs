//! MTU filtering, transport dispatch and recovery after partial sends.

use super::{AvatarSyncSystem, OutboundAvatarBatch, OutboundAvatarSend, ReceiverGroup};
use anyhow::Result;
use basis_transport::{TransportHandle, UnreliablePacket};
use rayon::prelude::*;
use std::sync::Arc;

const RECEIVER_FLUSH_MIN_BATCH: usize = 8;

pub(super) fn filter_fixed_mtu_oversized_sends(
    system: &AvatarSyncSystem,
    batch: &mut OutboundAvatarBatch<'_>,
    max_payload: usize,
) {
    let mut dropped = Vec::new();
    batch.sends.retain(|send| {
        if send.payload().len() <= max_payload {
            return true;
        }
        // Encoded bundles already fit the packetization budget. Direct frames
        // identify the individual sender whose baseline needs to be retried.
        let (OutboundAvatarSend::Borrowed { sender_id, .. }
        | OutboundAvatarSend::Owned { sender_id, .. }) = send;
        debug_assert!(sender_id.is_some());
        if let Some(id) = sender_id {
            dropped.push(*id);
        }
        false
    });
    if dropped.is_empty() {
        return;
    }
    dropped.sort_unstable();
    dropped.dedup();
    for sender_id in &dropped {
        system.request_keyframe(*sender_id, batch.receiver);
    }
    batch.logical_sends = batch.logical_sends.saturating_sub(dropped.len());
    batch
        .diagnostic_items
        .retain(|(id, _, _)| dropped.binary_search(id).is_err());
}

pub(super) fn flush_receiver_groups_parallel<'a>(
    transport: TransportHandle,
    receiver_groups: Vec<ReceiverGroup<'a>>,
    system: &AvatarSyncSystem,
    flush_lanes: usize,
    #[cfg(target_os = "linux")] sendmmsg: bool,
) -> Result<()> {
    let diagnostics = system.diagnostics.as_ref();
    let invalidate = |session: &basis_transport::PeerSession| {
        let Some(row) = system
            .tracking
            .get(&session.peer_id())
            .map(|row| Arc::clone(row.value()))
        else {
            return;
        };
        if transport.is_current_session(session) {
            row.lock().senders.invalidate_delta_baselines();
        }
    };
    #[cfg(target_os = "linux")]
    if sendmmsg && receiver_groups.len() > 1 {
        let width = if flush_lanes == 0 {
            16
        } else {
            receiver_groups.len().div_ceil(flush_lanes)
        };
        let send_chunk = |chunk: &[ReceiverGroup<'a>]| {
            let mut observer = diagnostics.and_then(|d| {
                let id = d.observer_id()?;
                chunk.iter().find(|(_, batch)| batch.receiver == id)
            });
            if let (Some(d), Some((_, batch))) = (diagnostics, observer) {
                d.record_batch(batch.receiver, &batch.diagnostic_items, false);
            }
            let (batched, result) = transport.try_send_unreliable_groups_with_failures(
                chunk
                    .iter()
                    .map(|(session, batch)| (session, batch.sends.as_slice())),
                |failed| {
                    if observer.is_some_and(|(session, _)| session.same_connection(failed)) {
                        observer = None;
                    }
                    invalidate(failed);
                },
            );
            if let Some(diagnostics) = diagnostics {
                system.counters.record_sendmmsg_datagrams(batched);
                if let Some((session, batch)) = observer {
                    if transport.is_current_session(session) {
                        diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, true);
                    }
                }
            }
            result.map_err(anyhow::Error::from)
        };
        if flush_lanes == 1 {
            return send_chunk(&receiver_groups);
        }
        return receiver_groups
            .par_chunks(width)
            .map(send_chunk)
            .reduce(|| Ok(()), Result::and);
    }
    let flush_batch = |(session, batch): &ReceiverGroup<'a>| -> Result<()> {
        if let Some(diagnostics) = diagnostics {
            diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, false);
        }
        transport
            .try_send_session_many_unreliable_packets(session, &batch.sends)
            .inspect_err(|_| invalidate(session))?;
        if let Some(diagnostics) = diagnostics {
            diagnostics.record_batch(batch.receiver, &batch.diagnostic_items, true);
        }
        Ok(())
    };
    try_for_each_receiver_flush(&receiver_groups, flush_lanes, flush_batch)
}

fn try_for_each_receiver_flush<T: Sync>(
    receivers: &[T],
    flush_lanes: usize,
    flush_batch: impl Fn(&T) -> Result<()> + Sync + Send,
) -> Result<()> {
    // Tracking has already advanced for every receiver. Attempt all sends even
    // on error, then propagate the first failure in receiver order.
    let flush_chunk = |chunk: &[T]| {
        chunk
            .iter()
            .map(&flush_batch)
            .reduce(Result::and)
            .unwrap_or(Ok(()))
    };
    if flush_lanes == 1 {
        return flush_chunk(receivers);
    }
    if flush_lanes > 0 {
        // Partition into at most N jobs, rather than changing the global build
        // pool or creating more threads. Each job emits its receivers serially.
        // Windows loopback profiles show contention inside the send path.
        let chunk_len = receivers.len().div_ceil(flush_lanes).max(1);
        return receivers
            .par_chunks(chunk_len)
            .map(flush_chunk)
            .reduce(|| Ok(()), Result::and);
    }
    receivers
        .par_iter()
        .with_min_len(RECEIVER_FLUSH_MIN_BATCH)
        .map(flush_batch)
        .reduce(|| Ok(()), Result::and)
}

#[cfg(test)]
mod tests;
