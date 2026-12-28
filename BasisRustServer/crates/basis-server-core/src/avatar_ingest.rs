//! Synchronous full and delta ingestion shared by best-effort and reliable traffic.
use super::*;

fn capture_uplink_delta_baseline(state: &ServerState, peer: PeerId, payload: &[u8]) {
    let required = 1 + BitQuality::High.payload_len();
    if payload.len() < required {
        return;
    }
    if let Some(runtime) = state.peer_runtime(peer) {
        runtime
            .uplink
            .lock()
            .capture(payload[0], &payload[1..required]);
    }
}

/// Both ingress paths have already admitted this upload. The realtime worker
/// accounts for its outcome separately from async control and reliable traffic.
pub(super) fn ingest_avatar(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    channel: u8,
    payload: &[u8],
) -> bool {
    let result = if channel == channels::DELTA_AVATAR {
        ingest_avatar_delta(state, peer, session, payload)
    } else {
        ingest_avatar_frame(state, peer, channel, payload)
    };
    result.unwrap_or_else(|err| {
        state.statistics.record_protocol_errors(1);
        warn!("invalid avatar update from peer {peer} on channel {channel}: {err}");
        false
    })
}

fn ingest_avatar_frame(
    state: &ServerState,
    peer: PeerId,
    channel: u8,
    payload: &[u8],
) -> Result<bool> {
    if payload.is_empty() {
        return Ok(false);
    }
    let quality = BitQuality::from_index(channels::quality_from_channel(channel))
        .context("invalid avatar quality channel")?;
    let (channel, payload) = if channels::channel_has_additional_data(channel)
        && state.config.read().additional_avatar_data_lock
    {
        let end = (1 + quality.payload_len()).min(payload.len());
        (channel - 1, &payload[..end])
    } else {
        (channel, payload)
    };
    state
        .avatar_sync
        .upsert_from_channel_payload(peer, channel, payload)?;
    if quality == BitQuality::High {
        capture_uplink_delta_baseline(state, peer, payload);
    }
    Ok(true)
}

thread_local! {
    static UPLINK_DELTA_FRAME_SCRATCH: std::cell::RefCell<Vec<u8>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn with_uplink_delta_scratch<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    UPLINK_DELTA_FRAME_SCRATCH.with(|cell| {
        if let Ok(mut buf) = cell.try_borrow_mut() {
            let result = f(&mut buf);
            if buf.capacity() > 16 * 1024 {
                *buf = Vec::new();
            }
            result
        } else {
            let mut buf = Vec::new();
            f(&mut buf)
        }
    })
}

fn ingest_avatar_delta(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    payload: &[u8],
) -> Result<bool> {
    if payload.is_empty() {
        return Ok(false);
    }
    let header = payload[0];
    if header & channels::DELTA_HEADER_CONTROL_BIT != 0 {
        if header == channels::DELTA_CONTROL_KEYFRAME_REQUEST && payload.len() >= 3 {
            let sender_id = u16::from_le_bytes([payload[1], payload[2]]);
            state.avatar_sync.request_keyframe(sender_id, peer);
        }
        return Ok(false);
    }
    if header & channels::DELTA_HEADER_QUALITY_MASK != BitQuality::High as u8 {
        return Ok(false);
    }
    if payload.len() < 3 {
        anyhow::bail!("uplink avatar delta missing sequence header");
    }

    let sequence = payload[1];
    let base_sequence = payload[2];
    let payload_len = BitQuality::High.payload_len();

    let Some(runtime) = state.peer_runtime(peer) else {
        return Ok(false);
    };
    let applied = with_uplink_delta_scratch(|full_frame| -> Result<bool> {
        let entry = runtime.uplink.lock();
        if entry.baseline.len() != payload_len || entry.baseline_sequence != base_sequence {
            return Ok(false);
        }
        full_frame.clear();
        full_frame.resize(1 + payload_len, 0);
        full_frame[0] = sequence;
        let delta_body_len = apply_delta_into(
            &entry.baseline,
            &payload[3..],
            BitQuality::High,
            &mut full_frame[1..1 + payload_len],
        )?;
        drop(entry);

        // Honor lock changes made while looking up the baseline or decoding the pose.
        let channel = if header & channels::DELTA_HEADER_ADDITIONAL_DATA != 0
            && !state.config.read().additional_avatar_data_lock
        {
            let additional_start = 3 + delta_body_len;
            anyhow::ensure!(
                additional_start <= payload.len(),
                "uplink avatar delta body exceeds payload"
            );
            full_frame.extend_from_slice(&payload[additional_start..]);
            channels::PLAYER_AVATAR_HIGH_ADDITIONAL
        } else {
            channels::PLAYER_AVATAR_HIGH
        };
        state
            .avatar_sync
            .upsert_from_channel_payload(peer, channel, full_frame)?;
        Ok(true)
    })?;

    if applied {
        return Ok(true);
    }

    let should_nack =
        runtime
            .uplink
            .lock()
            .request_if_missing(payload_len, base_sequence, Instant::now());
    if should_nack {
        if let Some(session) = session {
            // Queue directly on the captured connection after releasing the baseline guard.
            // A closing session or a full reliable queue can refuse a valid
            // request. The next missing baseline can retry after the cooldown.
            if !state.transport.queue_reliable_ordered_session(
                session,
                channels::DELTA_AVATAR,
                &[channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST],
            ) && state.transport.is_current_session(session)
            {
                tracing::debug!(peer, "uplink keyframe request was not queued");
            }
        }
    }
    Ok(false)
}
