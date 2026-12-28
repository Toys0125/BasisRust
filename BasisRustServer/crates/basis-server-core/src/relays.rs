//! Forward authenticated avatar, scene, event, and voice traffic.
use super::*;

#[cfg(test)]
mod tests;

// An empty recipient list requests broadcast. Explicit targets, including the
// sender, are each charged and served once in first-seen order.
fn unique_targets(recipients: &mut Vec<PeerId>) {
    if recipients.len() > 1 {
        let mut seen = HashSet::with_capacity(recipients.len());
        recipients.retain(|id| seen.insert(*id));
    }
}

pub(super) async fn relay_avatar_generic(
    state: &ServerState,
    peer: PeerId,
    delivery: DeliveryMethod,
    broadcast_channel: u8,
    payload: &[u8],
) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let mut avatar = AvatarDataMessage::deserialize(&mut reader)?;
    unique_targets(&mut avatar.recipients);
    let message = ServerAvatarDataMessage {
        player_id: peer,
        avatar_data_message: RemoteAvatarDataMessage {
            player_id: avatar.player_id,
            avatar_link_index: avatar.avatar_link_index,
            message_index: avatar.message_index,
            payload: avatar.payload,
        },
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    send_to_recipients_or_broadcast(
        state,
        peer,
        delivery,
        broadcast_channel,
        writer.as_slice(),
        &avatar.recipients,
    )
    .await
}

pub(super) async fn relay_scene_generic(
    state: &ServerState,
    peer: PeerId,
    delivery: DeliveryMethod,
    broadcast_channel: u8,
    payload: &[u8],
) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let mut scene = SceneDataMessage::deserialize(&mut reader)?;
    let is_image =
        state.net_ids.find(image_share::IMAGE_MANAGER_IDENTIFIER) == Some(scene.message_index);
    if is_image && image_share::consume_preference(state, peer, &scene) {
        return Ok(());
    }
    unique_targets(&mut scene.recipients);
    let fan_out = if scene.recipients.is_empty() {
        state.authenticated_peers.len().saturating_sub(1)
    } else {
        scene.recipients.len()
    };
    let egress_bytes = scene.payload.len().saturating_mul(fan_out.max(1)) as u64;
    let allowed = if is_image {
        image_share::admit_relay(state, peer, &scene, egress_bytes)
    } else {
        state.scene_egress_allowed(peer, egress_bytes)
    };
    if !allowed {
        return Ok(());
    }
    let message = ServerSceneDataMessage {
        player_id: peer,
        scene_data_message: RemoteSceneDataMessage {
            message_index: scene.message_index,
            payload: scene.payload,
        },
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    if let Some(relay) = &state.scene_relay {
        if scene_relay::eligible(broadcast_channel, delivery, &scene.recipients) {
            // The relay keeps a copy-on-write roster refreshed at authentication
            // and disconnect, so each message avoids a full DashMap walk.
            return relay
                .enqueue_broadcast(Bytes::from(writer.into_vec()), peer)
                .await;
        }
    }
    send_to_recipients_or_broadcast(
        state,
        peer,
        delivery,
        broadcast_channel,
        writer.as_slice(),
        &scene.recipients,
    )
    .await
}

async fn send_to_recipients_or_broadcast(
    state: &ServerState,
    peer: PeerId,
    delivery: DeliveryMethod,
    channel: u8,
    payload: &[u8],
    recipients: &[PeerId],
) -> Result<()> {
    if recipients.is_empty() {
        state
            .broadcast(channel, delivery, payload, Some(peer))
            .await;
        return Ok(());
    }
    for recipient in recipients {
        if !state.authenticated_peers.contains_key(recipient)
            || !should_relay(channel, || state.p2p_broker.is_offloaded(peer, *recipient))
        {
            continue;
        }
        let _ = state
            .transport
            .send(*recipient, channel, delivery, payload)
            .await;
    }
    Ok(())
}

pub(super) async fn relay_event(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let Some((&event_type, rest)) = payload.split_first() else {
        return Ok(());
    };
    let mut writer = NetWriter::new();
    writer.put_u8(event_type);
    match event_type {
        channels::EVENT_TYPE_CAMERA_SHUTTER_SOUND => {
            CameraShutterSoundMessage { player_id: peer }.serialize(&mut writer)?;
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::Sequenced,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::EVENT_TYPE_CAMERA_COUNTDOWN => {
            let mut reader = NetReader::new(rest);
            let countdown = ClientCameraCountdownMessage::deserialize(&mut reader)?;
            CameraCountdownMessage {
                player_id: peer,
                seconds: countdown.seconds,
            }
            .serialize(&mut writer)?;
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::Sequenced,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::EVENT_TYPE_PLAYER_TEMP_BLOCK => {
            if rest.len() < 3 {
                return Ok(());
            }
            let target = u16::from_le_bytes([rest[0], rest[1]]);
            if !state.authenticated_peers.contains_key(&target) {
                return Ok(());
            }
            writer.put_u16(peer);
            writer.put_bool(rest[2] != 0);
            state
                .transport
                .send(
                    target,
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                )
                .await?;
        }
        channels::EVENT_TYPE_AVATAR_RATE_CHANGE => {
            if rest.len() < 2 {
                return Ok(());
            }
            writer.put_u16(peer);
            writer.put_u16(u16::from_le_bytes([rest[0], rest[1]]));
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::EVENT_TYPE_TALK_MODE_CHANGED | channels::EVENT_TYPE_MUTE_STATE_CHANGED => {
            let Some(&value) = rest.first() else {
                return Ok(());
            };
            writer.put_u16(peer);
            writer.put_u8(value);
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::EVENT_TYPE_PLAYER_CHAT_TYPING => {
            if admin::is_text_muted(state, peer) {
                return Ok(());
            }
            let Some(&typing) = rest.first() else {
                return Ok(());
            };
            if state.config.read().text_chat_locked
                && !peer_has_permission(
                    state,
                    peer,
                    basis_server_permissions::nodes::CHAT_LOCK_BYPASS,
                )
            {
                return Ok(());
            }
            writer.put_u16(peer);
            writer.put_bool(typing != 0);
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::Sequenced,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::EVENT_TYPE_ERROR_REPORT => {
            handle_error_report_event(state, peer, rest).await?;
        }
        channels::EVENT_TYPE_VOICE_RECORD_REQUEST | channels::EVENT_TYPE_VOICE_RECORD_CONSENT => {
            let has_state = event_type == channels::EVENT_TYPE_VOICE_RECORD_CONSENT;
            let needed = if has_state { 4 } else { 3 };
            if rest.len() < needed {
                return Ok(());
            }
            let target = u16::from_le_bytes([rest[0], rest[1]]);
            if !state.authenticated_peers.contains_key(&target) {
                return Ok(());
            }
            writer.put_u16(peer);
            let mut offset = 2usize;
            if has_state {
                writer.put_u8(rest[offset]);
                offset += 1;
            }
            writer.put_u8(rest[offset]);
            state
                .transport
                .send(
                    target,
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                )
                .await?;
        }
        channels::EVENT_TYPE_JIGGLE_GRAB => {
            handle_jiggle_grab_event(state, peer, rest).await?;
        }
        _ => {
            state.statistics.record_protocol_errors(1);
            warn!("unknown event type {event_type} from peer {peer}");
        }
    }
    Ok(())
}

async fn handle_jiggle_grab_event(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let op = reader.get_u8()?;
    if !state.jiggle_token_allowed(peer) {
        return Ok(());
    }
    let mut writer = NetWriter::new();
    writer.put_u8(channels::EVENT_TYPE_JIGGLE_GRAB);
    writer.put_u8(op);
    writer.put_u16(peer);
    match op {
        channels::JIGGLE_GRAB_OP_START => {
            let target_id = reader.get_u16()?;
            let rig_index = reader.get_u8()?;
            let point_index = reader.get_u16()?;
            let hand = reader.get_u8()?;
            let bone_name_hash = reader.get_u32()?;
            let offset_x = reader.get_u16()?;
            let offset_y = reader.get_u16()?;
            let offset_z = reader.get_u16()?;
            writer.put_u16(target_id);
            writer.put_u8(rig_index);
            writer.put_u16(point_index);
            writer.put_u8(hand);
            writer.put_u32(bone_name_hash);
            writer.put_u16(offset_x);
            writer.put_u16(offset_y);
            writer.put_u16(offset_z);

            let Some(target_position) = state.avatar_sync.player_position(target_id) else {
                state
                    .broadcast(
                        channels::EVENTS,
                        DeliveryMethod::ReliableOrdered,
                        writer.as_slice(),
                        Some(peer),
                    )
                    .await;
                return Ok(());
            };
            const RELEVANCE_DISTANCE_SQ: f32 = 64.0 * 64.0;
            for recipient in state.authenticated_peers.iter().map(|entry| *entry.key()) {
                if recipient == peer {
                    continue;
                }
                if recipient != target_id {
                    if let Some(position) = state.avatar_sync.player_position(recipient) {
                        let dx = position[0] - target_position[0];
                        let dy = position[1] - target_position[1];
                        let dz = position[2] - target_position[2];
                        if dx * dx + dy * dy + dz * dz > RELEVANCE_DISTANCE_SQ {
                            continue;
                        }
                    }
                }
                let _ = state
                    .transport
                    .send(
                        recipient,
                        channels::EVENTS,
                        DeliveryMethod::ReliableOrdered,
                        writer.as_slice(),
                    )
                    .await;
            }
        }
        channels::JIGGLE_GRAB_OP_STOP => {
            writer.put_u16(reader.get_u16()?);
            writer.put_u8(reader.get_u8()?);
            writer.put_u16(reader.get_u16()?);
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::JIGGLE_GRAB_OP_DENY => {
            writer.put_u16(reader.get_u16()?);
            state
                .broadcast(
                    channels::EVENTS,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        _ => {}
    }
    Ok(())
}

async fn handle_error_report_event(
    state: &ServerState,
    peer: PeerId,
    payload: &[u8],
) -> Result<()> {
    let config = state.config.read().clone();
    if !config.crash_reporting_enabled || !config.has_file_support {
        return Ok(());
    }
    let mut reader = NetReader::new(payload);
    let severity = reader.get_u8()?;
    let compressed = reader.get_bytes_with_length()?;
    let parts = decompress_permission_extras(compressed, 3);
    if parts.len() < 3 {
        return Ok(());
    }
    let Some(peer_state) = state.authenticated_peers.get(&peer) else {
        return Ok(());
    };
    let uuid = if peer_state.metadata.player_uuid.is_empty() {
        "unknown".to_string()
    } else {
        peer_state.metadata.player_uuid.clone()
    };
    let display_name = peer_state.metadata.player_display_name.clone();
    let platform = peer_state.metadata.player_platform.clone();
    drop(peer_state);

    let system = parts[0].clone();
    let message = truncate_chars(&parts[1], 2000);
    let stack = truncate_chars(&parts[2], 12_000);
    if state.error_report_hashes.len() >= 4096 && !state.error_report_hashes.contains_key(&uuid) {
        state.error_report_hashes.clear();
    }
    let hash = error_report_hash(severity, &system, &message, &stack);
    {
        let mut seen = state.error_report_hashes.entry(uuid.clone()).or_default();
        if seen.len() >= 256 || !seen.insert(hash) {
            return Ok(());
        }
    }

    let base_dir = state.base_dir.clone();
    let file_name = format!("{}.jsonl", sanitize_log_file_name(&uuid));
    let time_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let severity_name = match severity {
        1 => "exception",
        2 => "crash",
        _ => "error",
    };
    let line = serde_json::json!({
        "timeUnixMs": time_unix_ms,
        "uuid": uuid,
        "displayName": display_name,
        "platform": platform,
        "severity": severity_name,
        "system": system,
        "message": message,
        "stack": stack,
    })
    .to_string();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let dir = base_dir.join("CrashReports");
        fs::create_dir_all(&dir)?;
        let path = dir.join(file_name);
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(line.as_bytes())?;
        file.write_all(b"\n")?;
        Ok(())
    })
    .await
    .context("joining crash-report writer")??;
    Ok(())
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    value.chars().take(max_chars).collect()
}

fn error_report_hash(severity: u8, system: &str, message: &str, stack: &str) -> u64 {
    fn mix_byte(mut hash: u64, value: u8) -> u64 {
        hash ^= value as u64;
        hash.wrapping_mul(1_099_511_628_211)
    }
    fn mix_string(mut hash: u64, value: &str) -> u64 {
        hash = mix_byte(hash, 0x1f);
        for unit in value.encode_utf16() {
            hash = mix_byte(hash, unit as u8);
            hash = mix_byte(hash, (unit >> 8) as u8);
        }
        hash
    }
    let first_stack_line = stack.split('\n').next().unwrap_or_default();
    let mut hash = 14_695_981_039_346_656_037u64;
    hash = mix_byte(hash, severity);
    hash = mix_string(hash, system);
    hash = mix_string(hash, message);
    mix_string(hash, first_stack_line)
}

fn sanitize_log_file_name(value: &str) -> String {
    if value.is_empty() {
        return "unknown".to_string();
    }
    value
        .chars()
        .map(|ch| {
            if matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || ch.is_control()
            {
                '_'
            } else {
                ch
            }
        })
        .collect()
}

pub(super) async fn handle_statistics_request(
    state: &ServerState,
    peer: PeerId,
    payload: &[u8],
) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let enabled = reader.get_bool().unwrap_or(false);
    if !enabled {
        return Ok(());
    }
    let text = state.status_text_with_detail(true).into_bytes();
    let message = ServerStatisticMessage { data: text };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    state
        .transport
        .send(
            peer,
            channels::SERVER_STATISTICS,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
        )
        .await?;
    Ok(())
}

pub(super) async fn update_voice_recipients(
    state: &ServerState,
    peer: PeerId,
    payload: &[u8],
    large_count: bool,
    inverted: bool,
) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let message = VoiceReceiversMessage::deserialize(&mut reader, large_count)?;
    if inverted {
        let excluded = message
            .users
            .into_iter()
            .collect::<std::collections::HashSet<_>>();
        let recipients = state
            .authenticated_peers
            .iter()
            .filter_map(|entry| {
                let id = *entry.key();
                (id != peer && !excluded.contains(&id)).then_some(id)
            })
            .collect::<Vec<_>>();
        install_voice_recipients(state, peer, recipients);
    } else {
        install_voice_recipients(state, peer, message.users);
    }
    Ok(())
}

pub(super) fn update_voice_recipients_bitfield(state: &ServerState, peer: PeerId, payload: &[u8]) {
    if payload.len() < 2 {
        return;
    }
    let byte_count = u16::from_le_bytes([payload[0], payload[1]]) as usize;
    if payload.len() < 2 + byte_count {
        return;
    }
    let mut recipients = Vec::new();
    for (byte_index, byte) in payload[2..2 + byte_count].iter().enumerate() {
        if *byte == 0 {
            continue;
        }
        let base_id = byte_index * 8;
        for bit in 0..8 {
            if (byte & (1 << bit)) == 0 {
                continue;
            }
            let id = (base_id + bit) as PeerId;
            if id != peer {
                recipients.push(id);
            }
        }
    }
    install_voice_recipients(state, peer, recipients);
}

pub(super) fn install_voice_recipients(state: &ServerState, peer: PeerId, ids: Vec<PeerId>) {
    let initial_capacity = ids.len().min(state.authenticated_peers.len());
    let mut leases = Vec::with_capacity(initial_capacity);
    let mut sessions = Vec::with_capacity(initial_capacity);
    for id in ids {
        if id == peer {
            continue;
        }
        let session = state
            .authenticated_peers
            .get(&id)
            .and_then(|p| p.session.clone());
        if let Some(session) = session {
            if let Some(lease) = session.try_read_lease() {
                if state.transport.is_current_session(&session) {
                    leases.push(lease);
                    sessions.push(session);
                }
            }
        }
    }
    {
        let mut entry = state.voice_recipient_sessions.entry(peer).or_default();
        let unchanged = entry.len() == sessions.len()
            && entry
                .iter()
                .zip(&sessions)
                .all(|(old, new)| old.same_connection(new));
        if !unchanged {
            sessions.shrink_to_fit();
            *entry = Arc::new(sessions);
        }
        #[cfg(test)]
        if !unchanged || !state.voice_recipients.contains_key(&peer) {
            state
                .voice_recipients
                .insert(peer, entry.iter().map(PeerSession::peer_id).collect());
        }
    }
    // No map guard or recipient read lease crosses an asynchronous send.
    drop(leases);
}

pub(super) async fn relay_voice_message(state: &ServerState, peer: PeerId, payload: &[u8]) {
    let Some(recipients) = state
        .voice_recipient_sessions
        .get(&peer)
        .map(|entry| entry.clone())
    else {
        return;
    };
    let large_id = peer > u8::MAX as u16;
    let channel = if large_id {
        channels::VOICE_LARGE
    } else {
        channels::VOICE
    };
    let mut writer = NetWriter::with_capacity(payload.len() + if large_id { 2 } else { 1 });
    ServerAudioSegmentMessage::serialize_borrowed(&mut writer, peer, payload, large_id);
    for recipient in recipients.iter() {
        if !should_relay(channel, || {
            state.p2p_broker.is_offloaded(peer, recipient.peer_id())
        }) {
            continue;
        }
        let _ = state
            .transport
            .send_session(
                recipient,
                channel,
                DeliveryMethod::Unreliable,
                writer.as_slice(),
            )
            .await;
    }
}

pub(super) async fn relay_shout_voice_message(state: &ServerState, peer: PeerId, payload: &[u8]) {
    let mut writer = NetWriter::with_capacity(payload.len() + 2);
    ServerAudioSegmentMessage::serialize_borrowed(&mut writer, peer, payload, true);
    state
        .broadcast(
            channels::SHOUT_VOICE,
            DeliveryMethod::Unreliable,
            writer.as_slice(),
            Some(peer),
        )
        .await;
}
