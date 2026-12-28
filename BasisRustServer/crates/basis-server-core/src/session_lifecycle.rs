//! Admission, connection-bound identity, join history and disconnect cleanup.
use super::*;

#[cfg(test)]
mod tests;

pub(super) struct PendingIdentity {
    pub(super) session: PeerSession,
    ready: ReadyMessage,
    challenge: Vec<u8>,
    /// Connection-bound protocol-56 DID signature payload, not just the nonce.
    transcript: Vec<u8>,
    expires_at: Instant,
    _timeout_cancel: oneshot::Sender<()>,
    _admission_slot: AdmissionSlot,
}

pub(super) const MAX_PENDING_ADMISSIONS: usize = 4096;

// Reserve half the pending capacity for other source IPs, while retaining the
// established 2000-client same-host load-test batch.
pub(super) const MAX_PENDING_PER_IP: usize = MAX_PENDING_ADMISSIONS / 2;

pub(super) struct AdmissionSlot {
    _permit: OwnedSemaphorePermit,
    ip: IpAddr,
    counts: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl Drop for AdmissionSlot {
    fn drop(&mut self) {
        let mut counts = self.counts.lock();
        if let Some(count) = counts.get_mut(&self.ip) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.ip);
            }
        }
    }
}

pub(super) fn reserve_admission(state: &ServerState, ip: IpAddr) -> Option<AdmissionSlot> {
    let permit = state.admission_slots.clone().try_acquire_owned().ok()?;
    let ip = match ip {
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(ip)),
        ip => ip,
    };
    let mut counts = state.admissions_per_ip.lock();
    let count = counts.entry(ip).or_default();
    if *count >= MAX_PENDING_PER_IP {
        return None;
    }
    *count += 1;
    Some(AdmissionSlot {
        _permit: permit,
        ip,
        counts: state.admissions_per_ip.clone(),
    })
}

fn identity_challenge_ttl(authenticated_population: usize, configured_ms: i32) -> Duration {
    // Keep the legitimate batch allowance, but unverified transports must not extend it.
    // A hard ceiling bounds how long a slot and its timeout task can be held.
    let population_extra_ms = (authenticated_population as u64)
        .saturating_mul(12)
        .min(45_000);
    Duration::from_millis(
        (configured_ms.max(0) as u64)
            .saturating_add(population_extra_ms)
            .min(60_000),
    )
}

fn admission_rejection(state: &ServerState, ready: &ReadyMessage) -> Option<&'static str> {
    let uuid = &ready.player_meta_data_message.player_uuid;
    let config = state.config.read();
    if state.moderation.is_uuid_banned(uuid) {
        return Some("Banned");
    }
    if config.basis_user_restriction_mode == BasisUserRestrictionMode::WhiteList
        && !state.moderation.is_whitelisted(uuid)
    {
        return Some("You are not on the whitelist.");
    }
    if config.basis_user_restriction_mode == BasisUserRestrictionMode::BlackList
        && state.moderation.is_blacklisted(uuid)
    {
        return Some("You are on the blacklist.");
    }
    if config.basis_user_restriction_mode == BasisUserRestrictionMode::RejoinOnly
        && !state.admin_runtime.can_rejoin(uuid)
        && !state
            .permissions
            .has(uuid, basis_server_permissions::nodes::CONFIGURATION_EDITOR)
    {
        return Some("The server is locked — only players already here may rejoin.");
    }
    None
}

pub(super) const JOIN_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug)]
struct JoinBroadcastRecord {
    sequence: u64,
    peer_id: PeerId,
    revision: AtomicU64,
    payload: RwLock<Vec<u8>>,
}

#[derive(Debug)]
struct JoinPeerState {
    sequence: u64,
    peer: ConnectedPeer,
    spawn_record: Arc<JoinBroadcastRecord>,
    initial_history_queued: bool,
    pending: Vec<Arc<JoinBroadcastRecord>>,
}

#[derive(Debug, Default)]
pub(super) struct JoinBroadcastState {
    next_sequence: u64,
    peers: HashMap<PeerId, JoinPeerState>,
}

impl JoinBroadcastState {
    fn register_peer(
        &mut self,
        peer: ConnectedPeer,
        record_payload: Vec<u8>,
    ) -> Vec<ConnectedPeer> {
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        let mut existing = self
            .peers
            .iter()
            .filter(|(_, state)| state.sequence < sequence)
            .map(|(peer_id, state)| (state.sequence, *peer_id, state.peer.clone()))
            .collect::<Vec<_>>();
        existing.sort_by_key(|(peer_sequence, _, _)| *peer_sequence);

        let record = Arc::new(JoinBroadcastRecord {
            sequence,
            peer_id: peer.id,
            revision: AtomicU64::new(0),
            payload: RwLock::new(record_payload),
        });
        for state in self.peers.values_mut() {
            if state.sequence < sequence {
                state.pending.push(record.clone());
            }
        }
        self.peers.insert(
            peer.id,
            JoinPeerState {
                sequence,
                peer,
                spawn_record: record,
                initial_history_queued: false,
                pending: Vec::new(),
            },
        );
        existing.into_iter().map(|(_, _, peer)| peer).collect()
    }

    fn mark_initial_history_queued(&mut self, peer_id: PeerId) {
        if let Some(peer) = self.peers.get_mut(&peer_id) {
            peer.initial_history_queued = true;
        }
    }

    pub(super) fn update_peer_ready(&mut self, peer_id: PeerId, ready: ReadyMessage) -> Result<()> {
        let payload = serialize_server_ready(peer_id, &ready)?;
        if let Some(peer) = self.peers.get_mut(&peer_id) {
            peer.peer.metadata = ready.player_meta_data_message.clone();
            peer.peer.ready = ready.clone();
            *peer.spawn_record.payload.write() = payload;
            peer.spawn_record.revision.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    fn remove_peer(&mut self, peer_id: PeerId) {
        self.peers.remove(&peer_id);
        for peer in self.peers.values_mut() {
            peer.pending.retain(|record| record.peer_id != peer_id);
        }
    }

    fn take_batches(&mut self, peer_id: PeerId) -> Vec<Vec<Arc<JoinBroadcastRecord>>> {
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return Vec::new();
        };
        if !peer.initial_history_queued {
            return Vec::new();
        }
        peer.pending.sort_by_key(|record| record.sequence);
        let mut batches = Vec::new();
        while !peer.pending.is_empty() {
            let mut payload_bytes = 0usize;
            let mut take = 0usize;
            for record in &peer.pending {
                let record_len = record.payload.read().len();
                if take > 0
                    && payload_bytes + record_len > ServerReadyBatchMessage::MAX_PAYLOAD_BYTES
                {
                    break;
                }
                payload_bytes += record_len;
                take += 1;
            }
            batches.push(peer.pending.drain(..take).collect());
        }
        batches
    }

    fn ready_targets(&self) -> Vec<PeerId> {
        self.peers
            .iter()
            .filter_map(|(peer_id, peer)| peer.initial_history_queued.then_some(*peer_id))
            .collect()
    }
}

fn serialize_server_ready(peer_id: PeerId, ready: &ReadyMessage) -> Result<Vec<u8>> {
    let message = ServerReadyMessage {
        local_ready_message: ready.clone(),
        player_id_message: basis_protocol::messages::PlayerIdMessage { player_id: peer_id },
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    Ok(writer.into_vec())
}

fn frame_join_records(records: &[Arc<JoinBroadcastRecord>]) -> Result<Vec<u8>> {
    let count = u16::try_from(records.len())
        .map_err(|_| anyhow::anyhow!("join batch record count exceeds protocol limit"))?;
    let mut payload = Vec::new();
    for record in records {
        let record = record.payload.read();
        payload
            .len()
            .checked_add(record.len())
            .filter(|&len| len <= ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES)
            .ok_or_else(|| anyhow::anyhow!("join batch payload exceeds protocol limit"))?;
        payload.extend_from_slice(&record);
    }
    let mut writer = NetWriter::with_capacity(payload.len() + 32);
    ServerReadyBatchMessage { count, payload }.serialize(&mut writer)?;
    Ok(writer.into_vec())
}

pub(super) async fn flush_join_batches(state: &ServerState) -> Result<()> {
    // This runs inline in the ingress loop. A retirement barrier must not park
    // that loop; leave queued join work untouched until a later flush tick.
    let Ok(_join_delivery) = state.join_delivery.try_lock() else {
        return Ok(());
    };
    let targets = state.join_broadcast.lock().ready_targets();
    let mut framed_by_batch = HashMap::<Vec<(u64, u64)>, Vec<u8>>::new();
    for peer_id in targets {
        if !state.authenticated_peers.contains_key(&peer_id) {
            continue;
        }
        let batches = state.join_broadcast.lock().take_batches(peer_id);
        for records in batches {
            if records.is_empty() {
                continue;
            }
            let key = records
                .iter()
                .map(|record| (record.sequence, record.revision.load(Ordering::Acquire)))
                .collect::<Vec<_>>();
            let framed = match framed_by_batch.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(frame_join_records(&records)?)
                }
            };
            if state
                .transport
                .send(
                    peer_id,
                    channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
                    DeliveryMethod::ReliableOrdered,
                    framed,
                )
                .await
                .is_ok()
            {
                state.statistics.record_outbound_packets(1);
            }
        }
    }
    Ok(())
}

fn structured_reject_payload(kind: u8, aux0: u16, aux1: u16, message: &str) -> Result<Vec<u8>> {
    let mut writer = NetWriter::new();
    basis_protocol::messages::StructuredRejection {
        kind,
        aux0,
        aux1,
        message: message.to_owned(),
    }
    .serialize(&mut writer)?;
    Ok(writer.into_vec())
}

async fn reject_structured(
    state: &ServerState,
    request: &basis_transport::ConnectionRequest,
    kind: u8,
    aux0: u16,
    aux1: u16,
    message: &str,
) -> Result<()> {
    let payload = structured_reject_payload(kind, aux0, aux1, message)?;
    state.transport.reject_payload(request, &payload).await?;
    Ok(())
}

pub(super) async fn handle_connection_request(
    state: &ServerState,
    remote_addr: SocketAddr,
    payload: Bytes,
    request: basis_transport::ConnectionRequest,
) -> Result<()> {
    if !state.transport.is_pending_request(&request) {
        return Ok(());
    }
    let config = state.config.read().clone();
    if state.moderation.is_ip_banned(&remote_addr.ip().to_string()) {
        state.transport.reject(&request, "Banned IP").await?;
        return Ok(());
    }
    if config.peer_limit > 0 && state.player_count() >= config.peer_limit as usize {
        reject_structured(
            state,
            &request,
            channels::REJECT_KIND_SERVER_FULL,
            0,
            0,
            &format!(
                "This server is full ({}/{}). Please try again later.",
                state.player_count(),
                config.peer_limit
            ),
        )
        .await?;
        return Ok(());
    }

    let mut reader = NetReader::new(&payload);
    let client_version = match reader.get_u16() {
        Ok(version) => version,
        Err(_) => {
            state
                .transport
                .reject(&request, "Invalid client data.")
                .await?;
            return Ok(());
        }
    };
    if client_version != SERVER_VERSION {
        let guidance = if client_version < SERVER_VERSION {
            "Update your Basis client to match the server."
        } else {
            "This server is running an older Basis build than your client."
        };
        reject_structured(
            state,
            &request,
            channels::REJECT_KIND_VERSION_MISMATCH,
            SERVER_VERSION,
            client_version,
            &format!(
                "This server needs client protocol v{SERVER_VERSION}; your client is v{client_version}. {guidance}"
            ),
        )
        .await?;
        return Ok(());
    }

    let application = match NetworkApplication::try_read(&mut reader) {
        Some(application) => application,
        None => {
            state
                .transport
                .reject(&request, "Invalid client data.")
                .await?;
            return Ok(());
        }
    };
    if !application.matches(&config.company_name, &config.product_name) {
        state
            .transport
            .reject(
                &request,
                &application.unsupported_reason(&config.company_name, &config.product_name),
            )
            .await?;
        return Ok(());
    }

    let auth = match BytesMessage::deserialize(&mut reader) {
        Ok(auth) => auth,
        Err(_) => {
            state
                .transport
                .reject(&request, "Malformed auth payload")
                .await?;
            return Ok(());
        }
    };
    if config.use_auth && !password_matches(&config.password, &auth.data) {
        reject_structured(
            state,
            &request,
            channels::REJECT_KIND_PASSWORD_REJECTED,
            0,
            0,
            "Authentication failed, Auth rejected",
        )
        .await?;
        return Ok(());
    }

    // In v56 the BytesMessage containing the client's ephemeral X25519 key
    // precedes ReadyMessage. Its complete serialized bytes and ReadyMessage are
    // hashed for the signed connection transcript.
    let payload_hash = connection_payload_hash(reader.remaining_slice());
    let client_public_key = match BytesMessage::deserialize(&mut reader) {
        Ok(key) if key.data.len() == 32 => <[u8; 32]>::try_from(key.data.as_slice()).ok(),
        _ => None,
    };
    let Some(client_public_key) = client_public_key else {
        state
            .transport
            .reject(&request, "Invalid connection key.")
            .await?;
        return Ok(());
    };
    let ready = match ReadyMessage::deserialize(&mut reader) {
        Ok(ready) => ready,
        Err(_) => {
            state
                .transport
                .reject(&request, "Malformed ready payload")
                .await?;
            return Ok(());
        }
    };

    if state.config.read().disallow_headless
        && is_headless_platform(&ready.player_meta_data_message.player_platform)
    {
        state
            .transport
            .reject(&request, "Headless client disallowed by server.")
            .await?;
        return Ok(());
    }

    if config.use_auth_identity {
        if let Err(error) = did_key_verifying_key(&ready.player_meta_data_message.player_uuid) {
            state
                .transport
                .reject(&request, &format!("Unsupported identity: {error}"))
                .await?;
            return Ok(());
        }
    } else if config.basis_user_restriction_mode == BasisUserRestrictionMode::RejoinOnly {
        state
            .transport
            .reject(
                &request,
                "Rejoin-only mode requires authenticated identity.",
            )
            .await?;
        return Ok(());
    } else if let Some(reason) = admission_rejection(state, &ready) {
        state.transport.reject(&request, reason).await?;
        return Ok(());
    }

    let Some(admission_slot) = reserve_admission(state, remote_addr.ip()) else {
        reject_structured(
            state,
            &request,
            channels::REJECT_KIND_SERVER_FULL,
            0,
            0,
            "Server admission capacity reached. Please try again later.",
        )
        .await?;
        return Ok(());
    };
    // Validation can await storage and policy work. A newer ConnectRequest for
    // this address may have superseded this queued event in the meantime.
    if !state.transport.is_pending_request(&request) {
        return Ok(());
    }
    // Prepare the server's ephemeral key before accepting, so low-order client
    // points can be rejected without creating a live transport session.
    let login_key = if config.use_auth_identity {
        let secret = EphemeralSecret::random();
        let server_public_key = PublicKey::from(&secret).to_bytes();
        let shared = secret
            .diffie_hellman(&PublicKey::from(client_public_key))
            .to_bytes();
        let Ok(key) = derive_uplink_key(&shared, &client_public_key, &server_public_key) else {
            state
                .transport
                .reject(&request, "Invalid connection key.")
                .await?;
            return Ok(());
        };
        Some((server_public_key, key))
    } else {
        None
    };

    let session = match if config.use_auth_identity {
        state.transport.accept_session_awaiting_seal(&request).await
    } else {
        state.transport.accept_session(&request).await
    } {
        Ok(session) => session,
        Err(basis_transport::TransportError::PeerIdExhausted) => {
            reject_structured(
                state,
                &request,
                channels::REJECT_KIND_SERVER_FULL,
                0,
                0,
                "Server connection capacity reached. Please try again later.",
            )
            .await?;
            return Ok(());
        }
        Err(basis_transport::TransportError::StaleAdmission) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let peer_id = session.peer_id();
    let Some(_session_lease) = session.try_read_lease() else {
        return Ok(());
    };
    if !state.transport.is_current_session(&session) {
        return Ok(());
    }
    if config.use_auth_identity {
        let (server_public_key, uplink_key) = login_key.expect("key derived for DID login");
        if !state
            .transport
            .activate_sealed_inbound(&session, &uplink_key)
        {
            disconnect_admission(state, &session, "Transport cannot protect the login.").await;
            return Ok(());
        }
        let challenge_ttl = identity_challenge_ttl(
            state.player_count(),
            config.auth_validation_time_out_miliseconds,
        );
        let mut challenge = vec![0; 32];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut challenge);
        let transcript = did_login_transcript(
            &ready.player_meta_data_message.player_uuid,
            &config.server_uuid,
            &challenge,
            &client_public_key,
            &server_public_key,
            &payload_hash,
        )?;
        let expires_at = Instant::now() + challenge_ttl;
        let (timeout_cancel, mut timeout_cancelled) = oneshot::channel();
        state.pending_identity.insert(
            peer_id,
            PendingIdentity {
                session: session.clone(),
                ready,
                challenge: challenge.clone(),
                transcript,
                expires_at,
                _timeout_cancel: timeout_cancel,
                _admission_slot: admission_slot,
            },
        );
        let timeout_challenge = challenge.clone();
        let pending_identity = state.pending_identity.clone();
        let timeout_state = state.clone();
        let timeout_session = session.clone();
        let timer_task = tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(challenge_ttl) => {
                    if pending_identity
                        .remove_if(&peer_id, |_, pending| {
                            pending.session.same_connection(&timeout_session)
                                && pending.challenge == timeout_challenge
                                && pending.expires_at <= Instant::now()
                        })
                        .is_some()
                    {
                        disconnect_admission(
                            &timeout_state,
                            &timeout_session,
                            "Authentication timeout",
                        )
                        .await;
                    }
                }
                _ = &mut timeout_cancelled => {}
            }
        });
        {
            let mut timer_tasks = state.identity_timer_tasks.lock();
            timer_tasks.retain(|task| !task.is_finished());
            timer_tasks.push(timer_task);
        }
        let mut writer = NetWriter::new();
        BytesMessage {
            data: challenge.clone(),
        }
        .serialize(&mut writer)?;
        BytesMessage {
            data: server_public_key.to_vec(),
        }
        .serialize(&mut writer)?;
        BytesMessage {
            data: config.server_uuid.as_bytes().to_vec(),
        }
        .serialize(&mut writer)?;
        state
            .transport
            .send_session(
                &session,
                channels::AUTH_IDENTITY,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await?;
    } else {
        finalize_accept(state, &session, ready, false).await?;
    }
    Ok(())
}

fn password_matches(server_password: &str, auth_bytes: &[u8]) -> bool {
    if server_password.trim().is_empty() {
        return false;
    }
    if auth_bytes.is_empty() {
        return false;
    }
    bool::from(auth_bytes.ct_eq(server_password.as_bytes()))
}

async fn disconnect_admission(state: &ServerState, session: &PeerSession, reason: &str) {
    if let Err(error) = request_disconnect(state, session, reason).await {
        warn!(
            peer = session.peer_id(),
            "failed to request peer disconnect: {error:#}"
        );
    }
}

/// Remove the exact connection and defer keyed cleanup until its message leases drain.
/// This function may be called by a message handler that holds the session's own lease,
/// so it must never await `wait_for_read_leases` itself.
pub(crate) async fn request_disconnect(
    state: &ServerState,
    session: &PeerSession,
    reason: &str,
) -> Result<()> {
    if !state.transport.disconnect_session(session, reason).await? {
        return Ok(());
    }
    defer_disconnect_cleanup(state, session);
    Ok(())
}

// A handover can retire a second connection while holding its read lease.
// Only the independent cleanup task may wait for that lease to drain.
fn defer_disconnect_cleanup(state: &ServerState, session: &PeerSession) {
    let cleanup_state = state.clone();
    let session = session.clone();
    let task = tokio::spawn(async move {
        session.wait_for_read_leases().await;
        handle_disconnect(&cleanup_state, &session, DisconnectReason::Remote).await;
    });
    let mut tasks = state.disconnect_tasks.lock();
    tasks.retain(|task| !task.is_finished());
    tasks.push(task);
}

pub(super) async fn verify_identity(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    payload: &[u8],
) -> Result<()> {
    let Some(session) = session else {
        return Ok(());
    };
    if let Some((_, pending)) = state
        .pending_identity
        .remove_if(&peer, |_, pending| pending.session.same_connection(session))
    {
        if pending.expires_at <= Instant::now() {
            disconnect_admission(state, session, "Authentication timeout").await;
            return Ok(());
        }
        if !pending.session.same_connection(session) {
            return Ok(());
        }
        let identity_check = (|| -> Result<()> {
            let mut reader = NetReader::new(payload);
            let response =
                DidResponse::deserialize(&mut reader).context("malformed identity response")?;
            anyhow::ensure!(
                reader.remaining() == 0,
                "trailing bytes in identity response"
            );
            let verifying_key =
                did_key_verifying_key(&pending.ready.player_meta_data_message.player_uuid)?;
            response.verify(&pending.transcript, &verifying_key)
        })();
        if let Err(error) = identity_check {
            disconnect_admission(
                state,
                session,
                &format!("Identity verification failed: {error}"),
            )
            .await;
            return Ok(());
        }
        finalize_accept(state, session, pending.ready, true).await?;
    }
    Ok(())
}

async fn finalize_accept(
    state: &ServerState,
    session: &PeerSession,
    ready: ReadyMessage,
    identity_verified: bool,
) -> Result<()> {
    let peer_id = session.peer_id();
    let uuid = ready.player_meta_data_message.player_uuid.clone();
    let config = state.config.read().clone();
    if config.basis_user_restriction_mode == BasisUserRestrictionMode::RejoinOnly
        && !identity_verified
    {
        disconnect_admission(
            state,
            session,
            "Rejoin-only mode requires authenticated identity.",
        )
        .await;
        return Ok(());
    }
    if let Some(reason) = admission_rejection(state, &ready) {
        disconnect_admission(state, session, reason).await;
        return Ok(());
    }
    let metadata = ready.player_meta_data_message.clone();
    let connected = ConnectedPeer {
        id: peer_id,
        metadata: metadata.clone(),
        ready: ready.clone(),
        session: Some(session.clone()),
        identity_verified,
        scene_pending: Arc::new(AtomicU64::new(0)),
        upload_bucket: Arc::new(Mutex::new(upload_budget::Bucket::default())),
        runtime: Default::default(),
    };
    let existing_players = {
        let _commit = state.admission_commit.lock();
        if config.peer_limit > 0 && state.player_count() >= config.peer_limit as usize {
            None
        } else {
            let existing = state
                .join_broadcast
                .lock()
                .register_peer(connected.clone(), serialize_server_ready(peer_id, &ready)?);
            state.avatar_sync.register_player(peer_id);
            state.authenticated_peers.insert(peer_id, connected);
            if let Some(relay) = &state.scene_relay {
                relay.refresh_roster(&state.authenticated_peers);
            }
            Some(existing)
        }
    };
    let Some(existing_players) = existing_players else {
        disconnect_admission(
            state,
            session,
            "This server is full. Please try again later.",
        )
        .await;
        return Ok(());
    };
    info!("peer connected: {peer_id}");

    let server_meta = ServerMetaDataMessage {
        client_meta_data_message: metadata,
        sync_interval: config.bsrsmillisecond_default_interval,
        base_multiplier: config.bsrbase_multiplier,
        increase_rate: config.bsrsincrease_rate,
        slowest_send_rate: config.bsrslowest_send_rate,
        peer_limit: config.peer_limit,
        allowed_permissions: state.permissions.allowed_rules(&uuid),
        denied_permissions: state.permissions.denied_rules(&uuid),
        uplink_delta_enabled: config.enable_uplink_avatar_delta,
        image_share_egress_megabits_per_second: config.image_share_egress_megabits_per_second,
        image_pickup_range_meters: config.image_pickup_range_meters.max(0.0),
    };
    let mut writer = NetWriter::new();
    server_meta.serialize(&mut writer)?;
    state
        .transport
        .send(
            peer_id,
            channels::META_DATA,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
        )
        .await?;

    state
        .transport
        .send(
            peer_id,
            channels::REGISTRY_CONTROL,
            DeliveryMethod::ReliableOrdered,
            &state.registry_supply,
        )
        .await?;

    cache_initial_avatar_sync(state, peer_id, &ready);
    send_accept_fanout(state, peer_id, &existing_players).await?;
    Ok(())
}

fn cache_initial_avatar_sync(state: &ServerState, peer_id: PeerId, ready: &ReadyMessage) {
    let quality = ready.local_avatar_sync_message.data_quality_level;
    let has_additional = !ready
        .local_avatar_sync_message
        .additional_avatar_datas
        .is_empty();
    let channel = channels::player_avatar_channel_for_quality(quality, has_additional);
    let mut writer = NetWriter::with_capacity(1 + ready.local_avatar_sync_message.array.len());
    writer.put_u8(0);
    if let Err(err) = ready
        .local_avatar_sync_message
        .serialize_for_channel(&mut writer, has_additional)
    {
        warn!("failed to serialize initial avatar sync for peer {peer_id}: {err}");
        return;
    }
    if let Err(err) =
        state
            .avatar_sync
            .upsert_from_channel_payload(peer_id, channel, writer.as_slice())
    {
        warn!("failed to cache initial avatar sync for peer {peer_id}: {err:#}");
    }
}

async fn send_accept_fanout(
    state: &ServerState,
    peer_id: PeerId,
    existing_players: &[ConnectedPeer],
) -> Result<()> {
    let _join_delivery = state.join_delivery.lock().await;
    let mut existing_player_packets = Vec::new();
    let mut batch_payload = Vec::new();
    let mut batch_count = 0u16;
    for existing in existing_players {
        // A disconnect can remove membership after admission captured history.
        if !state.join_broadcast.lock().peers.contains_key(&existing.id) {
            continue;
        }
        let ready = state
            .authenticated_peers
            .get(&existing.id)
            .map(|peer| peer.ready.clone())
            .unwrap_or_else(|| existing.ready.clone());
        let record = serialize_server_ready(existing.id, &ready)?;

        let combined_len = batch_payload
            .len()
            .checked_add(record.len())
            .ok_or_else(|| anyhow::anyhow!("join batch payload length overflow"))?;
        if record.len() > ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES {
            anyhow::bail!("join record exceeds protocol payload limit");
        }
        if batch_count > 0 && combined_len > ServerReadyBatchMessage::MAX_PAYLOAD_BYTES {
            let mut writer = NetWriter::new();
            ServerReadyBatchMessage {
                count: batch_count,
                payload: std::mem::take(&mut batch_payload),
            }
            .serialize(&mut writer)?;
            existing_player_packets.push((
                channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
                DeliveryMethod::ReliableOrdered,
                writer.into_vec(),
            ));
            batch_count = 0;
        }

        let next_count = batch_count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("join batch record count exceeds protocol limit"))?;
        let combined_len = batch_payload
            .len()
            .checked_add(record.len())
            .filter(|&len| len <= ServerReadyBatchMessage::MAX_DECODED_PAYLOAD_BYTES)
            .ok_or_else(|| anyhow::anyhow!("join batch payload exceeds protocol limit"))?;
        batch_payload.reserve(combined_len - batch_payload.len());
        batch_payload.extend_from_slice(&record);
        batch_count = next_count;
    }
    if batch_count > 0 {
        let mut writer = NetWriter::new();
        ServerReadyBatchMessage {
            count: batch_count,
            payload: batch_payload,
        }
        .serialize(&mut writer)?;
        existing_player_packets.push((
            channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
            DeliveryMethod::ReliableOrdered,
            writer.into_vec(),
        ));
    }
    state
        .transport
        .send_many(peer_id, &existing_player_packets)
        .await?;
    state
        .join_broadcast
        .lock()
        .mark_initial_history_queued(peer_id);
    replay_late_join_state(state, peer_id).await;
    Ok(())
}

async fn replay_late_join_state(state: &ServerState, peer_id: PeerId) {
    let net_ids = state
        .net_ids
        .all()
        .into_iter()
        .map(|(name, id)| ServerNetIdMessage {
            net_id_message: NetIdMessage { player_id: name },
            ushort_unique_id_message: UshortUniqueIdMessage {
                unique_id_ushort: id,
            },
        })
        .collect::<Vec<_>>();
    if !net_ids.is_empty() {
        let mut writer = NetWriter::new();
        if let Err(err) = (ServerUniqueIdMessages { messages: net_ids }).serialize(&mut writer) {
            warn!("failed to serialize replay_late_join_state: {err}");
            return;
        }
        state
            .transport
            .send(
                peer_id,
                channels::NET_ID_ASSIGNS,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await
            .unwrap_or_else(|err| warn!("failed to replay net ids to peer {peer_id}: {err:#}"));
    }
    let resource_operation = state.resource_operations.lock().await;
    for resource in state.resources.all_resources() {
        let mut resource = resource;
        if resource.load_strategy == 2 {
            resource.load_strategy = 0;
        }
        let mut writer = NetWriter::new();
        if let Err(err) = resource.serialize(&mut writer) {
            warn!("failed to serialize replay_late_join_state: {err}");
            return;
        }
        state
            .transport
            .send(
                peer_id,
                channels::LOAD_RESOURCE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await
            .unwrap_or_else(|err| warn!("failed to replay resource to peer {peer_id}: {err:#}"));
    }
    drop(resource_operation);
    for ownership in state.ownership.all() {
        let mut writer = NetWriter::new();
        if let Err(err) = ownership.serialize(&mut writer) {
            warn!("failed to serialize replay_late_join_state: {err}");
            return;
        }
        state
            .transport
            .send(
                peer_id,
                channels::GET_CURRENT_OWNER_REQUEST,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await
            .unwrap_or_else(|err| warn!("failed to replay ownership to peer {peer_id}: {err:#}"));
    }
    for sphere in state.content_share.all() {
        let mut writer = NetWriter::new();
        writer.put_u8(channels::CONTENT_SHARE_SUB_DROP);
        if let Err(err) = sphere.serialize(&mut writer) {
            warn!("failed to serialize replay_late_join_state: {err}");
            return;
        }
        state
            .transport
            .send(
                peer_id,
                channels::CONTENT_SHARE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await
            .unwrap_or_else(|err| {
                warn!("failed to replay content share sphere to peer {peer_id}: {err:#}")
            });
    }
    for pip in state.pip.all_active() {
        let mut writer = NetWriter::new();
        if let Err(err) = pip.serialize(&mut writer) {
            warn!("failed to serialize replay_late_join_state: {err}");
            return;
        }
        state
            .transport
            .send(
                peer_id,
                channels::CAMERA_PIP_STATE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await
            .unwrap_or_else(|err| warn!("failed to replay PIP state to peer {peer_id}: {err:#}"));
    }
    if let Err(err) = admin::send_join_state(state, peer_id).await {
        warn!("failed to replay moderation state to peer {peer_id}: {err:#}");
    }
    image_share::offer_peer(state, peer_id);
}

pub(super) fn remaining_image_recipients(
    state: &ServerState,
    leaver: PeerId,
) -> Vec<basis_transport::PeerSessionReadLease> {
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

pub(super) async fn handle_disconnect(
    state: &ServerState,
    session: &PeerSession,
    reason: DisconnectReason,
) {
    let peer = session.peer_id();
    // Close avatar admission before any asynchronous disconnect cleanup.
    state.avatar_sync.remove_player(peer);
    state.admin_runtime.remove_peer(peer);
    state.join_broadcast.lock().remove_peer(peer);
    state.p2p_broker.remove_peer(&state.transport, peer).await;
    state.net_ids.remove_peer(peer);
    let departed_uuid = state
        .authenticated_peers
        .get(&peer)
        .map(|peer_state| peer_state.metadata.player_uuid.clone())
        .unwrap_or_default();
    state.pending_identity.remove(&peer);
    #[cfg(test)]
    state.voice_recipients.remove(&peer);
    state.voice_recipient_sessions.remove(&peer);
    state.image_governor.remove_peer(peer, session);
    image_share::on_departure(
        state,
        peer,
        Instant::now() + departures::LEAVE_BARRIER_TIMEOUT,
    )
    .await;
    if !departed_uuid.is_empty() {
        state.error_report_hashes.remove(&departed_uuid);
    }
    for removed in state.ownership.remove_player(peer) {
        let mut writer = NetWriter::new();
        if let Err(err) = removed.serialize(&mut writer) {
            warn!("failed to serialize disconnect cleanup: {err}");
            continue;
        }
        state
            .broadcast(
                channels::REMOVE_CURRENT_OWNER_REQUEST,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                Some(peer),
            )
            .await;
    }
    let leave_timeout = state.config.read().content_sphere_leave_timeout_seconds;
    for removed in state
        .content_share
        .remove_player_with_timeout(peer, leave_timeout)
    {
        let mut writer = NetWriter::new();
        writer.put_u8(channels::CONTENT_SHARE_SUB_CLEANUP);
        if let Err(err) = removed.serialize(&mut writer) {
            warn!("failed to serialize disconnect cleanup: {err}");
            continue;
        }
        state
            .broadcast(
                channels::CONTENT_SHARE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                Some(peer),
            )
            .await;
    }
    let resource_operation = state.resource_operations.lock().await;
    for unload in state
        .resources
        .remove_creator_non_persistent(&departed_uuid)
    {
        let mut writer = NetWriter::new();
        if let Err(err) = unload.serialize(&mut writer) {
            warn!("failed to serialize disconnect cleanup: {err}");
            continue;
        }
        state
            .broadcast(
                channels::UNLOAD_RESOURCE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                Some(peer),
            )
            .await;
    }
    drop(resource_operation);
    if let Some(pip_destroy) = state.pip.remove_player(peer) {
        let mut writer = NetWriter::new();
        if let Err(err) = pip_destroy.serialize(&mut writer) {
            warn!("failed to serialize PIP cleanup: {err}");
        } else {
            state
                .broadcast(
                    channels::CAMERA_PIP_STATE,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
    }
    let was_authenticated = state.authenticated_peers.remove(&peer).is_some();
    if was_authenticated {
        if let Some(relay) = &state.scene_relay {
            relay.refresh_roster(&state.authenticated_peers);
        }
        #[cfg(test)]
        state.retiring_peer_ids.insert(peer, ());
        // Admission is closed and authentication removed. Installers hold target
        // leases through publication; cleanup drained those leases before pruning.
        for mut recipients in state.voice_recipient_sessions.iter_mut() {
            if recipients.iter().any(|session| session.peer_id() == peer) {
                *recipients = Arc::new(
                    recipients
                        .iter()
                        .filter(|session| session.peer_id() != peer)
                        .cloned()
                        .collect(),
                );
                #[cfg(test)]
                state.voice_recipients.insert(
                    *recipients.key(),
                    recipients.iter().map(PeerSession::peer_id).collect(),
                );
            }
        }
        info!("peer removed: {peer} ({reason:?})");
        for spawn in state.resources.remove_preload_peer(peer) {
            broadcast_spawn_preloaded(state, spawn).await;
        }
        state.pending_leaves.lock().push(peer);
        if state.authenticated_peers.is_empty() {
            let _resource_operation = state.resource_operations.lock().await;
            for unload in state.resources.reset_non_persistent() {
                let mut writer = NetWriter::new();
                if let Err(err) = unload.serialize(&mut writer) {
                    warn!("failed to serialize disconnect cleanup: {err}");
                    continue;
                }
                state
                    .broadcast(
                        channels::UNLOAD_RESOURCE,
                        DeliveryMethod::ReliableOrdered,
                        writer.as_slice(),
                        None,
                    )
                    .await;
            }
            state.net_ids.reset();
            state.ownership.reset();
            state.content_share.reset();
            state.pip.reset();
        }
    }
    if !was_authenticated {
        state.transport.recycle_peer_id(peer);
    }
}
