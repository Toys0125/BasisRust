//! Loopback checks exercise the dispatcher and actual outbound client packets.
use super::*;
use basis_transport::PacketProperty;
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use ed25519_dalek::{Signer, SigningKey};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::net::UdpSocket;
use x25519_dalek::{PublicKey, StaticSecret};

mod week_sim;

struct Client {
    socket: UdpSocket,
    pending: Vec<(u8, Vec<u8>)>,
    received: HashSet<(u8, u16)>,
    sequences: HashMap<u8, u16>,
    fragments: HashMap<(u8, u16), Vec<Option<Vec<u8>>>>,
    uuid: String,
    secret: StaticSecret,
    public: [u8; 32],
    payload_hash: [u8; 32],
    seal_key: Option<[u8; 32]>,
    seal_counter: i64,
}

impl Client {
    async fn connect(state: &ServerState, uuid: &str) -> Self {
        let mut client = Self::connect_pending(state, uuid).await;
        client
            .receive(|channel, _| channel == channels::META_DATA)
            .await;
        client
    }

    async fn connect_pending(state: &ServerState, uuid: &str) -> Self {
        Self::connect_pending_with_auth(state, uuid, &[]).await
    }

    async fn connect_pending_with_auth(state: &ServerState, uuid: &str, auth: &[u8]) -> Self {
        Self::connect_pending_with_contract(state, uuid, auth, SERVER_VERSION, None).await
    }

    async fn connect_pending_with_contract(
        state: &ServerState,
        uuid: &str,
        auth: &[u8],
        version: u16,
        application: Option<(&str, &str)>,
    ) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket
            .connect(state.transport.local_addr().unwrap())
            .await
            .unwrap();
        let mut writer = NetWriter::new();
        writer.put_u8(PacketProperty::ConnectRequest as u8);
        writer.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
        writer.put_i64(1);
        writer.put_i32(0);
        writer.put_u8(16);
        writer.put_bytes(&[0; 16]);
        writer.put_u16(version);
        let config = state.config.read().clone();
        let (company, product) =
            application.unwrap_or((&config.company_name, &config.product_name));
        NetworkApplication::write(&mut writer, company, product).unwrap();
        BytesMessage {
            data: auth.to_vec(),
        }
        .serialize(&mut writer)
        .unwrap();
        let payload_start = writer.len();
        let secret = StaticSecret::random();
        let public = PublicKey::from(&secret).to_bytes();
        BytesMessage {
            data: public.to_vec(),
        }
        .serialize(&mut writer)
        .unwrap();
        super::tests::ready_message(uuid)
            .serialize(&mut writer)
            .unwrap();
        let payload_hash =
            basis_protocol::login::connection_payload_hash(&writer.as_slice()[payload_start..]);
        socket.send(writer.as_slice()).await.unwrap();
        Self {
            socket,
            uuid: uuid.to_string(),
            secret,
            public,
            payload_hash,
            seal_key: None,
            seal_counter: 0,
            pending: Vec::new(),
            received: HashSet::new(),
            sequences: HashMap::new(),
            fragments: HashMap::new(),
        }
    }

    async fn answer_identity(&mut self, key: &SigningKey) -> Vec<u8> {
        let challenge = self.receive_identity_challenge().await;
        let signature = key.sign(&challenge);
        self.send_identity_response(signature.to_bytes().to_vec())
            .await;
        challenge
    }

    async fn receive_identity_challenge(&mut self) -> Vec<u8> {
        let payload = self
            .receive(|channel, _| channel == channels::AUTH_IDENTITY)
            .await;
        let mut reader = NetReader::new(&payload);
        let nonce = BytesMessage::deserialize(&mut reader).unwrap().data;
        let server_key = BytesMessage::deserialize(&mut reader).unwrap().data;
        let server_uuid =
            String::from_utf8(BytesMessage::deserialize(&mut reader).unwrap().data).unwrap();
        let server_public: [u8; 32] = server_key.try_into().unwrap();
        let shared = self.secret.diffie_hellman(&PublicKey::from(server_public));
        let mut salt = [0u8; 64];
        salt[..32].copy_from_slice(&self.public);
        salt[32..].copy_from_slice(&server_public);
        let mut key = [0u8; 32];
        Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes())
            .expand(b"basis-server-link-v1-c2s", &mut key)
            .unwrap();
        self.seal_key = Some(key);
        basis_protocol::login::did_login_transcript(
            &self.uuid,
            &server_uuid,
            &nonce,
            &self.public,
            &server_public,
            &self.payload_hash,
        )
        .unwrap()
    }

    async fn send_identity_response(&mut self, signature: Vec<u8>) {
        let mut response = NetWriter::new();
        BytesMessage { data: signature }
            .serialize(&mut response)
            .unwrap();
        BytesMessage {
            data: b"N/A".to_vec(),
        }
        .serialize(&mut response)
        .unwrap();
        self.send(channels::AUTH_IDENTITY, response.as_slice(), true)
            .await;
    }

    async fn send_raw_identity(&mut self, payload: &[u8]) {
        self.send(channels::AUTH_IDENTITY, payload, true).await;
    }

    async fn receive_disconnect(&mut self) -> Vec<u8> {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut packet = vec![0; 65535];
                let length = self.socket.recv(&mut packet).await.unwrap();
                packet.truncate(length);
                if PacketProperty::from_byte(packet[0]) == Some(PacketProperty::Disconnect) {
                    return packet;
                }
            }
        })
        .await
        .expect("server did not disconnect rejected identity")
    }

    async fn disconnect(&mut self) {
        let mut writer = NetWriter::new();
        writer.put_u8(PacketProperty::Disconnect as u8);
        writer.put_i64(1); // connect_time from connect_pending_with_contract
        self.send_datagram(writer.as_slice()).await;
    }

    async fn send_datagram(&mut self, packet: &[u8]) {
        let mut datagram = packet.to_vec();
        if let Some(key) = self.seal_key {
            self.seal_counter += 1;
            let mut nonce = [0u8; 12];
            nonce[..8].copy_from_slice(&self.seal_counter.to_le_bytes());
            let cipher = ChaCha20Poly1305::new((&key).into());
            let tag = cipher
                .encrypt_in_place_detached(
                    Nonce::from_slice(&nonce),
                    &[packet[0]],
                    &mut datagram[1..],
                )
                .unwrap();
            datagram.extend_from_slice(&tag);
            datagram.extend_from_slice(&self.seal_counter.to_le_bytes());
        }
        self.socket.send(&datagram).await.unwrap();
    }

    async fn send(&mut self, channel: u8, payload: &[u8], reliable: bool) {
        let mut writer = NetWriter::new();
        if reliable {
            writer.put_u8(PacketProperty::Channeled as u8);
            let sequence = self.sequences.entry(channel).or_default();
            writer.put_u16(*sequence);
            *sequence += 1;
            writer.put_u8(DeliveryMethod::channel_id(
                channel,
                DeliveryMethod::ReliableOrdered,
            ));
        } else {
            writer.put_u8(PacketProperty::Unreliable as u8);
            writer.put_u8(channel);
        }
        writer.put_bytes(payload);
        self.send_datagram(writer.as_slice()).await;
    }

    async fn admin(&mut self, mode: AdminRequestMode, payload: impl FnOnce(&mut NetWriter)) {
        let mut writer = NetWriter::new();
        AdminRequest { mode }.serialize(&mut writer).unwrap();
        payload(&mut writer);
        self.send(channels::ADMIN, writer.as_slice(), true).await;
    }

    async fn receive(&mut self, matches: impl Fn(u8, &[u8]) -> bool) -> Vec<u8> {
        tokio::time::timeout(Duration::from_secs(2), self.receive_inner(matches))
            .await
            .expect("expected client payload did not arrive")
    }

    async fn ack(&mut self, channel_id: u8, sequence: u16) {
        let mut ack = [0u8; 21];
        ack[0] = PacketProperty::Ack as u8;
        ack[1..3].copy_from_slice(&(sequence & !127).to_le_bytes());
        ack[3] = channel_id;
        ack[4 + (sequence as usize % 128) / 8] |= 1 << (sequence % 8);
        self.send_datagram(&ack).await;
    }

    async fn receive_inner(&mut self, matches: impl Fn(u8, &[u8]) -> bool) -> Vec<u8> {
        loop {
            if let Some(index) = self
                .pending
                .iter()
                .position(|(channel, payload)| matches(*channel, payload))
            {
                return self.pending.remove(index).1;
            }
            let mut packet = vec![0; 65535];
            let length = self.socket.recv(&mut packet).await.unwrap();
            let mut frames = Vec::new();
            unpack(&packet[..length], &mut frames);
            for (channel, sequence, mut payload, fragment) in frames {
                if let Some((channel_id, sequence)) = sequence {
                    self.ack(channel_id, sequence).await;
                    if !self.received.insert((channel_id, sequence)) {
                        continue;
                    }
                }
                if let Some((id, part, total)) = fragment {
                    let parts = self
                        .fragments
                        .entry((channel, id))
                        .or_insert_with(|| vec![None; total as usize]);
                    parts[part as usize] = Some(payload);
                    if parts.iter().any(Option::is_none) {
                        continue;
                    }
                    payload = parts
                        .iter()
                        .flat_map(|part| part.as_ref().unwrap().iter().copied())
                        .collect();
                    self.fragments.remove(&(channel, id));
                }
                self.pending.push((channel, payload));
            }
        }
    }
}

type Frame = (u8, Option<(u8, u16)>, Vec<u8>, Option<(u16, u16, u16)>);

fn empty_lifecycle_receivers() -> basis_transport::LifecycleEventReceivers {
    let (_, connections) = mpsc::channel(1);
    let (_, disconnects) = mpsc::channel(1);
    basis_transport::LifecycleEventReceivers {
        connections,
        disconnects,
    }
}

fn unpack(packet: &[u8], frames: &mut Vec<Frame>) {
    match PacketProperty::from_byte(packet[0]) {
        Some(PacketProperty::Channeled) => {
            let sequence = u16::from_le_bytes([packet[1], packet[2]]);
            let fragment = if packet[0] & 128 != 0 {
                Some((
                    u16::from_le_bytes([packet[4], packet[5]]),
                    u16::from_le_bytes([packet[6], packet[7]]),
                    u16::from_le_bytes([packet[8], packet[9]]),
                ))
            } else {
                None
            };
            let offset = if fragment.is_some() { 10 } else { 4 };
            frames.push((
                packet[3] / 4,
                Some((packet[3], sequence)),
                packet[offset..].to_vec(),
                fragment,
            ));
        }
        Some(PacketProperty::Unreliable) => {
            frames.push((packet[1], None, packet[2..].to_vec(), None))
        }
        Some(PacketProperty::Merged) => {
            let mut reader = NetReader::new(&packet[1..]);
            while reader.remaining() != 0 {
                let size = reader.get_u16().unwrap() as usize;
                unpack(reader.get_bytes(size).unwrap(), frames);
            }
        }
        Some(PacketProperty::CompactMerged) => {
            let mut reader = NetReader::new(&packet[1..]);
            while reader.remaining() != 0 {
                let tag = reader.get_u8().unwrap();
                let size = if tag & 128 != 0 {
                    reader.get_u16().unwrap() as usize
                } else {
                    reader.get_u8().unwrap() as usize
                };
                let payload = reader.get_bytes(size).unwrap();
                if tag & 64 != 0 {
                    unpack(payload, frames);
                } else {
                    frames.push((tag & 63, None, payload.to_vec(), None));
                }
            }
        }
        _ => {}
    }
}

fn admin_mode(payload: &[u8], mode: AdminRequestMode) -> bool {
    payload.first() == Some(&(mode as u8))
}

#[tokio::test]
async fn rest_api_announcements_players_and_world_switch_reach_connected_clients() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn http(
        address: std::net::SocketAddr,
        method: &str,
        path: &str,
        body: &str,
    ) -> serde_json::Value {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer wire-test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
    }

    let (state, shutdown, _) = super::tests::test_server(false).await;
    {
        let mut config = state.config.write();
        config.api_host = "127.0.0.1".into();
        config.api_port = 0;
        config.api_key = "wire-test".into();
    }
    let address = crate::rest_api::start_rest_api_server(state.clone())
        .await
        .unwrap();
    let mut client = Client::connect(&state, "rest-player").await;
    let players = http(address, "GET", "/api/players", "").await;
    assert_eq!(players["players"].as_array().unwrap().len(), 1);
    assert_eq!(players["players"][0]["uuid"], "rest-player");
    assert_eq!(players["players"][0]["displayName"], "Original");
    assert_eq!(players["players"][0]["platform"], "linux");
    assert_eq!(
        players["players"][0]["netId"],
        peer_by_uuid(&state, "rest-player").unwrap()
    );

    http(
        address,
        "POST",
        "/api/announce",
        r#"{"message":"Everyone"}"#,
    )
    .await;
    let broadcast = client
        .receive(|channel, payload| {
            channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::MessageAll)
        })
        .await;
    assert_eq!(
        NetReader::new(&broadcast[1..]).get_string().unwrap(),
        "Everyone"
    );
    http(
        address,
        "POST",
        "/api/announce/rest-player",
        r#"{"message":"Just you"}"#,
    )
    .await;
    let direct = client
        .receive(|channel, payload| {
            channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::Message)
        })
        .await;
    assert_eq!(
        NetReader::new(&direct[1..]).get_string().unwrap(),
        "Just you"
    );

    let old = http(
        address,
        "POST",
        "/api/worlds",
        r#"{"url":"https://example.com/old","password":"pw"}"#,
    )
    .await;
    let loaded = client
        .receive(|channel, _| channel == channels::LOAD_RESOURCE)
        .await;
    let resource = LocalLoadResource::deserialize(&mut NetReader::new(&loaded)).unwrap();
    assert_eq!(resource.loaded_net_id, old["netId"]);
    assert_eq!(resource.load_strategy, 0);
    assert!(resource.is_admin_locked);

    let new = http(
        address,
        "POST",
        "/api/worlds/switch",
        r#"{"url":"https://example.com/new","password":"pw","announceMessage":"Switch now"}"#,
    )
    .await;
    client
        .receive(|channel, payload| {
            channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::MessageAll)
        })
        .await;
    let preload = client
        .receive(|channel, _| channel == channels::LOAD_RESOURCE)
        .await;
    let resource = LocalLoadResource::deserialize(&mut NetReader::new(&preload)).unwrap();
    assert_eq!(resource.loaded_net_id, new["netId"]);
    assert_eq!(resource.load_strategy, 2);
    assert_eq!(
        state.resources.all_resources().len(),
        2,
        "old scene stays until readiness"
    );
    let mut writer = NetWriter::new();
    PreloadReadyMessage {
        loaded_net_id: resource.loaded_net_id.clone(),
        is_ready: true,
    }
    .serialize(&mut writer)
    .unwrap();
    client
        .send(channels::PRELOAD_READY, writer.as_slice(), true)
        .await;
    let unload = client
        .receive(|channel, _| channel == channels::UNLOAD_RESOURCE)
        .await;
    assert_eq!(
        UnloadResource::deserialize(&mut NetReader::new(&unload))
            .unwrap()
            .loaded_net_id,
        old["netId"]
    );
    let spawn = client
        .receive(|channel, _| channel == channels::SPAWN_PRELOADED)
        .await;
    assert_eq!(
        SpawnPreloadedMessage::deserialize(&mut NetReader::new(&spawn))
            .unwrap()
            .loaded_net_id,
        resource.loaded_net_id
    );
    assert_eq!(state.resources.all_resources().len(), 1);
    assert_eq!(
        state.resources.all_resources()[0].loaded_net_id,
        resource.loaded_net_id
    );

    http(
        address,
        "DELETE",
        &format!("/api/worlds/{}", resource.loaded_net_id),
        "",
    )
    .await;
    client
        .receive(|channel, _| channel == channels::UNLOAD_RESOURCE)
        .await;
    assert!(state.resources.all_resources().is_empty());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn uuid_aliases_cannot_bypass_online_or_offline_moderation_protection() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut staff = Client::connect(&state, "alias-test-moderator").await;
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let _target = Client::connect(&state, uuid).await;
    let (target, session) = session_for_uuid(&state, uuid);
    state
        .permissions
        .add_user_to_group("alias-test-moderator", "moderator");
    state
        .permissions
        .add_user_node(uuid, basis_server_permissions::nodes::PROTECTION);
    for alias in [
        "550E8400-E29B-41D4-A716-446655440000",
        "550E8400E29B41D4A716446655440000",
    ] {
        for mode in [
            AdminRequestMode::Kick,
            AdminRequestMode::Ban,
            AdminRequestMode::IpAndBan,
            AdminRequestMode::SetVoiceMute,
            AdminRequestMode::SetTextMute,
        ] {
            staff
                .admin(mode, |writer| {
                    writer.put_string(alias).unwrap();
                    if matches!(
                        mode,
                        AdminRequestMode::SetVoiceMute | AdminRequestMode::SetTextMute
                    ) {
                        writer.put_bool(true);
                    } else {
                        writer.put_string("alias protection regression").unwrap();
                    }
                })
                .await;
            let reply = staff
                .receive(|channel, payload| {
                    channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::Message)
                })
                .await;
            let mut reader = NetReader::new(&reply[1..]);
            assert_eq!(
                reader.get_string().unwrap(),
                "Target is protected",
                "{mode:?}: {alias}"
            );
            assert!(state.authenticated_peers.contains_key(&target));
            assert!(state.transport.is_current_session(&session));
            assert!(!state.moderation.is_uuid_banned(uuid));
            assert_eq!(state.moderation.mute_state(uuid), (false, false));
        }
    }
    // Offline permissions may themselves use a legacy compact spelling.
    let offline = "a50e8400-e29b-41d4-a716-446655440000";
    state.permissions.add_user_node(
        "A50E8400E29B41D4A716446655440000",
        basis_server_permissions::nodes::PROTECTION,
    );
    for mode in [
        AdminRequestMode::SetVoiceMute,
        AdminRequestMode::SetTextMute,
    ] {
        staff
            .admin(mode, |writer| {
                writer.put_string(offline).unwrap();
                writer.put_bool(true);
            })
            .await;
        let reply = staff
            .receive(|channel, payload| {
                channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::Message)
            })
            .await;
        assert_eq!(
            NetReader::new(&reply[1..]).get_string().unwrap(),
            "Target is protected"
        );
        assert_eq!(state.moderation.mute_state(offline), (false, false));
    }
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn offloaded_recipient_hears_announcements_on_both_ingress_paths() {
    let (state, _shutdown, _) = super::tests::test_server(false).await;
    state.permissions.add_user_to_group("listener", "moderator");
    let mut sender = Client::connect(&state, "announcer").await;
    let mut listener = Client::connect(&state, "listener").await;
    let source = peer_by_uuid(&state, "announcer").unwrap();
    let target = peer_by_uuid(&state, "listener").unwrap();
    listener
        .admin(AdminRequestMode::EnableAnnounceMode, |w| w.put_u16(source))
        .await;
    sender
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::EnableAnnounceMode))
        .await;
    state
        .p2p_broker
        .offloaded_pairs()
        .insert(crate::p2p::pack_pair(source, target), ());

    for reliable in [false, true] {
        let frame = [u8::from(reliable), 0, 0xf8, 0];
        sender.send(channels::SHOUT_VOICE, &frame, reliable).await;
        let received = listener.receive(|c, _| c == channels::SHOUT_VOICE).await;
        assert_eq!(received, [source.to_le_bytes().as_slice(), &frame].concat());
        assert!(state.p2p_broker.is_offloaded(source, target));
    }
    state.shutdown().await.unwrap();
}

#[tokio::test]
async fn realtime_delta_requests_a_keyframe_and_charges_each_upload_once() {
    let (state, _shutdown, _) = super::tests::test_server(false).await;
    let mut client = Client::connect(&state, "delta-sender").await;
    state.statistics.set_enabled(true);
    let before = state.statistics.snapshot();
    let uploads = state.upload_budget_snapshot();
    let quality = BitQuality::High;
    let mut full = vec![0; 1 + quality.payload_len()];
    full[0] = 42;
    let mut delta = vec![quality as u8, 43, full[0]];
    delta.extend(
        basis_protocol::avatar_delta::build_delta(&full[1..], &full[1..], quality).unwrap(),
    );

    client.send(channels::DELTA_AVATAR, &delta, false).await;
    let request = client.receive(|c, _| c == channels::DELTA_AVATAR).await;
    assert_eq!(request, [channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST]);

    // Each arrival wakes an idle worker. Wait for the keyframe before retrying
    // the delta, so the test does not depend on UDP arrival order.
    for (expected, channel, bytes) in [
        (1, channels::PLAYER_AVATAR_HIGH, &full),
        (2, channels::DELTA_AVATAR, &delta),
    ] {
        client.send(channel, bytes, false).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while state.statistics.snapshot().avatar_processed < before.avatar_processed + expected
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    let stats = state.statistics.snapshot();
    assert_eq!(stats.avatar_received - before.avatar_received, 3);
    assert_eq!(stats.avatar_rejected - before.avatar_rejected, 1);
    assert_eq!(stats.protocol_errors, before.protocol_errors);
    let after = state.upload_budget_snapshot();
    assert_eq!(after.accepted_messages - uploads.accepted_messages, 3);
    assert_eq!(
        after.accepted_bytes - uploads.accepted_bytes,
        (full.len() + 2 * delta.len()) as u64
    );
    state.shutdown().await.unwrap();
}

#[tokio::test]
async fn voice_continues_while_avatar_input_is_blocked() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut sender = Client::connect(&state, "voice-sender").await;
    let mut recipient = Client::connect(&state, "voice-recipient").await;
    let sender_id = peer_by_uuid(&state, "voice-sender").unwrap();
    let recipient_id = peer_by_uuid(&state, "voice-recipient").unwrap();
    let mut voice_recipients = NetWriter::new();
    voice_recipients.put_u8(1);
    voice_recipients.put_u16(recipient_id);
    sender
        .send(
            channels::AUDIO_RECIPIENTS,
            voice_recipients.as_slice(),
            true,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while state
            .voice_recipients
            .get(&sender_id)
            .is_none_or(|recipients| recipients.as_slice() != [recipient_id])
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    state
        .uplink_delta_states
        .insert(sender_id, UplinkDeltaState::empty());
    let avatar_lock = state.uplink_delta_states.get_mut(&sender_id).unwrap();
    sender
        .send(
            channels::DELTA_AVATAR,
            &[BitQuality::High as u8, 0, 0],
            false,
        )
        .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    for sequence in 0..10 {
        sender
            .send(channels::VOICE, &[sequence, 0, 0xf8, 0], false)
            .await;
        let payload = tokio::time::timeout(
            Duration::from_millis(100),
            recipient.receive_inner(|c, _| c == channels::VOICE),
        )
        .await
        .expect("avatar input blocked voice");
        assert_eq!(payload, [sender_id as u8, sequence, 0, 0xf8, 0]);
    }
    drop(avatar_lock);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

fn session_for_uuid(state: &ServerState, uuid: &str) -> (PeerId, PeerSession) {
    let peer = state
        .authenticated_peers
        .iter()
        .find(|entry| entry.metadata.player_uuid == uuid)
        .expect("authenticated peer");
    (
        *peer.key(),
        peer.session.clone().expect("live peer session"),
    )
}

#[tokio::test]
async fn ownership_get_and_remove_use_authenticated_peer_identity() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut owner = Client::connect(&state, "ownership-owner").await;
    let mut attacker = Client::connect(&state, "ownership-attacker").await;
    let (owner_peer, _) = session_for_uuid(&state, "ownership-owner");
    let (attacker_peer, attacker_session) = session_for_uuid(&state, "ownership-attacker");
    state
        .ownership
        .switch_ownership("peer-owned-object", owner_peer);

    let mut request = NetWriter::new();
    OwnershipTransferMessage {
        player_id: owner_peer,
        ownership_id: "peer-owned-object".into(),
    }
    .serialize(&mut request)
    .unwrap();
    attacker
        .send(
            channels::GET_CURRENT_OWNER_REQUEST,
            request.as_slice(),
            true,
        )
        .await;
    let response = attacker
        .receive(|channel, _| channel == channels::GET_CURRENT_OWNER_REQUEST)
        .await;
    let mut reader = NetReader::new(&response);
    assert_eq!(
        OwnershipTransferMessage::deserialize(&mut reader)
            .unwrap()
            .player_id,
        owner_peer,
        "spoofed GET must not replace the current owner"
    );

    let mut request = NetWriter::new();
    OwnershipTransferMessage {
        player_id: owner_peer,
        ownership_id: "new-peer-owned-object".into(),
    }
    .serialize(&mut request)
    .unwrap();
    attacker
        .send(
            channels::GET_CURRENT_OWNER_REQUEST,
            request.as_slice(),
            true,
        )
        .await;
    let response = attacker
        .receive(|channel, payload| {
            if channel != channels::GET_CURRENT_OWNER_REQUEST {
                return false;
            }
            let mut reader = NetReader::new(payload);
            OwnershipTransferMessage::deserialize(&mut reader)
                .is_ok_and(|message| message.ownership_id == "new-peer-owned-object")
        })
        .await;
    let mut reader = NetReader::new(&response);
    assert_eq!(
        OwnershipTransferMessage::deserialize(&mut reader)
            .unwrap()
            .player_id,
        attacker_peer,
        "GET must assign an unowned object to the authenticated requester"
    );

    let mut request = NetWriter::new();
    OwnershipTransferMessage {
        player_id: owner_peer,
        ownership_id: "peer-owned-object".into(),
    }
    .serialize(&mut request)
    .unwrap();
    // Await the handler itself: socket-write completion or a fixed sleep
    // cannot prove the spoofed REMOVE was processed before this assertion.
    crate::handle_message(
        &state,
        attacker_peer,
        Some(&attacker_session),
        channels::REMOVE_CURRENT_OWNER_REQUEST,
        DeliveryMethod::ReliableOrdered,
        Bytes::copy_from_slice(request.as_slice()),
    )
    .await
    .unwrap();
    assert!(state
        .ownership
        .all()
        .iter()
        .any(|entry| entry.ownership_id == "peer-owned-object" && entry.player_id == owner_peer));

    owner
        .send(
            channels::REMOVE_CURRENT_OWNER_REQUEST,
            request.as_slice(),
            true,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !state
                .ownership
                .all()
                .iter()
                .any(|entry| entry.ownership_id == "peer-owned-object")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("legitimate owner REMOVE should succeed");

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

fn registry_subscribe_event(peer: PeerId, session: PeerSession) -> ServerEvent {
    let mut payload = NetWriter::new();
    payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![42] }
        .serialize(&mut payload)
        .unwrap();
    ServerEvent::Message {
        peer,
        session,
        channel: channels::REGISTRY_CONTROL,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::from(payload.as_slice().to_vec()),
    }
}

#[tokio::test]
async fn p2p_requests_reject_a_closing_target_before_metadata_cleanup() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut initiator = Client::connect(&state, "p2p-live-initiator").await;
    let _target = Client::connect(&state, "p2p-closing-target").await;
    let (initiator_peer, initiator_session) = session_for_uuid(&state, "p2p-live-initiator");
    let (target_peer, target_session) = session_for_uuid(&state, "p2p-closing-target");
    let lease = target_session.try_read_lease().unwrap();
    request_disconnect(&state, &target_session, "closing P2P target")
        .await
        .unwrap();
    assert!(
        state.authenticated_peers.contains_key(&target_peer),
        "held lease must defer metadata cleanup"
    );
    let mut writer = NetWriter::new();
    writer.put_u8(channels::P2P_SUB_REQUEST);
    basis_protocol::messages::BasisP2PSignalMessage {
        other_player_id: target_peer,
        session_token: "closing-target".into(),
        ephemeral_public_key: None,
    }
    .serialize(&mut writer)
    .unwrap();
    crate::handle_message(
        &state,
        initiator_peer,
        Some(&initiator_session),
        channels::P2P,
        DeliveryMethod::ReliableOrdered,
        Bytes::copy_from_slice(writer.as_slice()),
    )
    .await
    .unwrap();
    let response = initiator
        .receive(|channel, _| channel == channels::P2P)
        .await;
    drop(lease);
    assert_eq!(
        response[0],
        channels::P2P_SUB_CANCEL,
        "stale metadata must not arm a new P2P session"
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

async fn wait_for_disconnect_cleanups(state: &ServerState) {
    let tasks = std::mem::take(&mut *state.disconnect_tasks.lock());
    for task in tasks {
        task.await.unwrap();
    }
}

async fn receive_leave_for(client: &mut Client, peer: PeerId) {
    client
        .receive(|channel, payload| {
            channel == channels::DISCONNECTION
                && payload
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .any(|bytes| u16::from_le_bytes(*bytes) == peer)
        })
        .await;
}

async fn wait_for_peer_id_recycle(state: &ServerState, peer: PeerId) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.retiring_peer_ids.contains_key(&peer) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("peer ID retirement marker must drain");
}

async fn replace_leave_worker(state: &ServerState) {
    let old_worker = state.workers.lock().remove(0);
    old_worker.abort();
    assert!(old_worker.await.unwrap_err().is_cancelled());
    let new_worker = crate::departures::spawn_leave_broadcast_loop(state.clone());
    state.workers.lock().insert(0, new_worker);
}

#[tokio::test]
async fn departure_join_fence_completes_during_sustained_ack_traffic() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let worker = state.workers.lock().remove(0);
    worker.abort();
    let _ = worker.await;

    let receiver = Client::connect(&state, "fence-recipient").await;
    let mut leaver = Client::connect(&state, "fence-leaver").await;
    let (_, receiver_session) = session_for_uuid(&state, "fence-recipient");
    let (departed_peer, departed_session) = session_for_uuid(&state, "fence-leaver");
    request_disconnect(&state, &departed_session, "test departure")
        .await
        .unwrap();
    leaver.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;

    let release_leave = Arc::new(AtomicBool::new(false));
    let chat_acks = Arc::new(AtomicUsize::new(0));
    let (leave_seen, waiting_for_leave) = tokio::sync::oneshot::channel();
    let transport = state.transport.clone();
    let session = receiver_session.clone();
    let release = release_leave.clone();
    let progress = chat_acks.clone();
    let reader = tokio::spawn(async move {
        let mut receiver = receiver;
        let mut leave_seen = Some(leave_seen);
        let mut leave_ack = None;
        let mut packet = vec![0u8; 65535];
        assert!(transport.queue_reliable_ordered_session(&session, channels::CHAT, b"busy"));
        loop {
            let len = receiver.socket.recv(&mut packet).await.unwrap();
            let mut frames = Vec::new();
            unpack(&packet[..len], &mut frames);
            for (channel, sequence, payload, _) in frames {
                let Some((channel_id, seq)) = sequence else {
                    continue;
                };
                if channel == channels::DISCONNECTION
                    && payload
                        .as_chunks::<2>()
                        .0
                        .contains(&departed_peer.to_le_bytes())
                {
                    leave_ack = Some((channel_id, seq));
                    if let Some(signal) = leave_seen.take() {
                        let _ = signal.send(());
                    }
                } else {
                    if channel == channels::CHAT {
                        // Queue the next generation before ACKing this one. The session
                        // makes steady progress but its reliable queues can never be idle.
                        assert!(transport.queue_reliable_ordered_session(
                            &session,
                            channels::CHAT,
                            b"busy"
                        ));
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        progress.fetch_add(1, Ordering::Relaxed);
                    }
                    receiver.ack(channel_id, seq).await;
                }
            }
            if release.load(Ordering::Acquire) {
                if let Some((channel_id, seq)) = leave_ack.take() {
                    receiver.ack(channel_id, seq).await;
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while chat_acks.load(Ordering::Relaxed) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recipient must already be receiving and ACKing reliable traffic");
    let flush_state = state.clone();
    let flush =
        tokio::spawn(async move { crate::departures::flush_pending_leaves(&flush_state).await });
    tokio::time::timeout(Duration::from_secs(2), waiting_for_leave)
        .await
        .expect("earlier traffic must drain while new traffic continues")
        .unwrap();
    let mut newcomer = Client::connect_pending(&state, "fence-joiner").await;
    assert!(state.retiring_peer_ids.contains_key(&departed_peer));
    release_leave.store(true, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(2), flush)
        .await
        .expect("leave ACK must complete retirement")
        .unwrap();
    assert!(!state.retiring_peer_ids.contains_key(&departed_peer));
    assert!(state.transport.is_current_session(&receiver_session));
    assert!(!state.transport.reliable_idle(&receiver_session));
    crate::flush_join_batches(&state).await.unwrap();
    newcomer
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    reader.abort();
    let _ = reader.await;
    request_disconnect(&state, &receiver_session, "test cleanup")
        .await
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn leave_barriers_disconnect_non_acknowledging_peers_without_parking_ingress() {
    // Exercise both the earlier-cleanup barrier and the leave-ACK barrier.
    for pending_cleanup in [true, false] {
        let (state, shutdown, _) = super::tests::test_server(false).await;
        let worker = state.workers.lock().remove(0);
        worker.abort();
        let _ = worker.await;
        let mut stalled = Client::connect(&state, "non-acking-survivor").await;
        let mut leaver = Client::connect(&state, "barrier-leaver").await;
        let (stalled_peer, stalled_session) = session_for_uuid(&state, "non-acking-survivor");
        let (departed_peer, departed_session) = session_for_uuid(&state, "barrier-leaver");
        request_disconnect(&state, &departed_session, "test leave")
            .await
            .unwrap();
        leaver.receive_disconnect().await;
        wait_for_disconnect_cleanups(&state).await;
        // ACK all setup and cleanup traffic before selecting which phase stalls.
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            stalled.receive_inner(|_, _| false),
        )
        .await;
        assert!(state.transport.reliable_idle(&stalled_session));
        if pending_cleanup {
            state
                .transport
                .send_session(
                    &stalled_session,
                    channels::NET_ID_ASSIGNS,
                    DeliveryMethod::ReliableOrdered,
                    &[0, 0],
                )
                .await
                .unwrap();
        }
        let flush_state = state.clone();
        let flush =
            tokio::spawn(
                async move { crate::departures::flush_pending_leaves(&flush_state).await },
            );
        tokio::time::timeout(Duration::from_secs(1), async {
            while state.join_delivery.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("leave flush must acquire the join-delivery fence");
        assert!(state.retiring_peer_ids.contains_key(&departed_peer));
        assert!(state.transport.is_current_session(&stalled_session));
        tokio::time::timeout(
            Duration::from_millis(100),
            crate::flush_join_batches(&state),
        )
        .await
        .expect("join tick must skip a held retirement fence")
        .unwrap();

        let mut subscribe = NetWriter::new();
        subscribe.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe { ids: vec![42] }
            .serialize(&mut subscribe)
            .unwrap();
        stalled
            .send(channels::REGISTRY_CONTROL, subscribe.as_slice(), true)
            .await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state.message_subscriptions.contains_key(&stalled_peer) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ordinary ingress must progress during retirement");
        let mut newcomer = Client::connect_pending(&state, "join-during-barrier").await;
        // Keep refreshing liveness while deliberately withholding every ACK.
        let socket = stalled.socket;
        let pings = tokio::spawn(async move {
            loop {
                if socket
                    .send(&[PacketProperty::Ping as u8, 0, 0])
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::time::timeout(
            crate::departures::LEAVE_BARRIER_TIMEOUT + Duration::from_secs(2),
            flush,
        )
        .await
        .expect("a pinging non-ACKing recipient must not stall retirement indefinitely")
        .unwrap();
        pings.abort();
        let _ = pings.await;
        assert!(!state.transport.is_current_session(&stalled_session));
        assert!(state.transport.reliable_idle(&stalled_session));
        assert!(!state.retiring_peer_ids.contains_key(&departed_peer));
        newcomer
            .receive(|channel, _| channel == channels::META_DATA)
            .await;
        wait_for_disconnect_cleanups(&state).await;
        assert!(!state.authenticated_peers.contains_key(&stalled_peer));
        state.shutdown().await.unwrap();
        let _ = shutdown.send(());
    }
}

#[tokio::test]
async fn unchanged_voice_recipients_preserve_queued_configuration() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let _sender = Client::connect(&state, "same-config-sender").await;
    let _recipient = Client::connect(&state, "same-config-recipient").await;
    let (sender, _) = session_for_uuid(&state, "same-config-sender");
    let (recipient, _) = session_for_uuid(&state, "same-config-recipient");
    crate::install_voice_recipients(&state, sender, vec![recipient]);
    let configured = state.voice_recipient_sessions.get(&sender).unwrap().clone();
    crate::install_voice_recipients(&state, sender, vec![recipient]);
    assert!(Arc::ptr_eq(
        &configured,
        &state.voice_recipient_sessions.get(&sender).unwrap()
    ));
    assert_eq!(
        state.voice_recipients.get(&sender).unwrap().as_slice(),
        [recipient]
    );
    // A real change must still invalidate old queued audio.
    crate::install_voice_recipients(&state, sender, vec![]);
    assert!(!Arc::ptr_eq(
        &configured,
        &state.voice_recipient_sessions.get(&sender).unwrap()
    ));
    assert!(state.voice_recipients.get(&sender).unwrap().is_empty());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn queued_old_control_event_cannot_mutate_reused_peer_id() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut old_client = Client::connect(&state, "old-control-session").await;
    let (old_peer, old_session) = session_for_uuid(&state, "old-control-session");
    let stale = registry_subscribe_event(old_peer, old_session.clone());

    request_disconnect(&state, &old_session, "test disconnect")
        .await
        .unwrap();
    old_client.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&old_peer));
    wait_for_peer_id_recycle(&state, old_peer).await;

    let _replacement = Client::connect(&state, "replacement-session").await;
    let (replacement_peer, replacement_session) = session_for_uuid(&state, "replacement-session");
    assert_eq!(
        replacement_peer, old_peer,
        "the transport should recycle the old id"
    );
    assert!(!old_session.same_connection(&replacement_session));

    // Represents an event queued before disconnect whose worker starts only
    // after the replacement has authenticated.
    crate::handle_event(&state, stale).await.unwrap();
    assert!(!state.message_subscriptions.contains_key(&replacement_peer));

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn active_old_control_lease_delays_cleanup_and_id_reuse() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut old_client = Client::connect(&state, "leased-old-session").await;
    let (old_peer, old_session) = session_for_uuid(&state, "leased-old-session");
    let event = registry_subscribe_event(old_peer, old_session.clone());
    let ServerEvent::Message {
        payload,
        channel,
        delivery,
        ..
    } = event
    else {
        unreachable!()
    };

    let (started_tx, started_rx) = oneshot::channel();
    let (resume_tx, resume_rx) = oneshot::channel();
    let handler_state = state.clone();
    let handler_session = old_session.clone();
    let handler = tokio::spawn(async move {
        let _lease = handler_session.try_read_lease().expect("session is live");
        started_tx.send(()).unwrap();
        resume_rx.await.unwrap();
        crate::handle_message(
            &handler_state,
            old_peer,
            Some(&handler_session),
            channel,
            delivery,
            payload,
        )
        .await
        .unwrap();
    });
    started_rx.await.unwrap();

    request_disconnect(&state, &old_session, "test disconnect")
        .await
        .unwrap();
    old_client.receive_disconnect().await;
    assert!(state.authenticated_peers.contains_key(&old_peer));

    let mut replacement = Client::connect(&state, "while-old-handler-paused").await;
    let (replacement_peer, _) = session_for_uuid(&state, "while-old-handler-paused");
    assert_ne!(
        replacement_peer, old_peer,
        "old id must stay retired while leased"
    );

    resume_tx.send(()).unwrap();
    handler.await.unwrap();
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&old_peer));
    assert!(!state.message_subscriptions.contains_key(&old_peer));
    receive_leave_for(&mut replacement, old_peer).await;
    wait_for_peer_id_recycle(&state, old_peer).await;

    let _next = Client::connect(&state, "after-old-handler-drained").await;
    let (recycled_peer, _) = session_for_uuid(&state, "after-old-handler-drained");
    assert_eq!(recycled_peer, old_peer);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn self_disconnect_defers_drain_until_current_lease_returns() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let mut client = Client::connect(&state, "self-disconnecting-session").await;
    let (peer, session) = session_for_uuid(&state, "self-disconnecting-session");
    let handler_state = state.clone();
    let handler_session = session.clone();
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::spawn(async move {
            let _lease = handler_session.try_read_lease().expect("session is live");
            request_disconnect(&handler_state, &handler_session, "self disconnect")
                .await
                .unwrap();
        }),
    )
    .await
    .expect("self disconnect must not wait on its own lease")
    .unwrap();
    client.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&peer));
    wait_for_peer_id_recycle(&state, peer).await;

    let _replacement = Client::connect(&state, "self-disconnect-replacement").await;
    let (replacement_peer, _) = session_for_uuid(&state, "self-disconnect-replacement");
    assert_eq!(replacement_peer, peer);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn client_packets_verify_snapshot_gate_queries_mutes_and_live_permission_updates() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    state.permissions.add_user_to_group("staff", "moderator");
    let mut ordinary = Client::connect(&state, "ordinary").await;
    let mut staff = Client::connect(&state, "staff").await;
    let ordinary_id = peer_by_uuid(&state, "ordinary").unwrap();
    ordinary
        .admin(AdminRequestMode::GetPermissions, |_| {})
        .await;
    let denial = ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::Message))
        .await;
    assert_eq!(
        NetReader::new(&denial[1..]).get_string().unwrap(),
        "No permission: basis.permissions.view"
    );
    staff.admin(AdminRequestMode::GetPermissions, |_| {}).await;
    let snapshot = staff
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::GetPermissions))
        .await;
    assert_eq!(NetReader::new(&snapshot[1..]).get_i32().unwrap(), 3);
    staff
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(peer_by_uuid(&state, "staff").unwrap());
            w.put_u8(1);
            w.put_string("MODERATOR").unwrap();
        })
        .await;
    let query = staff
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&query[1..]);
    reader.get_u16().unwrap();
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "MODERATOR");
    assert!(reader.get_bool().unwrap() && reader.get_bool().unwrap());
    staff
        .admin(AdminRequestMode::SetVoiceMute, |w| {
            w.put_string("ordinary").unwrap();
            w.put_bool(true);
        })
        .await;
    let mute = ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::MuteStateApply))
        .await;
    assert_eq!(mute, vec![85, 1, 0]);
    staff
        .admin(AdminRequestMode::EnableAnnounceMode, |w| {
            w.put_u16(ordinary_id)
        })
        .await;
    ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::EnableAnnounceMode))
        .await;
    ordinary
        .send(channels::SHOUT_VOICE, &[0xaa, 0xbb], false)
        .await;
    assert!(tokio::time::timeout(
        Duration::from_millis(150),
        staff.receive_inner(|c, _| c == channels::SHOUT_VOICE)
    )
    .await
    .is_err());
    staff
        .admin(AdminRequestMode::SetVoiceMute, |w| {
            w.put_string("ordinary").unwrap();
            w.put_bool(false);
        })
        .await;
    ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::MuteStateApply))
        .await;
    ordinary
        .send(channels::SHOUT_VOICE, &[0xaa, 0xbb], false)
        .await;
    let audio = staff.receive(|c, _| c == channels::SHOUT_VOICE).await;
    assert_eq!(
        audio,
        [ordinary_id.to_le_bytes().as_slice(), &[0xaa, 0xbb]].concat()
    );
    state.permissions.add_user_to_group("ordinary", "moderator");
    let metadata = ordinary.receive(|c, _| c == channels::META_DATA).await;
    let mut reader = NetReader::new(&metadata);
    ClientMetaDataMessage::deserialize(&mut reader).unwrap();
    for _ in 0..5 {
        reader.get_i32().unwrap();
    }
    let bits = reader.get_bytes_with_length().unwrap();
    assert_ne!(
        bits[3] & (1 << 1),
        0,
        "live refresh should grant the permissions.view bit"
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn permission_queries_allow_self_and_require_view_for_other_users() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    state.permissions.add_user_to_group("staff", "moderator");
    state
        .permissions
        .add_user_to_group("staff-query", "moderator");
    let mut ordinary = Client::connect(&state, "ordinary-query").await;
    let mut staff = Client::connect(&state, "staff-query").await;
    let ordinary_id = peer_by_uuid(&state, "ordinary-query").unwrap();
    let staff_id = peer_by_uuid(&state, "staff-query").unwrap();

    ordinary
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(staff_id);
            w.put_u8(1);
            w.put_string("moderator").unwrap();
        })
        .await;
    let denied = ordinary
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&denied[1..]);
    assert_eq!(reader.get_u16().unwrap(), staff_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "moderator");
    assert!(!reader.get_bool().unwrap());
    assert!(!reader.get_bool().unwrap());

    state
        .permissions
        .add_user_to_group("ordinary-query", "self-check");
    ordinary
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(ordinary_id);
            w.put_u8(1);
            w.put_string("self-check").unwrap();
        })
        .await;
    let self_result = ordinary
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&self_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), ordinary_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "self-check");
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    // Duplicate online UUID spellings still resolve to one authenticated identity.
    let canonical_uuid = "550E8400-E29B-41D4-A716-446655440000";
    let compact_alias = "550E8400E29B41D4A716446655440000";
    let mut canonical = Client::connect(&state, canonical_uuid).await;
    let _alias = Client::connect(&state, compact_alias).await;
    let alias_id = peer_by_uuid(&state, compact_alias).unwrap();
    state
        .permissions
        .add_user_to_group(compact_alias, "alias-self");
    canonical
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(alias_id);
            w.put_u8(1);
            w.put_string("alias-self").unwrap();
        })
        .await;
    let alias_result = canonical
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&alias_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), alias_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "alias-self");
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    state.permissions.add_user_node(
        "ordinary-query",
        basis_server_permissions::nodes::PROTECTION,
    );
    staff
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(ordinary_id);
            w.put_u8(0);
            w.put_string(basis_server_permissions::nodes::PROTECTION)
                .unwrap();
        })
        .await;
    let admin_result = staff
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&admin_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), ordinary_id);
    assert_eq!(reader.get_u8().unwrap(), 0);
    assert_eq!(
        reader.get_string().unwrap(),
        basis_server_permissions::nodes::PROTECTION
    );
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

fn client_did(key: &SigningKey) -> String {
    let mut multicodec = [0u8; 34];
    multicodec[0] = 0xed;
    multicodec[1] = 0x01;
    multicodec[2..].copy_from_slice(&key.verifying_key().to_bytes());
    format!("did:key:z{}", bs58::encode(multicodec).into_string())
}

async fn storage_set(client: &mut Client, id: u16) -> StorageStatus {
    let mut request = NetWriter::new();
    request.put_u8(storage::StorageOp::Set as u8);
    request.put_u16(id);
    request.put_bytes_with_length(b"wire-test").unwrap();
    request.put_bytes_with_length(b"proof").unwrap();
    request.put_bytes_with_length(b"value").unwrap();
    client
        .send(channels::STORAGE, request.as_slice(), true)
        .await;
    let payload = client
        .receive(|channel, _| channel == channels::STORAGE)
        .await;
    let mut reply = NetReader::new(&payload);
    assert_eq!(reply.get_u8().unwrap(), storage::StorageOp::Set as u8);
    assert_eq!(reply.get_u16().unwrap(), id);
    match reply.get_u8().unwrap() {
        0 => StorageStatus::Ok,
        1 => StorageStatus::NotFound,
        2 => StorageStatus::Denied,
        status => panic!("unexpected storage status {status}"),
    }
}

#[tokio::test]
async fn custom_storage_startup_dispatches_only_authorized_requests() {
    use basis_server_storage::backend::StorageFuture;

    struct RecordedRequest {
        owner: String,
        request: storage::StorageRequest,
        per_player: usize,
        total: usize,
    }

    #[derive(Default)]
    struct RecordingBackend {
        calls: Mutex<Vec<RecordedRequest>>,
    }

    impl PlayerStorageBackend for RecordingBackend {
        fn execute<'a>(
            &'a self,
            owner: &'a str,
            request: storage::StorageRequest,
            per_player: usize,
            total: usize,
        ) -> StorageFuture<'a> {
            Box::pin(async move {
                let reply = StorageReply {
                    op: request.op,
                    id: request.id,
                    status: StorageStatus::Ok,
                    used: 0,
                    limit: per_player as i32,
                    value: Vec::new(),
                    keys: Vec::new(),
                };
                self.calls.lock().push(RecordedRequest {
                    owner: owner.into(),
                    request,
                    per_player,
                    total,
                });
                reply
            })
        }
    }

    let backend = Arc::new(RecordingBackend::default());
    let mut registry = StorageBackendRegistry::new();
    let factory_backend = backend.clone();
    registry
        .register("recording", move |_| {
            let backend = factory_backend.clone();
            async move { Ok(backend as Arc<dyn PlayerStorageBackend>) }
        })
        .unwrap();
    let config = ServerConfig {
        has_file_support: false,
        use_auth: false,
        use_auth_identity: false,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        set_port: 0,
        storage_enabled: true,
        storage_backend: "recording".into(),
        storage_max_bytes_per_player: 2048,
        storage_max_total_megabytes: 3,
        ..ServerConfig::default()
    };
    let dir = std::env::temp_dir().join(format!("basis-custom-storage-{}", uuid::Uuid::new_v4()));
    let (state, shutdown) = ServerState::start_with_storage_registry(config, &dir, registry)
        .await
        .unwrap();
    assert!(state.player_storage.is_some());

    let claimed_key = SigningKey::from_bytes(&[121; 32]);
    let mut claimed = Client::connect(&state, &client_did(&claimed_key)).await;
    assert_eq!(storage_set(&mut claimed, 1).await, StorageStatus::Denied);
    assert!(backend.calls.lock().is_empty());

    state.config.write().use_auth_identity = true;
    state.refresh_runtime_config_live().await;
    assert_eq!(storage_set(&mut claimed, 2).await, StorageStatus::Denied);
    assert!(backend.calls.lock().is_empty());

    let verified_key = SigningKey::from_bytes(&[122; 32]);
    let verified_did = client_did(&verified_key);
    let mut verified = Client::connect_pending(&state, &verified_did).await;
    verified.answer_identity(&verified_key).await;
    verified
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert_eq!(storage_set(&mut verified, 3).await, StorageStatus::Ok);
    {
        let calls = backend.calls.lock();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(call.owner, verified_did);
        assert_eq!(call.request.op, storage::StorageOp::Set);
        assert_eq!(call.request.id, 3);
        assert_eq!(call.request.scope, "wire-test");
        assert_eq!(call.request.key, "proof");
        assert_eq!(call.request.value, b"value");
        assert_eq!(call.per_player, 2048);
        assert_eq!(call.total, 3 * 1024 * 1024);
    }

    state
        .permissions
        .add_user_node(&verified_did, "-basis.storage.use");
    assert_eq!(storage_set(&mut verified, 4).await, StorageStatus::Denied);
    assert_eq!(backend.calls.lock().len(), 1);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn storage_authorization_is_bound_to_identity_proof_at_admission() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let claimed_key = SigningKey::from_bytes(&[119; 32]);
    let claimed_did = client_did(&claimed_key);
    let mut claimed = Client::connect(&state, &claimed_did).await;

    assert_eq!(storage_set(&mut claimed, 1).await, StorageStatus::Denied);
    state
        .config
        .write()
        .set_field("UseAuthIdentity", "true")
        .unwrap();
    state.refresh_runtime_config_live().await;
    assert_eq!(storage_set(&mut claimed, 2).await, StorageStatus::Denied);

    let verified_key = SigningKey::from_bytes(&[120; 32]);
    let verified_did = client_did(&verified_key);
    let mut verified = Client::connect_pending(&state, &verified_did).await;
    verified.answer_identity(&verified_key).await;
    verified
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert_eq!(storage_set(&mut verified, 3).await, StorageStatus::Ok);

    // Recoverable headers get a correlated error rather than timing out. The
    // same malformed body must not bypass proof checks on the unverified peer.
    for (client, expected) in [
        (&mut claimed, StorageStatus::Denied),
        (&mut verified, StorageStatus::Invalid),
    ] {
        let mut valid_body = NetWriter::new();
        valid_body.put_bytes_with_length(b"wire-test").unwrap();
        valid_body.put_bytes_with_length(b"proof").unwrap();
        valid_body.put_bytes_with_length(b"value").unwrap();
        let mut trailing = valid_body.into_vec();
        trailing.push(0);
        for (index, body) in [vec![], vec![0, 0], trailing].into_iter().enumerate() {
            let id = 20 + index as u16;
            let mut request = vec![storage::StorageOp::Set as u8];
            request.extend(id.to_le_bytes());
            request.extend(body);
            client.send(channels::STORAGE, &request, true).await;
            let payload = client
                .receive(|channel, _| channel == channels::STORAGE)
                .await;
            let mut reader = NetReader::new(&payload);
            assert_eq!(reader.get_u8().unwrap(), storage::StorageOp::Set as u8);
            assert_eq!(reader.get_u16().unwrap(), id);
            assert_eq!(reader.get_u8().unwrap(), expected as u8);
        }
    }
    let StorageAdminReply::Inspection { record, .. } = state
        .storage_admin(StorageAdminAction::Inspect(verified_did))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(record.scopes.len(), 1);
    assert_eq!(record.scopes["wire-test"]["proof"], 5);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn admission_capacity_preserves_large_batches_and_releases_ip_and_global_slots() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let first = "127.0.0.1".parse().unwrap();
    let second = "127.0.0.2".parse().unwrap();
    let mut slots = (0..2000)
        .map(|_| reserve_admission(&state, first).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS - 2000
    );
    for _ in 2000..MAX_PENDING_PER_IP {
        slots.push(reserve_admission(&state, first).unwrap());
    }
    assert!(reserve_admission(&state, first).is_none());
    assert!(reserve_admission(&state, "::ffff:127.0.0.1".parse().unwrap()).is_none());
    for _ in 0..MAX_PENDING_PER_IP {
        slots.push(reserve_admission(&state, second).unwrap());
    }
    assert!(reserve_admission(&state, "127.0.0.3".parse().unwrap()).is_none());
    drop(slots);
    assert!(state.admissions_per_ip.lock().is_empty());
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    assert!(reserve_admission(&state, first).is_some());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn password_rejection_creates_no_challenge_and_valid_identity_keeps_wire_flow() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let key = SigningKey::from_bytes(&[91; 32]);
    let did = client_did(&key);
    {
        let mut config = state.config.write();
        // Keep the upstream compatibility credential explicit in this test;
        // ServerConfig defaults no longer enable it implicitly.
        config.password = "default_password".to_owned();
        config.use_auth = true;
        config.use_auth_identity = true;
    }
    for auth in [&b""[..], &b"wrong_password"[..]] {
        let mut rejected = Client::connect_pending_with_auth(&state, &did, auth).await;
        rejected.receive_disconnect().await;
        assert!(state.pending_identity.is_empty());
        assert_eq!(state.transport.connected_peers_count(), 0);
        assert_eq!(
            state.admission_slots.available_permits(),
            MAX_PENDING_ADMISSIONS
        );
    }
    for (version, application) in [
        (SERVER_VERSION - 1, None),
        (SERVER_VERSION, Some(("wrong-company", "wrong-product"))),
    ] {
        let mut rejected = Client::connect_pending_with_contract(
            &state,
            &did,
            b"default_password",
            version,
            application,
        )
        .await;
        rejected.receive_disconnect().await;
        assert!(state.pending_identity.is_empty());
        assert_eq!(state.transport.connected_peers_count(), 0);
    }
    let mut valid = Client::connect_pending_with_auth(&state, &did, b"default_password").await;
    let challenge = valid.answer_identity(&key).await;
    assert!(challenge.len() > 32);
    valid
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(peer_by_uuid(&state, &did).is_some());
    assert!(state.pending_identity.is_empty());
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn pending_capacity_rejection_is_clean_and_timeout_allows_reconnect() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let key = SigningKey::from_bytes(&[92; 32]);
    let did = client_did(&key);
    {
        let mut config = state.config.write();
        config.use_auth_identity = true;
        config.auth_validation_time_out_miliseconds = 50;
    }
    let reserved = state
        .admission_slots
        .clone()
        .acquire_many_owned(MAX_PENDING_ADMISSIONS as u32)
        .await
        .unwrap();
    let mut rejected = Client::connect_pending(&state, &did).await;
    let rejection = rejected.receive_disconnect().await;
    let mut reader = NetReader::new(&rejection[9..]);
    assert_eq!(reader.get_u32().unwrap(), channels::REJECT_MAGIC);
    assert_eq!(reader.get_u8().unwrap(), channels::REJECT_KIND_SERVER_FULL);
    assert!(state.pending_identity.is_empty());
    assert_eq!(state.transport.connected_peers_count(), 0);
    drop(reserved);
    let mut silent = Client::connect_pending(&state, &did).await;
    silent.receive_identity_challenge().await;
    silent.receive_disconnect().await;
    // Timeout cancellation releases its capacity even without another raw packet.
    assert!(state.pending_identity.is_empty());
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    state.config.write().auth_validation_time_out_miliseconds = 5000;
    let mut reconnected = Client::connect_pending(&state, &did).await;
    reconnected.answer_identity(&key).await;
    reconnected
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(peer_by_uuid(&state, &did).is_some());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn shutdown_cancels_and_joins_pending_identity_timers() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    state.config.write().use_auth_identity = true;
    state.config.write().auth_validation_time_out_miliseconds = 60_000;
    let key = SigningKey::from_bytes(&[94; 32]);
    let did = client_did(&key);
    let mut pending = Client::connect_pending(&state, &did).await;
    pending.receive_identity_challenge().await;
    assert_eq!(state.pending_identity.len(), 1);
    assert_eq!(state.transport.connected_peers_count(), 1);
    assert_eq!(state.identity_timer_tasks.lock().len(), 1);

    state.shutdown().await.unwrap();
    assert!(state.pending_identity.is_empty());
    assert_eq!(state.transport.connected_peers_count(), 0);
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    assert!(state.identity_timer_tasks.lock().is_empty());
    assert!(state.disconnect_tasks.lock().is_empty());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(state.disconnect_tasks.lock().is_empty());
    let _ = shutdown.send(());
}

#[tokio::test]
async fn legitimate_identity_batch_completes_and_releases_capacity() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    state.config.write().use_auth_identity = true;
    let key = SigningKey::from_bytes(&[93; 32]);
    let did = client_did(&key);
    let mut clients = Vec::new();
    for _ in 0..64 {
        let mut client = Client::connect_pending(&state, &did).await;
        let challenge = client.receive_identity_challenge().await;
        clients.push((client, challenge));
    }
    assert_eq!(state.pending_identity.len(), 64);
    for (client, challenge) in &mut clients {
        client
            .send_identity_response(key.sign(challenge).to_bytes().to_vec())
            .await;
    }
    for (client, _) in &mut clients {
        client
            .receive(|channel, _| channel == channels::META_DATA)
            .await;
    }
    assert_eq!(state.player_count(), 64);
    assert!(state.pending_identity.is_empty());
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn authenticated_peer_limit_is_rechecked_after_pending_identity_verification() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    {
        let mut config = state.config.write();
        config.use_auth_identity = true;
        config.peer_limit = 1;
    }
    let key = SigningKey::from_bytes(&[94; 32]);
    let did = client_did(&key);
    let mut first = Client::connect_pending(&state, &did).await;
    let first_challenge = first.receive_identity_challenge().await;
    let mut second = Client::connect_pending(&state, &did).await;
    let second_challenge = second.receive_identity_challenge().await;
    assert_eq!(state.pending_identity.len(), 2);
    first
        .send_identity_response(key.sign(&first_challenge).to_bytes().to_vec())
        .await;
    first
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    second
        .send_identity_response(key.sign(&second_challenge).to_bytes().to_vec())
        .await;
    second.receive_disconnect().await;
    assert_eq!(state.player_count(), 1);
    assert!(state.pending_identity.is_empty());
    assert_eq!(
        state.admission_slots.available_permits(),
        MAX_PENDING_ADMISSIONS
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn identity_admission_rejects_spoofed_rejoin_and_editor_claims_and_replay() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let captured_key = SigningKey::from_bytes(&[31; 32]);
    let captured_did = client_did(&captured_key);
    let editor_key = SigningKey::from_bytes(&[47; 32]);
    let editor_did = client_did(&editor_key);
    let attacker_key = SigningKey::from_bytes(&[63; 32]);
    {
        let mut config = state.config.write();
        config.use_auth_identity = true;
        config.basis_user_restriction_mode =
            basis_protocol::config::BasisUserRestrictionMode::RejoinOnly;
    }
    state
        .admin_runtime
        .rejoin_population
        .write()
        .insert(captured_did.clone());
    state.permissions.add_user_node(
        &editor_did,
        basis_protocol::permissions::nodes::CONFIGURATION_EDITOR,
    );

    let mut spoof = Client::connect_pending(&state, &captured_did).await;
    let first_challenge = spoof.receive_identity_challenge().await;
    let replayable_signature = captured_key.sign(&first_challenge).to_bytes().to_vec();
    spoof
        .send_identity_response(attacker_key.sign(&first_challenge).to_bytes().to_vec())
        .await;
    spoof.receive_disconnect().await;

    let mut replay = Client::connect_pending(&state, &captured_did).await;
    let second_challenge = replay.receive_identity_challenge().await;
    assert_ne!(first_challenge, second_challenge);
    replay.send_identity_response(replayable_signature).await;
    replay.receive_disconnect().await;

    let mut legitimate = Client::connect_pending(&state, &captured_did).await;
    legitimate.answer_identity(&captured_key).await;
    legitimate
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(peer_by_uuid(&state, &captured_did).is_some());

    let mut editor_spoof = Client::connect_pending(&state, &editor_did).await;
    let editor_challenge = editor_spoof.receive_identity_challenge().await;
    editor_spoof
        .send_identity_response(attacker_key.sign(&editor_challenge).to_bytes().to_vec())
        .await;
    editor_spoof.receive_disconnect().await;
    assert!(peer_by_uuid(&state, &editor_did).is_none());

    let mut malformed = Client::connect_pending(&state, &editor_did).await;
    malformed.receive_identity_challenge().await;
    malformed.send_raw_identity(&[0xff]).await;
    malformed.receive_disconnect().await;
    assert!(peer_by_uuid(&state, &editor_did).is_none());

    state.config.write().use_auth_identity = false;
    let mut unauthenticated_editor = Client::connect_pending(&state, &editor_did).await;
    unauthenticated_editor.receive_disconnect().await;
    assert!(peer_by_uuid(&state, &editor_did).is_none());

    {
        let mut config = state.config.write();
        config.use_auth_identity = true;
        config.auth_validation_time_out_miliseconds = 50;
    }
    let mut silent = Client::connect_pending(&state, &captured_did).await;
    silent.receive_disconnect().await;
    assert_eq!(
        state
            .authenticated_peers
            .iter()
            .filter(|peer| peer.metadata.player_uuid == captured_did)
            .count(),
        1
    );

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn saturated_ordered_lane_does_not_block_other_control_or_disconnects() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    let _saturated = Client::connect(&state, "saturated-control").await;
    let _other = Client::connect(&state, "independent-control").await;
    let mut leaving = Client::connect(&state, "independent-disconnect").await;
    let (a, a_session) = session_for_uuid(&state, "saturated-control");
    let (b, b_session) = session_for_uuid(&state, "independent-control");
    let (c, c_session) = session_for_uuid(&state, "independent-disconnect");
    let release = Arc::new(tokio::sync::Notify::new());
    let a_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (progress, mut observed) = mpsc::unbounded_channel();
    let (events, receiver) = mpsc::channel(8);
    let (ordered, ordered_receiver) = mpsc::channel(crate::MAX_PENDING_ORDERED_EVENTS);
    let (_critical, critical_receiver) = mpsc::channel(crate::MAX_CRITICAL_ORDERED_EVENTS);
    let (stop, stopping) = oneshot::channel();
    let handler_release = release.clone();
    let handler_calls = a_calls.clone();
    // Exercise the production event receiver/scheduler with real connected sessions.
    // Only the handler is injected, so the first session can be paused deterministically.
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        receiver,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let calls = handler_calls.clone();
            let progress = progress.clone();
            async move {
                match &event {
                    ServerEvent::Message { peer, session, .. }
                        if *peer == a && calls.fetch_add(1, Ordering::Relaxed) == 0 =>
                    {
                        let _lease = session.try_read_lease().expect("first handler is live");
                        progress.send("blocked").unwrap();
                        release.notified().await;
                        return Ok(());
                    }
                    ServerEvent::PeerDisconnected { peer, session, .. } if *peer == c => {
                        // This supplied lifecycle event initiates actual transport retirement
                        // and deferred core cleanup, as an internal disconnect request does.
                        request_disconnect(&state, session, "independent disconnect").await?;
                        progress.send("disconnect").unwrap();
                        return Ok(());
                    }
                    _ => {}
                }
                let other_control =
                    matches!(&event, ServerEvent::Message { peer, .. } if *peer == b);
                crate::handle_event(&state, event).await?;
                if other_control {
                    progress.send("control").unwrap();
                }
                Ok(())
            }
        },
    ));
    ordered
        .send(registry_subscribe_event(a, a_session.clone()).into())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), observed.recv())
            .await
            .unwrap(),
        Some("blocked")
    );
    // Keep this injected lane within the same 128-event admission bound as transport.
    // Pre-ACK overload and retry behavior are covered at the transport boundary.
    for _ in 0..crate::MAX_PENDING_ORDERED_PER_LANE - 1 {
        ordered
            .send(registry_subscribe_event(a, a_session.clone()).into())
            .await
            .unwrap();
    }
    ordered
        .send(registry_subscribe_event(b, b_session.clone()).into())
        .await
        .unwrap();
    events
        .send(ServerEvent::PeerDisconnected {
            peer: c,
            session: c_session,
            reason: DisconnectReason::Remote,
        })
        .await
        .unwrap();
    let mut signals = Vec::new();
    for _ in 0..2 {
        signals.push(
            tokio::time::timeout(Duration::from_secs(3), observed.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    signals.sort_unstable();
    assert_eq!(signals, ["control", "disconnect"]);
    assert!(state.message_subscriptions.contains_key(&b));
    assert!(state.transport.is_current_session(&a_session));
    assert_eq!(a_calls.load(Ordering::Relaxed), 1);
    // A's first handler remains blocked while B and C progress independently.
    assert!(state.authenticated_peers.contains_key(&a));
    leaving.receive_disconnect().await;
    release.notify_one();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    assert!(state.transport.is_current_session(&a_session));
    assert_eq!(
        a_calls.load(Ordering::Relaxed),
        crate::MAX_PENDING_ORDERED_PER_LANE
    );
    assert!(!state.authenticated_peers.contains_key(&c));
    assert!(state.transport.is_current_session(&b_session));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn saturated_ordinary_handlers_do_not_block_transport_lifecycle_cleanup() {
    let (mut state, shutdown, _) = super::tests::test_server(false).await;
    let (transport, transport_events) =
        basis_transport::TransportHandle::bind_with_statistics_options(
            std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
            true,
            true,
        )
        .await
        .unwrap();
    let (ordered_receiver, critical_receiver) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let lifecycle_receivers = transport.enable_lifecycle_event_queues(256, 256).unwrap();
    state.transport = transport.clone();

    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let (events, event_receiver) = mpsc::channel(worker_limit);
    let (stop, stopping) = oneshot::channel();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (disconnected_tx, mut disconnected_rx) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        event_receiver,
        ordered_receiver,
        critical_receiver,
        lifecycle_receivers,
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let blocked = blocked_tx.clone();
            let disconnected = disconnected_tx.clone();
            async move {
                if matches!(&event, ServerEvent::NetworkError(_)) {
                    blocked.send(()).unwrap();
                    release.notified().await;
                    return Ok(());
                }
                let was_disconnect = matches!(&event, ServerEvent::PeerDisconnected { .. });
                crate::handle_event(&state, event).await?;
                if was_disconnect {
                    disconnected.send(()).unwrap();
                }
                Ok(())
            }
        },
    ));

    // ConnectionRequest carries ReadyMessage on the lifecycle queue, so the real UDP
    // handshake can finish even after every ordinary handler slot is held below.
    let mut client = Client::connect(&state, "lifecycle-under-load").await;
    let (peer, session) = session_for_uuid(&state, "lifecycle-under-load");
    state
        .ownership
        .switch_ownership("lifecycle-cleanup-object", peer);
    assert!(state
        .ownership
        .all()
        .iter()
        .any(|item| item.player_id == peer));

    for _ in 0..worker_limit {
        events
            .send(ServerEvent::NetworkError("hold ordinary handler".into()))
            .await
            .unwrap();
    }
    for _ in 0..worker_limit {
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("ordinary handler started")
            .expect("ordinary handler signal");
    }

    let _late_client = Client::connect(&state, "lifecycle-connected-under-load").await;
    let (late_peer, _) = session_for_uuid(&state, "lifecycle-connected-under-load");
    assert!(state.authenticated_peers.contains_key(&late_peer));

    client.disconnect().await;
    tokio::time::timeout(Duration::from_secs(3), disconnected_rx.recv())
        .await
        .expect("lifecycle handler must run while ordinary workers are blocked")
        .expect("disconnect lifecycle progress signal");
    assert!(!state.transport.is_current_session(&session));
    assert!(!state.authenticated_peers.contains_key(&peer));
    assert!(!state
        .ownership
        .all()
        .iter()
        .any(|ownership| ownership.player_id == peer));
    assert_eq!(blocked_rx.len(), 0, "ordinary handlers remain held");

    release.notify_waiters();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    drop(transport_events);
}

#[tokio::test]
async fn held_disconnect_leases_do_not_block_new_connections_or_reuse_peer_ids_early() {
    let (mut state, shutdown, _) = super::tests::test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_events, critical_events) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let lifecycle_events = transport.enable_lifecycle_event_queues(256, 256).unwrap();
    state.transport = transport.clone();
    replace_leave_worker(&state).await;

    let (disconnect_started_tx, mut disconnect_started_rx) = mpsc::unbounded_channel();
    let (disconnect_done_tx, mut disconnect_done_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_events,
        critical_events,
        lifecycle_events,
        stopping,
        move |state, event| {
            let started = disconnect_started_tx.clone();
            let done = disconnect_done_tx.clone();
            async move {
                let peer = match &event {
                    ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                    _ => None,
                };
                if let Some(peer) = peer {
                    started.send(peer).unwrap();
                }
                crate::handle_event(&state, event).await?;
                if let Some(peer) = peer {
                    done.send(peer).unwrap();
                }
                Ok(())
            }
        },
    ));

    let mut first = Client::connect(&state, "held-disconnect-lease-a").await;
    let mut second = Client::connect(&state, "held-disconnect-lease-b").await;
    let (first_peer, first_session) = session_for_uuid(&state, "held-disconnect-lease-a");
    let (second_peer, second_session) = session_for_uuid(&state, "held-disconnect-lease-b");
    let first_lease = first_session
        .try_read_lease()
        .expect("first authenticated session is live");
    let second_lease = second_session
        .try_read_lease()
        .expect("second authenticated session is live");

    first.disconnect().await;
    second.disconnect().await;
    let mut started = vec![
        tokio::time::timeout(Duration::from_secs(3), disconnect_started_rx.recv())
            .await
            .expect("first disconnect handler entered")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), disconnect_started_rx.recv())
            .await
            .expect("second disconnect handler entered")
            .unwrap(),
    ];
    started.sort_unstable();
    assert_eq!(started, [first_peer, second_peer]);
    tokio::time::timeout(Duration::from_secs(3), async {
        while transport.is_current_session(&first_session)
            || transport.is_current_session(&second_session)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transport must retire both sessions");
    assert!(state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    // Disconnect cleanup waits on each held lease; connection admission uses its
    // separate lifecycle workers and can authenticate another real UDP client.
    let mut third = Client::connect(&state, "held-disconnect-lease-c").await;
    let (third_peer, _) = session_for_uuid(&state, "held-disconnect-lease-c");
    assert_ne!(third_peer, first_peer);
    assert_ne!(third_peer, second_peer);
    assert!(state.authenticated_peers.contains_key(&third_peer));
    assert!(state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    drop(first_lease);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), disconnect_done_rx.recv())
            .await
            .expect("first disconnect cleanup completes after its lease drains")
            .unwrap(),
        first_peer
    );
    assert!(!state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));
    receive_leave_for(&mut third, first_peer).await;
    wait_for_peer_id_recycle(&state, first_peer).await;

    let mut fourth = Client::connect(&state, "held-disconnect-lease-d").await;
    let (fourth_peer, fourth_session) = session_for_uuid(&state, "held-disconnect-lease-d");
    assert_eq!(
        fourth_peer, first_peer,
        "only the drained session ID is reusable"
    );
    assert!(!fourth_session.same_connection(&first_session));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    drop(second_lease);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), disconnect_done_rx.recv())
            .await
            .expect("second disconnect cleanup completes after its lease drains")
            .unwrap(),
        second_peer
    );
    assert!(!state.authenticated_peers.contains_key(&second_peer));
    assert!(state.transport.is_current_session(&fourth_session));
    tokio::join!(
        receive_leave_for(&mut third, second_peer),
        receive_leave_for(&mut fourth, second_peer),
    );
    wait_for_peer_id_recycle(&state, second_peer).await;

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn shutdown_drains_queued_transport_disconnects_after_lifecycle_workers_free() {
    let (mut state, shutdown, _) = super::tests::test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_events, critical_events) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let transport_lifecycle_events = transport.enable_lifecycle_event_queues(16, 16).unwrap();
    let connections = transport_lifecycle_events.connections;
    let mut transport_disconnects = transport_lifecycle_events.disconnects;
    let (lifecycle_sender, lifecycle_events) = mpsc::channel(16);
    let lifecycle_close_probe = lifecycle_sender.clone();
    let (forwarded_disconnect_tx, mut forwarded_disconnect_rx) = mpsc::unbounded_channel();
    let lifecycle_relay = tokio::spawn(async move {
        while let Some(event) = transport_disconnects.recv().await {
            let disconnected_peer = match &event {
                ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                _ => None,
            };
            if lifecycle_sender.send(event).await.is_err() {
                break;
            }
            if let Some(peer) = disconnected_peer {
                let _ = forwarded_disconnect_tx.send(peer);
            }
        }
    });
    state.transport = transport.clone();

    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let handler_release = release.clone();
    let held_peers = Arc::new(Mutex::new(HashSet::new()));
    let handler_held_peers = held_peers.clone();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (cleaned_tx, mut cleaned_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_events,
        critical_events,
        basis_transport::LifecycleEventReceivers {
            connections,
            disconnects: lifecycle_events,
        },
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let held_peers = handler_held_peers.clone();
            let blocked = blocked_tx.clone();
            let cleaned = cleaned_tx.clone();
            async move {
                let held_disconnect = match &event {
                    ServerEvent::PeerDisconnected { peer, .. }
                        if held_peers.lock().contains(peer) =>
                    {
                        Some(*peer)
                    }
                    _ => None,
                };
                if let Some(peer) = held_disconnect {
                    blocked.send(peer).unwrap();
                    release.acquire().await.unwrap().forget();
                }
                let peer = match &event {
                    ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                    _ => None,
                };
                crate::handle_event(&state, event).await?;
                if let Some(peer) = peer {
                    cleaned.send(peer).unwrap();
                }
                Ok(())
            }
        },
    ));

    let mut first = Client::connect(&state, "drain-disconnect-a").await;
    let mut second = Client::connect(&state, "drain-disconnect-b").await;
    let mut queued = Client::connect(&state, "drain-disconnect-c").await;
    let (first_peer, first_session) = session_for_uuid(&state, "drain-disconnect-a");
    let (second_peer, second_session) = session_for_uuid(&state, "drain-disconnect-b");
    let (queued_peer, queued_session) = session_for_uuid(&state, "drain-disconnect-c");
    held_peers.lock().extend([first_peer, second_peer]);

    first.disconnect().await;
    second.disconnect().await;
    let mut held = vec![
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("first lifecycle worker entered its disconnect handler")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("second lifecycle worker entered its disconnect handler")
            .unwrap(),
    ];
    held.sort_unstable();
    assert_eq!(held, [first_peer, second_peer]);

    queued.disconnect().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while transport.is_current_session(&queued_session) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transport must retire the queued disconnect before dispatcher shutdown");
    let mut forwarded_held = vec![
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the first held disconnect")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the second held disconnect")
            .unwrap(),
    ];
    forwarded_held.sort_unstable();
    assert_eq!(forwarded_held, held);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the third disconnect")
            .unwrap(),
        queued_peer,
        "the third disconnect must be buffered at the dispatcher before shutdown"
    );

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), lifecycle_close_probe.closed())
        .await
        .expect("dispatcher must close lifecycle ingress before workers are released");
    release.add_permits(2);
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .expect("shutdown must drain queued disconnect callbacks")
        .unwrap();

    let mut cleaned = vec![
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
    ];
    cleaned.sort_unstable();
    assert_eq!(cleaned, [first_peer, second_peer, queued_peer]);
    assert!(!transport.is_current_session(&first_session));
    assert!(!transport.is_current_session(&second_session));
    assert!(!transport.is_current_session(&queued_session));
    for peer in [first_peer, second_peer, queued_peer] {
        assert!(!state.authenticated_peers.contains_key(&peer));
    }

    wait_for_disconnect_cleanups(&state).await;
    lifecycle_relay.abort();
    let _ = lifecycle_relay.await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn signed_identity_uses_reserved_workers_when_ordinary_workers_are_full() {
    let (state, shutdown, _) = super::tests::test_server(false).await;
    state.config.write().use_auth_identity = true;
    let key = SigningKey::from_bytes(&[117; 32]);
    let did = client_did(&key);
    let mut client = Client::connect_pending(&state, &did).await;
    let challenge = client.receive_identity_challenge().await;
    let (peer, pending) = state
        .pending_identity
        .iter()
        .next()
        .map(|entry| (*entry.key(), entry.value().session.clone()))
        .expect("identity challenge reserves a pending session");

    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let (events, event_receiver) = mpsc::channel(worker_limit);
    let (_ordered, ordered_receiver) = mpsc::channel(crate::MAX_PENDING_ORDERED_EVENTS);
    let (_critical, critical_receiver) = mpsc::channel(crate::MAX_CRITICAL_ORDERED_EVENTS);
    let (stop, stopping) = oneshot::channel();
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        event_receiver,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let started = started_tx.clone();
            async move {
                match event {
                    ServerEvent::NetworkError(_) => {
                        started.send(()).unwrap();
                        release.notified().await;
                        Ok(())
                    }
                    event => crate::handle_event(&state, event).await,
                }
            }
        },
    ));

    for _ in 0..worker_limit {
        events
            .send(ServerEvent::NetworkError("hold ordinary worker".into()))
            .await
            .unwrap();
    }
    for _ in 0..worker_limit {
        tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
            .await
            .expect("ordinary handler started")
            .expect("ordinary worker signal");
    }
    // Queue ordinary ordered work behind the exhausted worker pool. Identity ingress
    // must still reach its reserved handler while this lane waits.
    let mut queued_ordinary = NetWriter::new();
    queued_ordinary.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![42] }
        .serialize(&mut queued_ordinary)
        .unwrap();
    _ordered
        .send(
            ServerEvent::Message {
                peer,
                session: pending.clone(),
                channel: channels::REGISTRY_CONTROL,
                delivery: DeliveryMethod::ReliableOrdered,
                payload: Bytes::from(queued_ordinary.as_slice().to_vec()),
            }
            .into(),
        )
        .await
        .unwrap();

    let mut payload = NetWriter::new();
    DidResponse {
        signature: key.sign(&challenge).to_bytes().to_vec(),
        fragment: "N/A".to_owned(),
    }
    .serialize(&mut payload)
    .unwrap();
    let critical = _critical;
    critical
        .send(
            ServerEvent::Message {
                peer,
                session: pending,
                channel: channels::AUTH_IDENTITY,
                delivery: DeliveryMethod::ReliableOrdered,
                payload: Bytes::from(payload.as_slice().to_vec()),
            }
            .into(),
        )
        .await
        .unwrap();

    client
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(state.authenticated_peers.contains_key(&peer));
    assert!(!state.pending_identity.contains_key(&peer));

    release.notify_waiters();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn replacement_session_releases_old_ordered_admissions_before_new_lane_progress() {
    let (mut state, shutdown, _) = super::tests::test_server(false).await;
    let (transport, legacy_events) =
        basis_transport::TransportHandle::bind_with_statistics_options(
            std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
            true,
            true,
        )
        .await
        .unwrap();
    let (mut ordered_events, _critical_events) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: 3,
            critical_capacity: 1,
            per_lane: 3,
            per_peer: 3,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let mut lifecycle_events = transport.enable_lifecycle_event_queues(16, 16).unwrap();
    state.transport = transport.clone();
    replace_leave_worker(&state).await;

    // Run only connection admission. Ordered envelopes below stay in the explicit
    // lane queues, modeling the dispatcher with no ordinary worker slots available.
    let lifecycle_state = state.clone();
    let (stop_connections, mut stopping_connections) = oneshot::channel();
    let connection_dispatcher = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stopping_connections => break,
                event = lifecycle_events.connections.recv() => match event {
                    Some(event) => crate::handle_event(&lifecycle_state, event).await.unwrap(),
                    None => break,
                }
            }
        }
    });

    // Hold every ordinary permit while accepted OrderedEvents are staged in the
    // production handler queue without starting a lane head.
    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let ordinary_workers = Arc::new(Semaphore::new(worker_limit));
    let mut held_workers = Vec::with_capacity(worker_limit);
    for _ in 0..worker_limit {
        held_workers.push(ordinary_workers.clone().acquire_owned().await.unwrap());
    }
    assert_eq!(ordinary_workers.available_permits(), 0);

    let mut old_client = Client::connect(&state, "ordered-admission-old").await;
    let (peer, old_session) = session_for_uuid(&state, "ordered-admission-old");
    let base = (peer, channels::REGISTRY_CONTROL);
    let mut ordered_queue = crate::OrderedHandlerQueue::<basis_transport::OrderedEvent>::default();
    let mut critical_queue = crate::OrderedHandlerQueue::<basis_transport::OrderedEvent>::default();
    let mut ordered_sessions = HashMap::new();
    let mut next_generation = 1;
    let old_generation = crate::ordered_lane_generation(
        base,
        &old_session,
        &mut next_generation,
        &mut ordered_sessions,
        &mut ordered_queue,
        &mut critical_queue,
    );
    let old_key = (peer, channels::REGISTRY_CONTROL, old_generation);

    for sequence in 0..2u8 {
        old_client
            .send(channels::REGISTRY_CONTROL, &[sequence], true)
            .await;
        let envelope = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
            .await
            .expect("old ordered message admitted before ACK")
            .expect("ordered ingress remains open");
        assert!(envelope.admission.is_some());
        assert!(matches!(
            &envelope.event,
            ServerEvent::Message { peer: event_peer, session, .. }
                if *event_peer == peer && session.same_connection(&old_session)
        ));
        ordered_queue.enqueue(old_key, envelope);
    }
    assert_eq!(ordered_queue.pending(), 2);

    assert!(transport
        .disconnect_session(&old_session, "replace ordered lane")
        .await
        .unwrap());
    old_session.wait_for_read_leases().await;
    crate::handle_disconnect(&state, &old_session, DisconnectReason::Remote).await;
    assert!(!state.authenticated_peers.contains_key(&peer));
    wait_for_peer_id_recycle(&state, peer).await;

    let mut new_client = Client::connect(&state, "ordered-admission-new").await;
    let (new_peer, new_session) = session_for_uuid(&state, "ordered-admission-new");
    assert_eq!(new_peer, peer, "the old peer ID is now reusable");

    // One spare global admission carries the replacement head. The helper must
    // discard the retired generation, releasing both old transport permits.
    new_client
        .send(channels::REGISTRY_CONTROL, &[0], true)
        .await;
    let first_new = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
        .await
        .expect("replacement lane head gets the remaining global permit")
        .expect("ordered ingress remains open");
    assert!(first_new.admission.is_some());
    let new_generation = crate::ordered_lane_generation(
        base,
        &new_session,
        &mut next_generation,
        &mut ordered_sessions,
        &mut ordered_queue,
        &mut critical_queue,
    );
    assert_ne!(new_generation, old_generation);
    let new_key = (new_peer, channels::REGISTRY_CONTROL, new_generation);
    assert!(!ordered_queue.contains(old_key));
    assert_eq!(ordered_queue.pending(), 0);
    assert!(ordered_sessions
        .get(&base)
        .is_some_and(
            |(session, generation)| session.same_connection(&new_session)
                && *generation == new_generation
        ));
    ordered_queue.enqueue(new_key, first_new);

    // If the old generation still held its two ACKed admissions, these two packets
    // would remain unacknowledged at the transport's three-event global limit.
    for sequence in 1..3u8 {
        new_client
            .send(channels::REGISTRY_CONTROL, &[sequence], true)
            .await;
        let envelope = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
            .await
            .expect("replacement lane progresses after retired permits release")
            .expect("ordered ingress remains open");
        assert!(envelope.admission.is_some());
        assert!(matches!(
            &envelope.event,
            ServerEvent::Message { peer: event_peer, session, .. }
                if *event_peer == new_peer && session.same_connection(&new_session)
        ));
        ordered_queue.enqueue(new_key, envelope);
    }
    assert_eq!(ordered_queue.pending(), 3);
    assert_eq!(critical_queue.pending(), 0);

    drop(held_workers);
    drop(ordered_queue);
    let _ = stop_connections.send(());
    tokio::time::timeout(Duration::from_secs(3), connection_dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    drop((legacy_events, old_client, new_client));
}

#[tokio::test]
async fn ordered_udp_burst_backpressures_and_retries_in_fifo_order() {
    let (mut state, shutdown, _) = super::tests::test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_receiver, critical_receiver) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    state.transport = transport.clone();

    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let blocked = blocked_tx.clone();
            let seen = seen_tx.clone();
            async move {
                if let ServerEvent::Message {
                    channel: channels::REGISTRY_CONTROL,
                    payload,
                    ..
                } = &event
                {
                    let mut reader = NetReader::new(payload);
                    assert_eq!(reader.get_u8().unwrap(), channels::REGISTRY_SUB_SUBSCRIBE);
                    let subscription = BasisMessageSubscribe::deserialize(&mut reader).unwrap();
                    let id = subscription.ids[0];
                    if id == 0 {
                        let _ = blocked.send(());
                        release.notified().await;
                    }
                    seen.send(id).unwrap();
                }
                crate::handle_event(&state, event).await
            }
        },
    ));
    let client = Client::connect(&state, "ordered-retry-burst").await;
    let (peer, session) = session_for_uuid(&state, "ordered-retry-burst");

    const BURST: u16 = 400;
    let mut packets = Vec::with_capacity(BURST as usize);
    for sequence in 0..BURST {
        let mut payload = NetWriter::new();
        payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe {
            ids: vec![sequence],
        }
        .serialize(&mut payload)
        .unwrap();
        let mut packet = NetWriter::new();
        packet.put_u8(PacketProperty::Channeled as u8);
        packet.put_u16(sequence);
        packet.put_u8(DeliveryMethod::channel_id(
            channels::REGISTRY_CONTROL,
            DeliveryMethod::ReliableOrdered,
        ));
        packet.put_bytes(payload.as_slice());
        packets.push(packet.as_slice().to_vec());
    }
    for packet in &packets {
        client.socket.send(packet).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
        .await
        .expect("first registry handler blocks");
    // Let the receiver reach its bounded outstanding quota before releasing the head.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(state.transport.is_current_session(&session));
    release.notify_one();

    let mut seen = Vec::with_capacity(BURST as usize);
    if let Some(id) = seen_rx.recv().await {
        seen.push(id);
    }
    for _ in 0..8 {
        for packet in &packets {
            client.socket.send(packet).await.unwrap();
        }
        while seen.len() < BURST as usize {
            match tokio::time::timeout(Duration::from_millis(30), seen_rx.recv()).await {
                Ok(Some(id)) => seen.push(id),
                _ => break,
            }
        }
        if seen.len() == BURST as usize {
            break;
        }
    }
    while seen.len() < BURST as usize {
        seen.push(
            tokio::time::timeout(Duration::from_secs(3), seen_rx.recv())
                .await
                .expect("retransmitted reliable ordered packet is dispatched")
                .expect("handler remains connected"),
        );
    }
    assert_eq!(seen, (0..BURST).collect::<Vec<_>>());
    assert!(state.transport.is_current_session(&session));
    assert!(state
        .message_subscriptions
        .get(&peer)
        .unwrap()
        .contains(&(BURST - 1)));

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
